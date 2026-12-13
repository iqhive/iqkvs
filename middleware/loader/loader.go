package loader

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"strconv"
	"sync"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/singleflight"
)

// Load produces the value for a key.
//
// The found result is the same distinction [iqkvs.Store] makes: a key that has
// no value is (nil, false, nil) and not an error, and it is what the negative
// cache remembers. An error is a failure to find out, which is a different
// thing and is not cached unless a caller asks for it.
//
// The context belongs to no caller. It carries this wrapper's load timeout and
// is cancelled by [Store.Close]; it carries no values from the caller whose
// read happened to start the load, because the load is not that caller's.
type Load func(ctx context.Context, key string) (value []byte, found bool, err error)

// Clock supplies the time this wrapper uses for its own windows.
//
// It is here so that a test can drive a negative-cache window without sleeping
// through it, and so that a program which already owns its clock can hand it
// over. The windows the store underneath enforces are on the store's own clock,
// which is not this one.
type Clock interface {
	// Now returns the current time.
	Now() time.Time
}

// Defaults are what a caller who passes no options gets.
const (
	// DefaultConcurrency is how many background refreshes may run at once. It
	// is emulate.DefaultConcurrency, which is this repository's number for a
	// bounded fan-out.
	DefaultConcurrency = 8

	// DefaultTimeout is the bound a load's own context carries. It exists
	// because the context is nobody's: a load with no deadline at all would be
	// a goroutine with no end, and Close would have to wait for it.
	DefaultTimeout = 30 * time.Second

	// DefaultNegativeSize is how many misses are remembered at once. The
	// negative cache is this wrapper's own memory rather than the store's, so
	// it is bounded here or it is unbounded.
	DefaultNegativeSize = 4096
)

// Options configure the wrapper.
type Options struct {
	// Fresh is how long a loaded value is served before it is loaded again.
	// Zero means for ever, which is what a caller gets over a store with no
	// expiry of its own.
	Fresh time.Duration

	// Stale is how long past Fresh a value is still served, while a refresh
	// runs behind the caller. Zero turns stale-while-revalidate off.
	Stale time.Duration

	// Negative is how long a miss is remembered. Zero turns the negative cache
	// off, which is the default, because a cached miss is a store that lies
	// about a key somebody may have written in the meantime.
	Negative time.Duration

	// NegativeSize bounds the misses remembered at once. Zero means
	// [DefaultNegativeSize].
	NegativeSize int

	// CacheFailures remembers a failed load for Negative as well as a miss.
	// It is off by default; the shared-load context says why.
	CacheFailures bool

	// EarlyRefresh is the beta of the probabilistic early refresh. Zero turns
	// it off. Larger values refresh sooner; one is the usual starting point.
	EarlyRefresh float64

	// Concurrency is how many background refreshes may run at once. Zero means
	// [DefaultConcurrency].
	Concurrency int

	// Timeout bounds one load. Zero means [DefaultTimeout].
	Timeout time.Duration

	// Clock supplies the time this wrapper's own windows are measured on. Nil
	// means the wall clock.
	Clock Clock
}

// Option configures the wrapper.
type Option func(*Options)

// WithFresh sets how long a loaded value is served before it is loaded again.
func WithFresh(d time.Duration) Option { return func(o *Options) { o.Fresh = d } }

// WithStale serves a value for d past its freshness while it is refreshed.
func WithStale(d time.Duration) Option { return func(o *Options) { o.Stale = d } }

// WithNegativeCache remembers a miss for d.
//
// It spares the backend a key nobody has, at the price of a Get that answers
// from memory rather than from the store. A key written by somebody else during
// the window is not seen until the window ends.
func WithNegativeCache(d time.Duration) Option { return func(o *Options) { o.Negative = d } }

// WithNegativeSize bounds how many misses are remembered at once.
func WithNegativeSize(n int) Option { return func(o *Options) { o.NegativeSize = n } }

// WithFailureCache remembers a failed load as well as a miss.
//
// It is off by default and turning it on is a decision rather than a tuning: a
// backend that has recovered goes on being refused for the rest of the window.
func WithFailureCache() Option { return func(o *Options) { o.CacheFailures = true } }

// WithEarlyRefresh refreshes a value before it is stale, with a probability
// that rises as its freshness runs out.
//
// It is what stops a popular key from having every reader arrive at the moment
// it expires. Beta scales the eagerness: zero never refreshes early, and one
// starts refreshing about one load's worth of time before expiry.
func WithEarlyRefresh(beta float64) Option { return func(o *Options) { o.EarlyRefresh = beta } }

// WithConcurrency bounds the background refreshes running at once.
func WithConcurrency(n int) Option { return func(o *Options) { o.Concurrency = n } }

// WithTimeout bounds one load.
func WithTimeout(d time.Duration) Option { return func(o *Options) { o.Timeout = d } }

// WithClock supplies the time this wrapper's own windows are measured on.
func WithClock(c Clock) Option { return func(o *Options) { o.Clock = c } }

// result is what one load produced, shared by every waiter of that flight.
type result struct {
	value []byte
	found bool
}

// Store fills the store underneath from a function when a read misses.
type Store struct {
	inner iqkvs.Store
	load  Load
	opts  Options
	desc  iqkvs.Descriptor
	clock Clock

	flights singleflight.Group[result]

	// gates keeps a load from being kept over a write it overlapped.
	gates *gates

	// base is the context every load and every refresh descends from. It
	// belongs to no caller and Close cancels it.
	base context.Context //nolint:containedctx // deliberate: see the package documentation
	stop context.CancelFunc

	// refreshing bounds the background refreshes running at once.
	refreshing *semaphore

	// mu guards the negative cache, the load-duration estimate, and the count
	// of refreshes a Close has to wait for.
	mu        sync.Mutex
	negatives map[string]time.Time
	estimate  time.Duration
	closed    bool
	refreshes int
	idle      *sync.Cond

	// The store underneath, as the interfaces this wrapper composes with.
	ttlWriter  iqkvs.TTLWriter
	expiration iqkvs.ExpirationReader

	features      iqkvs.FeatureSet
	innerFeatures iqkvs.FeatureSet
}

// Wrap returns a store that loads what a read misses.
//
// It panics on a configuration the store underneath could not honour, rather
// than accepting it and quietly doing something else: a freshness window over a
// store with no expiry, or a stale window over a store that cannot report how
// long a value has left, are both configurations whose effect would be silence.
func Wrap(inner iqkvs.Store, load Load, opts ...Option) *Store {
	switch {
	case inner == nil:
		panic("iqkvs/loader: Wrap requires a store")
	case load == nil:
		panic("iqkvs/loader: Wrap requires a load function")
	}

	var o Options
	for _, fn := range opts {
		fn(&o)
	}
	settle(&o)

	s := &Store{inner: inner, load: load, opts: o, clock: o.Clock}
	if s.clock == nil {
		s.clock = wallClock{}
	}
	s.base, s.stop = context.WithCancel(context.Background())
	s.refreshing = newSemaphore(o.Concurrency)
	s.gates = newGates()
	s.negatives = make(map[string]time.Time)
	s.estimate = time.Millisecond
	s.idle = sync.NewCond(&s.mu)

	s.innerFeatures = iqkvs.FeaturesOf(inner)
	s.ttlWriter, _ = s.innerFeatures.TTLWriter()
	s.expiration, _ = s.innerFeatures.ExpirationReader()
	require(&o, s.ttlWriter != nil, s.expiration != nil)

	s.desc = iqkvs.RebuildDescriptor(inner, iqkvs.Rebuild{
		Wrapper: "loader",
		// Nothing is dropped or added. A loader gives the store underneath no
		// operation it did not have and takes none away; what it changes is
		// what a read means, which is a note and a consistency rather than a
		// capability.
		Mutate: func(d *iqkvs.Descriptor) {
			// Capped, and never raised: a store that promises nothing about
			// consistency still promises nothing through this wrapper. Raising
			// unknown to eventual was once written here, and the rebuild
			// refuses a wrapper that adds a promise, so Wrap panicked over any
			// store that publishes no descriptor.
			if d.Consistency > iqkvs.Eventual {
				d.Consistency = iqkvs.Eventual
			}
			d.Notes = append(d.Notes, s.notes()...)
		},
	})
	s.features = iqkvs.FeatureSetOf(s).Without(^s.desc.Capabilities).Within(s.innerFeatures, 0)
	return s
}

// settle applies the defaults a zero leaves and refuses what cannot be honoured.
func settle(o *Options) {
	if o.Concurrency <= 0 {
		o.Concurrency = DefaultConcurrency
	}
	if o.Timeout <= 0 {
		o.Timeout = DefaultTimeout
	}
	if o.NegativeSize <= 0 {
		o.NegativeSize = DefaultNegativeSize
	}
	switch {
	case o.Fresh < 0:
		panic(fmt.Sprintf("iqkvs/loader: Fresh is %s", o.Fresh))
	case o.Stale < 0:
		panic(fmt.Sprintf("iqkvs/loader: Stale is %s", o.Stale))
	case o.Negative < 0:
		panic(fmt.Sprintf("iqkvs/loader: Negative is %s", o.Negative))
	case o.EarlyRefresh < 0:
		panic(fmt.Sprintf("iqkvs/loader: EarlyRefresh is %v", o.EarlyRefresh))
	case o.Stale > 0 && o.Fresh == 0:
		panic("iqkvs/loader: Stale without Fresh; a value that never stops being fresh never becomes stale")
	case o.EarlyRefresh > 0 && o.Fresh == 0:
		panic("iqkvs/loader: EarlyRefresh without Fresh; there is no expiry to refresh before")
	case o.CacheFailures && o.Negative == 0:
		panic("iqkvs/loader: CacheFailures without a negative-cache window; there is nowhere to remember them")
	}
}

// require refuses a configuration the store underneath cannot support.
func require(o *Options, writesTTL, readsExpiry bool) {
	if o.Fresh > 0 && !writesTTL {
		panic("iqkvs/loader: Fresh needs a store that accepts an expiry, and this one does not; " +
			"a freshness window it could not write would be a window nobody enforces")
	}
	if (o.Stale > 0 || o.EarlyRefresh > 0) && !readsExpiry {
		panic("iqkvs/loader: Stale and EarlyRefresh need a store that reports how long a value has left, " +
			"and this one does not")
	}
}

// wallClock is the clock a caller who supplies none gets.
type wallClock struct{}

// Now returns the wall-clock time.
func (wallClock) Now() time.Time { return time.Now() }

// notes are what the descriptor carries, and they are the only place several of
// these facts can be stated at all.
func (s *Store) notes() []string {
	out := []string{"a read that misses calls the caller's own load function, and may wait on a load " +
		"another caller started"}
	if s.opts.Fresh > 0 {
		note := "a loaded value is served for " + s.opts.Fresh.String() + " before it is loaded again"
		if s.opts.Stale > 0 {
			note += ", and for a further " + s.opts.Stale.String() + " while it is refreshed behind the caller"
		}
		out = append(out, note)
	}
	if s.opts.Negative > 0 {
		note := "a miss is remembered for " + s.opts.Negative.String() +
			", so a read may report no value without asking the store, and a key written elsewhere " +
			"during that window is not seen"
		if s.opts.CacheFailures {
			note += "; a failed load is remembered for the same window"
		}
		out = append(out, note)
	}
	if s.opts.EarlyRefresh > 0 {
		out = append(out, "a value may be refreshed before it expires, with a probability that rises as its "+
			"freshness runs out (beta "+strconv.FormatFloat(s.opts.EarlyRefresh, 'g', -1, 64)+")")
	}
	return out
}

// Descriptor describes the store.
func (s *Store) Descriptor() iqkvs.Descriptor { return s.desc }

// Features returns the optional interfaces this store offers.
func (s *Store) Features() iqkvs.FeatureSet { return s.features }

// Unwrap returns the store underneath, which does not load.
func (s *Store) Unwrap() iqkvs.Store { return s.inner }

// Close stops the background refreshes, waits for the loads already running,
// and closes the store underneath.
//
// Waiting is the point. A load runs under this wrapper's context rather than a
// caller's, so without this a Close would return with work still in flight
// against a store it had just closed.
//
// The order matters and is the order of the reasons: no further refresh may
// start, then whatever is running is cancelled so that it stops soon rather
// than at its own deadline, then the refreshes already started are waited for,
// then the loads a caller started are, and only then is the store underneath
// closed.
func (s *Store) Close() error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()

	s.stop()

	s.mu.Lock()
	for s.refreshes > 0 {
		s.idle.Wait()
	}
	s.mu.Unlock()

	s.flights.Wait()
	return iqkvs.Close(s.inner)
}

// get is [Store.Get]: the value under key, loaded if the store has not got it.
func (s *Store) get(ctx context.Context, key string) ([]byte, bool, error) {
	if ctx == nil {
		return nil, false, s.nilContext()
	}
	seen := s.gates.at(key).done.Load()
	if s.negativeHit(key) {
		return nil, false, nil
	}

	value, found, err := s.inner.Get(ctx, key)
	if err != nil {
		return nil, false, err
	}
	if found {
		if s.wantsRefresh(ctx, key) {
			s.refresh(key)
		}
		return value, true, nil
	}
	return s.fill(ctx, key, seen)
}

// fill loads a key, sharing one load among everybody who asks at once.
//
// seen is as for [Store.loadAndKeep].
func (s *Store) fill(ctx context.Context, key string, seen uint64) ([]byte, bool, error) {
	r, _, err := s.flights.Do(ctx, key, s.flightContext, func(fctx context.Context) (result, error) {
		return s.loadAndKeep(fctx, key, seen, true)
	})
	if err != nil || !r.found {
		return nil, false, err
	}
	return r.value, true, nil
}

// loadAndKeep calls the caller's function and keeps what it returns: the value
// in the store, or the miss in the negative cache. missed says that the store
// had no value, which a refresh says not: the value it is refreshing is still
// there to be served, so finding nothing at the source is not remembered.
//
// Both are kept by the load and not by whoever waited for it, so that a waiter
// whose own context ended does not have that remembered as the load failing.
//
// seen is the count of finished writes the read that missed took before it
// asked the store. One that has finished since may have come after the store
// said it had nothing, and before this load was registered to notice it, so the
// store is asked again.
func (s *Store) loadAndKeep(ctx context.Context, key string, seen uint64, missed bool) (result, error) {
	g := s.gates.at(key)
	l := g.beginLoad(key)
	defer g.endLoad(key)
	if missed && g.done.Load() != seen {
		value, found, err := s.inner.Get(ctx, key)
		if err != nil || found {
			return result{value: value, found: found && err == nil}, err
		}
	}

	start := s.clock.Now()
	value, found, err := s.load(ctx, key)
	s.observe(s.clock.Now().Sub(start))
	switch {
	case err == nil && found:
		// A value that could not be stored is still returned. The caller asked
		// for the value rather than for it to be cached, and the next reader
		// loads it again.
		g.keep(l, func() { _ = s.store(ctx, key, value) })
		return result{value: value, found: true}, nil
	case missed && (err == nil || s.opts.CacheFailures):
		g.keep(l, func() { s.remember(key) })
	}
	return result{}, err
}

// store writes a loaded value, with the expiry the windows imply.
func (s *Store) store(ctx context.Context, key string, value []byte) error {
	if s.opts.Fresh == 0 {
		return s.inner.Set(ctx, key, value)
	}
	// One expiry covers both windows, so that a value which is stale but still
	// serviceable is still in the store. What separates fresh from stale is how
	// much of it is left.
	return s.ttlWriter.SetTTL(ctx, key, value, s.opts.Fresh+s.opts.Stale)
}

// flightContext is the context a load runs under: this wrapper's rather than
// any caller's, bounded by the load timeout.
func (s *Store) flightContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(s.base, s.opts.Timeout)
}

// wantsRefresh reports whether a value that is present should be reloaded
// behind the caller.
//
// It is the only place this wrapper asks the store how long a value has left,
// and it asks only when a caller has turned on something that needs the answer.
func (s *Store) wantsRefresh(ctx context.Context, key string) bool {
	if s.opts.Stale == 0 && s.opts.EarlyRefresh == 0 {
		return false
	}
	info, err := s.expiration.Expiration(ctx, key)
	if err != nil || info.State != iqkvs.ExpirationScheduled {
		return false
	}

	// Stale: the freshness window is spent and what is left is the stale one.
	if s.opts.Stale > 0 && info.Remaining <= s.opts.Stale {
		return true
	}
	return s.early(info.Remaining, rand.Float64())
}

// early decides the probabilistic refresh, given how long the value has left
// and one random number in [0, 1).
//
// It is the usual formulation: the value is treated as expiring early by a
// random multiple of how long a load takes, so a key whose load is slow starts
// refreshing sooner than one whose load is quick, and the probability rises as
// the remaining time runs out. Taking the random draw as an argument is what
// lets a test assert the property over a sequence of draws rather than assert a
// probability once, which is not an assertion.
func (s *Store) early(remaining time.Duration, draw float64) bool {
	if s.opts.EarlyRefresh <= 0 {
		return false
	}
	// The stale window is not the caller's freshness, so an early refresh is
	// measured against the part of the expiry that is freshness.
	remaining -= s.opts.Stale
	if remaining <= 0 {
		return true
	}
	if draw <= 0 {
		draw = math.SmallestNonzeroFloat64
	}
	s.mu.Lock()
	estimate := s.estimate
	s.mu.Unlock()

	// -log(draw) is exponentially distributed with mean one, so the expected
	// lead is one load's worth of time scaled by beta.
	lead := float64(estimate) * s.opts.EarlyRefresh * -math.Log(draw)
	return float64(remaining) <= lead
}

// observe records how long a load took, as the estimate the early refresh uses.
func (s *Store) observe(took time.Duration) {
	if took <= 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// A slow-moving average, so that one unusual load does not move the
	// refreshing schedule for every key.
	s.estimate = (s.estimate*7 + took) / 8
}

// refresh reloads a key behind the caller, if there is room to.
//
// A refresh that cannot start is dropped rather than queued. The value it would
// have refreshed is still being served, and a queue of refreshes against a
// backend that is already slow is the failure this bound exists to prevent.
func (s *Store) refresh(key string) {
	if !s.refreshing.tryAcquire() {
		return
	}

	// Registered under the same lock the Close takes, so that a refresh either
	// starts before the store is closed and is waited for, or does not start.
	// Counting it with a sync.WaitGroup instead would be the obvious thing and
	// the wrong thing: a group that reaches zero and is added to while a Wait
	// is in progress panics, which is what the race detector found here.
	if !s.startRefresh() {
		s.refreshing.release()
		return
	}

	go func() {
		defer s.finishRefresh()
		defer s.refreshing.release()

		ctx, cancel := s.flightContext()
		defer cancel()
		// Through the flight group, so that a refresh and a caller's own load
		// of the same key are one load rather than two.
		_, _, _ = s.flights.Do(ctx, key, s.flightContext, func(fctx context.Context) (result, error) {
			return s.loadAndKeep(fctx, key, 0, false)
		})
	}()
}

// startRefresh registers a background refresh, unless the store is closing.
func (s *Store) startRefresh() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	s.refreshes++
	return true
}

// finishRefresh records that a background refresh has ended.
func (s *Store) finishRefresh() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.refreshes--
	if s.refreshes == 0 {
		s.idle.Broadcast()
	}
}

// negativeHit reports a miss this wrapper remembers.
//
// A closed wrapper reports no miss it remembers, whether remembered before
// Close or after it, so that the store underneath is asked: the memory engines
// and kvtest.Fake then report that they are closed. A remembered miss outlived
// Close and was reported as a miss by a read after it, where an operation after
// Close is to report [iqkvs.ErrClosed]. Over a store that still answers after
// Close, as the null store does, a Get after Close of a remembered miss runs
// the load, as a Get of a key this wrapper never remembered already did.
func (s *Store) negativeHit(key string) bool {
	if s.opts.Negative == 0 {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}

	until, ok := s.negatives[key]
	if !ok {
		return false
	}
	if !s.clock.Now().Before(until) {
		delete(s.negatives, key)
		return false
	}
	return true
}

// remember records a miss, if the caller asked for a negative cache.
func (s *Store) remember(key string) {
	if s.opts.Negative == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.clock.Now()
	if len(s.negatives) >= s.opts.NegativeSize {
		s.evict(now)
	}
	s.negatives[key] = now.Add(s.opts.Negative)
}

// evict makes room in the negative cache.
//
// Expired entries first, and if there are none, an arbitrary one. Evicting the
// wrong entry costs one call to the backend for a key nobody has, which is the
// cost of not having remembered it in the first place; the bound is what stops
// this wrapper's own memory from growing with every key ever asked for.
func (s *Store) evict(now time.Time) {
	for key, until := range s.negatives {
		if !now.Before(until) {
			delete(s.negatives, key)
		}
	}
	for key := range s.negatives {
		if len(s.negatives) < s.opts.NegativeSize {
			return
		}
		delete(s.negatives, key)
	}
}

// forget drops what this wrapper remembers about a key, which every write does.
func (s *Store) forget(key string) {
	if s.opts.Negative == 0 {
		return
	}
	s.mu.Lock()
	delete(s.negatives, key)
	s.mu.Unlock()
}

// forgetAll drops everything remembered, which an operation that changes keys
// this wrapper cannot name does.
func (s *Store) forgetAll() {
	if s.opts.Negative == 0 {
		return
	}
	s.mu.Lock()
	clear(s.negatives)
	s.mu.Unlock()
}

// beginWrite registers a write to key and forgets what this wrapper remembers
// about it. It fails only where ctx ends while a load is keeping its result,
// and then there is nothing to end; otherwise the caller calls
// [Store.endWrite] once the write has finished.
func (s *Store) beginWrite(ctx context.Context, key string) error {
	if err := s.gates.write(ctx, key); err != nil {
		return err
	}
	s.forget(key)
	return nil
}

func (s *Store) endWrite(key string) { s.gates.at(key).endWrite(key) }

// writeMany is beginWrite for several keys. The caller runs what it returns
// once the write has finished.
func (s *Store) writeMany(ctx context.Context, keys []string) (end func(), err error) {
	begun := 0
	end = func() {
		for _, key := range keys[:begun] {
			s.endWrite(key)
		}
	}
	for _, key := range keys {
		if err := s.beginWrite(ctx, key); err != nil {
			end()
			return nil, err
		}
		begun++
	}
	return end, nil
}

// writeAll is writeMany for an operation that changes keys this wrapper cannot
// name.
func (s *Store) writeAll(ctx context.Context) (end func(), err error) {
	end, err = s.gates.writeAll(ctx)
	if err != nil {
		return nil, err
	}
	s.forgetAll()
	return end, nil
}

// nilContext refuses a read that may load, made with a nil context, as the
// invalid argument the memory engines and kvtest.Fake refuse it as.
//
// Such a read is refused here rather than passed to the store underneath,
// because this wrapper can answer it without asking the store and waits for a
// load under the caller's context, and both went wrong with a nil one. A
// remembered miss was reported as a miss rather than as the caller's mistake,
// and over a store that answers a nil context with a miss, as the null store
// does, waiting for the load panicked.
func (s *Store) nilContext() error {
	return &iqkvs.OpError{
		Operation: iqkvs.OpGet,
		Driver:    s.desc.Driver,
		Kind:      iqkvs.KindInvalid,
		Retry:     iqkvs.RetryNever,
		Err:       iqkvs.ErrInvalidArgument,
	}
}

// unsupported reports an operation the store underneath does not have.
func (s *Store) unsupported(op iqkvs.Operation) error {
	return &iqkvs.OpError{
		Operation: op,
		Driver:    s.desc.Driver,
		Kind:      iqkvs.KindUnsupported,
		Retry:     iqkvs.RetryNever,
		Err:       iqkvs.ErrUnsupported,
	}
}
