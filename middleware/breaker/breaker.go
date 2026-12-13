package breaker

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/errkind"
)

// State is what a breaker is doing.
type State uint8

// The states.
const (
	// Closed passes calls through and counts what fails.
	Closed State = iota
	// Open refuses, without making it, every call that would reach the store
	// underneath, except [Store.Close] and [Store.Stats], which go through in
	// every state. [Store.Scan], [Store.Keys] and [Store.Watch] are refused or
	// let through when they are called, not when the sequence they return is
	// ranged: a sequence returned before the breaker opened, or before a probe
	// was let through, is not refused when it is ranged, and one that was
	// refused stays refused. A call it refuses is reported as
	// [iqkvs.ErrInvalidArgument] if its context is nil, as [iqkvs.ErrClosed] if
	// not and [Store.Close] has been called, and as its context's own error if
	// neither and that context has ended, rather than as the refusal. The
	// iterator [Store.NewIterator] returns is the store underneath's: advancing
	// it is not refused, whatever the breaker's state by then.
	Open
	// HalfOpen lets one call through as a probe, to find out whether the
	// backend has recovered, and refuses the calls Open refuses while the probe
	// is in flight. [Store.Scan], [Store.Keys], [Store.Watch],
	// [Store.NewIterator] and a batch with nothing in it, called while no
	// probe is in flight, are let through, and are never the probe. A call it
	// refuses is reported as one Open refuses is.
	HalfOpen
)

// String returns the state's name, which is stable and safe as a metric label.
func (s State) String() string {
	switch s {
	case Closed:
		return "closed"
	case Open:
		return "open"
	case HalfOpen:
		return "half-open"
	default:
		return "state(" + strconv.Itoa(int(s)) + ")"
	}
}

// Defaults are what a caller who passes no options gets.
const (
	// DefaultFailures is how many counted failures inside the window open it.
	DefaultFailures = 5

	// DefaultWindow is how long failures are remembered for. It is the window
	// that forgets a failure, not a success: five failures in ten seconds is a
	// backend in trouble whether or not calls succeeded in between.
	DefaultWindow = 10 * time.Second

	// DefaultCooldown is how long it refuses before letting one call through.
	DefaultCooldown = 30 * time.Second
)

// Clock supplies the time a breaker measures its windows on.
//
// It is here so that a test drives a cooldown without sleeping through it, and
// so that a program which already owns its clock can hand it over.
type Clock interface {
	// Now returns the current time.
	Now() time.Time
}

// Options configure the breaker.
type Options struct {
	// Failures is how many counted failures inside Window open the breaker.
	// Zero means [DefaultFailures].
	Failures int

	// Window is how long a failure is remembered. Zero means [DefaultWindow].
	Window time.Duration

	// Cooldown is how long an open breaker refuses before letting one call
	// through. Zero means [DefaultCooldown].
	Cooldown time.Duration

	// Counts decides which kinds of failure count towards opening. Nil means
	// [CountsByDefault], which the package documentation sets out in full.
	Counts func(iqkvs.ErrorKind) bool

	// Clock supplies the time. Nil means the wall clock.
	Clock Clock
}

// Option configures the breaker.
type Option func(*Options)

// Failures sets how many counted failures inside the window open the breaker.
func Failures(n int) Option { return func(o *Options) { o.Failures = n } }

// Window sets how long a failure is remembered.
func Window(d time.Duration) Option { return func(o *Options) { o.Window = d } }

// Cooldown sets how long an open breaker refuses before letting one call
// through.
func Cooldown(d time.Duration) Option { return func(o *Options) { o.Cooldown = d } }

// Counts replaces the decision about which kinds of failure count.
//
// A caller who narrows it takes on the judgement the package documentation
// explains, including what an unclassified failure means to them.
func Counts(fn func(iqkvs.ErrorKind) bool) Option { return func(o *Options) { o.Counts = fn } }

// WithClock supplies the time the windows are measured on.
func WithClock(c Clock) Option { return func(o *Options) { o.Clock = c } }

// CountsByDefault reports whether a failure of this kind counts towards opening
// the breaker.
//
// It is exported so that a caller narrowing the decision can start from it
// rather than from a list they wrote out, and so that the answer is readable in
// one place rather than inferred from behaviour.
func CountsByDefault(kind iqkvs.ErrorKind) bool { return errkind.Backend(kind) }

// Store refuses calls to a backend that is failing.
type Store struct {
	inner iqkvs.Store
	desc  iqkvs.Descriptor
	opts  Options
	clock Clock

	// mu guards the state machine. It is on the store's own struct because
	// there is no package-level mutable state anywhere in this library.
	mu       sync.Mutex
	state    State
	failures int
	since    time.Time // when the current window began
	until    time.Time // when an open breaker may be probed
	probing  bool      // a half-open probe is in flight

	// closed is set by Close and read only where the breaker refuses a call
	// itself; see [Store.refuse]. A call let through learns from the store
	// underneath whether it is closed, and a call answered here without the
	// state machine answers the same whether or not this store is closed:
	// among those are a refusal as unsupported where the store underneath
	// lacks what the call asks for, Ping over a store with no Ping, and Stats
	// over one with no Stats.
	closed atomic.Bool

	features      iqkvs.FeatureSet
	innerFeatures iqkvs.FeatureSet
}

// Wrap returns a store that stops calling a backend that is failing.
func Wrap(inner iqkvs.Store, opts ...Option) *Store {
	if inner == nil {
		panic("iqkvs/breaker: Wrap requires a store")
	}

	o := Options{
		Failures: DefaultFailures,
		Window:   DefaultWindow,
		Cooldown: DefaultCooldown,
		Counts:   CountsByDefault,
	}
	for _, fn := range opts {
		fn(&o)
	}
	settle(&o)

	s := &Store{inner: inner, opts: o, clock: o.Clock}
	if s.clock == nil {
		s.clock = wallClock{}
	}

	s.desc = iqkvs.RebuildDescriptor(inner, iqkvs.Rebuild{
		Wrapper: "breaker",
		// A note and nothing else. An open breaker changes whether the store
		// answers, not what the answer means when it comes, so retention,
		// consistency and durability are what they were.
		Mutate: func(d *iqkvs.Descriptor) {
			d.Notes = append(d.Notes, s.note())
		},
	})
	s.innerFeatures = iqkvs.FeaturesOf(inner)
	s.features = iqkvs.FeatureSetOf(s).Without(^s.desc.Capabilities).Within(s.innerFeatures, 0)
	return s
}

// settle applies the defaults a zero leaves and refuses what cannot be honoured.
func settle(o *Options) {
	if o.Failures == 0 {
		o.Failures = DefaultFailures
	}
	if o.Window == 0 {
		o.Window = DefaultWindow
	}
	if o.Cooldown == 0 {
		o.Cooldown = DefaultCooldown
	}
	if o.Counts == nil {
		o.Counts = CountsByDefault
	}
	switch {
	case o.Failures < 1:
		panic(fmt.Sprintf("iqkvs/breaker: Failures is %d; a breaker that opens on no failure refuses everything",
			o.Failures))
	case o.Window < 0:
		panic(fmt.Sprintf("iqkvs/breaker: Window is %s", o.Window))
	case o.Cooldown < 0:
		panic(fmt.Sprintf("iqkvs/breaker: Cooldown is %s", o.Cooldown))
	}
}

// wallClock is the clock a caller who supplies none gets.
type wallClock struct{}

// Now returns the wall-clock time.
func (wallClock) Now() time.Time { return time.Now() }

// note is the sentence the descriptor carries.
func (s *Store) note() string {
	return "calls are refused for " + s.opts.Cooldown.String() + " after " +
		strconv.Itoa(s.opts.Failures) + " failures of the backend inside " + s.opts.Window.String() +
		", and one call is let through afterwards to find out whether it has recovered; " +
		"a refusal is reported as an unavailable backend that is worth trying again later, unless the call was made with a nil context, after Close or with a context that has ended, which are reported ahead of it as an invalid argument, a closed store and the context's own error, in that order"
}

// Descriptor describes the store.
func (s *Store) Descriptor() iqkvs.Descriptor { return s.desc }

// Features returns the optional interfaces this store offers.
func (s *Store) Features() iqkvs.FeatureSet { return s.features }

// Unwrap returns the store underneath, which is called whatever this one's
// state is.
func (s *Store) Unwrap() iqkvs.Store { return s.inner }

// Close closes the store underneath.
//
// There is nothing else to do: this wrapper starts no goroutine and holds no
// resource of its own. It records that it was called, so that a call the
// breaker refuses afterwards is reported as made on a closed store unless its
// context is nil, as [Open] says.
func (s *Store) Close() error {
	s.closed.Store(true)
	return iqkvs.Close(s.inner)
}

// State reports what the breaker is doing, deciding lazily as a call would.
//
// It is for a metric and for a test. A caller who branches on it is racing with
// every other caller of the same store, and the call they were about to make
// would have told them the same thing.
func (s *Store) State() State {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state == Open && !s.clock.Now().Before(s.until) {
		return HalfOpen
	}
	return s.state
}

// run makes one call, unless the breaker is refusing.
func (s *Store) run(ctx context.Context, op iqkvs.Operation, call func() error) error {
	probe, made := s.enter()
	if !made {
		return s.refuse(ctx, op)
	}
	err := call()
	s.leave(ctx, probe, err)
	return err
}

// batch makes a batch call of n keys or items as [Store.run] makes any call,
// except that a batch with nothing in it is never the probe.
//
// The redis, goredis and etcd drivers answer every batch method with nothing
// in it without asking the backend, and so does the memcached driver for
// GetMany, SetMany and DeleteMany, the batch methods it has, so such a batch
// returns no error while the backend is down. As the
// probe it closed the breaker over that backend. It is decided as
// [Store.Scan] is instead: refused while the breaker is open and while a probe
// is in flight, let through otherwise, and a failure it returns is counted
// as a failed call's is while the breaker is closed.
func (s *Store) batch(ctx context.Context, op iqkvs.Operation, n int, call func() error) error {
	if n > 0 {
		return s.run(ctx, op, call)
	}
	if err := s.admit(ctx, op); err != nil {
		return err
	}
	err := call()
	s.observe(ctx, err)
	return err
}

// enter decides whether this call is made, and whether it is the probe.
func (s *Store) enter() (probe, made bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	switch s.state {
	case Closed:
		return false, true
	case Open:
		if s.clock.Now().Before(s.until) {
			return false, false
		}
		// The cooldown is spent, and this call is the one that finds out. The
		// state moves here rather than on a timer, which is what lets this
		// wrapper run nothing.
		s.state = HalfOpen
		s.probing = true
		return true, true
	default: // HalfOpen
		if s.probing {
			return false, false
		}
		s.probing = true
		return true, true
	}
}

// leave records what a call returned.
//
// A call that failed with a nil context, or with one that had ended by the time
// it returned, whether before the call was made or while it was, is taken to
// have failed for the caller's reason, whatever the store returned, and counts
// neither against the store nor for it. If it was the probe, the breaker
// stays half-open and another call probes; such a probe used to close the
// breaker. Asking a nil context whether it had ended panicked. An error the
// caller's own transaction function returned is taken the same way, because a
// store may run that function before it has asked the backend anything. A probe
// that succeeded closes the breaker whatever its context says, because the store
// underneath answered it, and so does a probe that failed with a live context
// and a failure of a kind that does not count. The breaker cannot tell an
// answer the backend gave from one the store underneath gave without asking
// it, so [Store.NewIterator] and a batch with nothing in it, which many stores
// answer without asking, are never the probe.
func (s *Store) leave(ctx context.Context, probe bool, err error) {
	callers := err != nil && (ctx == nil || ctx.Err() != nil || errkind.Callers(err))
	failed := err != nil && !callers && s.opts.Counts(errkind.Of(err))

	s.mu.Lock()
	defer s.mu.Unlock()

	if probe {
		s.probing = false
		switch {
		case failed:
			s.trip()
		case callers:
			// Nothing was learned about the backend, so the breaker stays
			// half-open for the next call to find out.
		default:
			// The store underneath answered, with no error or with a failure
			// of a kind that does not count, and the breaker takes that as the
			// backend answering. Everything counted before the breaker opened
			// is about a backend that is no longer failing.
			s.state = Closed
			s.failures = 0
		}
		return
	}
	if !failed || s.state != Closed {
		return
	}

	now := s.clock.Now()
	if s.failures == 0 || now.Sub(s.since) > s.opts.Window {
		s.since = now
		s.failures = 0
	}
	s.failures++
	if s.failures >= s.opts.Failures {
		s.trip()
	}
}

// trip opens the breaker for a cooldown. The caller holds the mutex.
func (s *Store) trip() {
	s.state = Open
	s.failures = 0
	s.until = s.clock.Now().Add(s.opts.Cooldown)
}

// admit returns the refusal owed a call that may not be made, or nil,
// without claiming the probe.
//
// It is what the sequence-returning methods, [Store.NewIterator] and
// [Store.batch] for a batch with nothing in it use, when they are called
// rather than when what they return is ranged or advanced: they are refused
// while the breaker is open and while a probe is in flight, and they are not
// probes, for the reasons [Store.Scan], [Store.NewIterator] and [Store.batch]
// give.
func (s *Store) admit(ctx context.Context, op iqkvs.Operation) error {
	if s.admits() {
		return nil
	}
	return s.refuse(ctx, op)
}

// admits reports whether a call that cannot be the probe may be made.
func (s *Store) admits() bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	switch s.state {
	case Closed:
		return true
	case Open:
		return !s.clock.Now().Before(s.until)
	default: // HalfOpen
		return !s.probing
	}
}

// observe counts a failure that arrived outside the ordinary call path.
func (s *Store) observe(ctx context.Context, err error) {
	if err == nil {
		return
	}
	s.leave(ctx, false, err)
}

// refuse is the error a call the breaker does not make is answered with.
//
// The store underneath, had it been asked, might have said something else
// first. The memory engines at their default report a nil context, then a
// closed store, then a cancelled context, ahead of every other answer but
// SetTTL's refusal of a time to live that is not positive, and a refusal in
// their place that said the backend is unavailable and worth trying again
// would blame the backend for a caller's nil context, and tell the caller of a
// closed store to retry. So those three come first here too, in that order:
// a nil context as [iqkvs.ErrInvalidArgument], a store closed through this
// one's Close as [iqkvs.ErrClosed], and a context that has ended as its own
// error. A store underneath that was closed other than through this one is not
// seen: only this store's Close sets the flag read here.
//
// The breaker's own refusal names no backend and no address: what it says is
// that this store is not being called at the moment, which is a condition of
// this wrapper. refuse is called without the mutex held, because it asks the
// caller's context whether it has ended.
func (s *Store) refuse(ctx context.Context, op iqkvs.Operation) error {
	switch {
	case ctx == nil:
		return &iqkvs.OpError{
			Operation: op, Driver: s.desc.Driver, Kind: iqkvs.KindInvalid,
			Retry: iqkvs.RetryNever, Err: iqkvs.ErrInvalidArgument,
		}
	case s.closed.Load():
		return &iqkvs.OpError{
			Operation: op, Driver: s.desc.Driver, Kind: iqkvs.KindClosed,
			Retry: iqkvs.RetryNever, Err: iqkvs.ErrClosed,
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return &iqkvs.OpError{
		Operation: op,
		Driver:    s.desc.Driver,
		Kind:      iqkvs.KindNotAvailable,
		Retry:     iqkvs.RetryBackoff,
		Err: fmt.Errorf("%w: iqkvs/breaker: the circuit is open after %d failures in %s",
			iqkvs.ErrUnavailable, s.opts.Failures, s.opts.Window),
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
