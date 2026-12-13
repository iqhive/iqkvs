package legacy

import (
	"context"
	"errors"
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// imported is the behaviour behind what [Import] returns.
//
// It is unexported, and [Import] returns [iqkvs.Store], because the store's
// method set has to match its descriptor and the descriptor depends on which
// backend is underneath: KVSBigTable's StorageExpire fails for every key, so
// an imported Bigtable store has no CapTTL and must therefore not have a
// SetTTL method either. A caller that reaches past the interface can still get
// at what it needs without a named type, through iqkvs.Inspect for the
// descriptor and through
//
//	interface{ Unwrap() GenericKVStore }
//
// for the store underneath.
type imported struct {
	g   GenericKVStore
	cfg importConfig
	d   iqkvs.Descriptor
	now func() time.Time

	// mu guards deadlines.
	mu sync.Mutex
	// deadlines remembers when a key this store gave an expiry to will expire.
	//
	// It exists for one case and is worth the machinery only because that case
	// is a silent data loss. [iqkvs.Counter] says an expiry applies when the
	// increment creates the key and that a later increment leaves an existing
	// expiry alone. An increment here is a read, a decode and a write, and the
	// only write the interface underneath has is StorageSave, which clears the
	// expiry (storage_memory.go:113 writes with cache.NoExpiration, and SET
	// does the same on Redis). So an increment would quietly make a temporary
	// key permanent, and no amount of documentation makes that acceptable in a
	// counter that also advertises expiries.
	//
	// What is remembered is only what this store set itself, measured on the
	// same clock the store underneath expires on. An expiry set by another
	// process, or before this process started, is not here, and an increment
	// then loses it exactly as the incumbent did. It is a repair of the common
	// case and not a claim about the general one, which is why the descriptor
	// says so in a note.
	deadlines map[string]time.Time
}

// IsIncumbentMiss reports whether an error from a [GenericKVStore] means the
// key was not there.
//
// It answers the question without importing apierror, by asking the error for
// the one method that settles it. apierror's *APIError has StatusHTTP() int,
// and Go satisfies interfaces structurally, so an errors.As for that method set
// reaches the incumbent's own error through any number of fmt.Errorf wrappings
// and returns the code it carries. apierror.Is404Error is GetErrorCode(err) ==
// 404 and GetErrorCode reads the same field, so the two agree on every error
// the incumbent constructs.
//
// It does not agree with apierror on a gRPC status error, which
// apierror.GetErrorCode also maps and which recognising here would mean
// importing grpc. An application whose incumbent store returns those passes
// its own test to [WithMissTest].
//
// KVSRedis reported a miss as (nil, nil) rather than as an error, which is not
// an error at all and so is not this function's business; [Import] handles it
// where the value comes back.
func IsIncumbentMiss(err error) bool {
	if err == nil {
		return false
	}
	var coded interface{ StatusHTTP() int }
	if errors.As(err, &coded) {
		return coded.StatusHTTP() == 404
	}
	return errors.Is(err, iqkvs.ErrNotFound)
}

// Import puts a [GenericKVStore] behind this repository's interface, so that
// code written against [iqkvs.Store] can run over a backend the migration has
// not reached.
//
// It is the other half of the migration from [Adapt], and it is the half that
// has to give things up, because the interface underneath it cannot do them.
// The descriptor it publishes says exactly what is left: Store, [iqkvs.Exister]
// and [iqkvs.Counter], with [iqkvs.CapTTL] at [iqkvs.EmulatedWeak] because an
// expiry is a second call after the write. A requirement for anything else is
// refused by [iqkvs.Require] rather than discovered at the call, which is the
// whole point of publishing it.
//
// Three things it deliberately does not publish:
//
// Enumeration. The incumbent has StoragePrefixScan, but its three backends did
// not agree on what a prefix is: two read it literally and Redis passed it to
// KEYS with a "*" appended and no escaping. Publishing [iqkvs.Scanner] would
// publish an enumeration whose key set depends on which backend is underneath,
// which is the class of difference this repository's descriptor exists to stop
// being silent. Callers that need the incumbent's scan call it through the
// incumbent's interface, where its behaviour is the incumbent's problem.
//
// Native counters. StorageIncr and StorageDecr add exactly one and report
// failure as a 500 that means either "not an integer" or "not ready", and a
// [iqkvs.Counter] that cannot return [iqkvs.ErrNotAnInteger] is not one.
// Increment is therefore a read, a decode and a write, which is what the
// incumbent's own memory backend did anyway, and the support level says so.
//
// Cancellation. See [imported.Get].
func Import(g GenericKVStore, opts ...ImportOption) iqkvs.Store {
	cfg := importDefaults()
	for _, o := range opts {
		if o != nil {
			o(&cfg)
		}
	}
	s := &imported{
		g:         g,
		cfg:       cfg,
		d:         describe(cfg.backend, cfg.name),
		now:       time.Now,
		deadlines: map[string]time.Time{},
	}
	// The deadlines this store remembers have to be measured on the clock the
	// store underneath expires on, or they are worse than useless. A store
	// that can tell the time is asked; nothing else can be, and time.Now is
	// then the only answer available.
	if clocked, ok := g.(interface{ Now() time.Time }); ok {
		s.now = clocked.Now
	}
	if !s.d.Capabilities.Has(iqkvs.CapTTL) {
		return withoutExpiry{inner: s}
	}
	return s
}

// withoutExpiry is an imported store whose backend has no working expiry.
//
// It forwards by hand rather than embedding, for the reason every wrapper in
// this repository forwards by hand: embedding promotes the methods of what is
// embedded, so an embedded *imported would bring SetTTL and Touch with it and
// the store would implement an interface its descriptor says it does not have.
// That is exactly the defect the consistency check exists to find, and writing
// six lines out is what makes the check able to find it.
type withoutExpiry struct{ inner *imported }

// Get is the imported store's own; only the expiry is withheld.
func (w withoutExpiry) Get(ctx context.Context, key string) ([]byte, bool, error) {
	return w.inner.Get(ctx, key)
}

// Set is the imported store's own; only the expiry is withheld.
func (w withoutExpiry) Set(ctx context.Context, key string, value []byte) error {
	return w.inner.Set(ctx, key, value)
}

// Delete is the imported store's own; only the expiry is withheld.
func (w withoutExpiry) Delete(ctx context.Context, key string) error {
	return w.inner.Delete(ctx, key)
}

// Exists is the imported store's own; only the expiry is withheld.
func (w withoutExpiry) Exists(ctx context.Context, key string) (bool, error) {
	return w.inner.Exists(ctx, key)
}

// Increment is the imported store's own; only the expiry is withheld.
func (w withoutExpiry) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	return w.inner.Increment(ctx, key, delta, ttl)
}

// Ping is the imported store's own; only the expiry is withheld.
func (w withoutExpiry) Ping(ctx context.Context) error { return w.inner.Ping(ctx) }

// Descriptor is the imported store's own; only the expiry is withheld.
func (w withoutExpiry) Descriptor() iqkvs.Descriptor { return w.inner.Descriptor() }

func (w withoutExpiry) Unwrap() GenericKVStore { return w.inner.Unwrap() }

// describe builds the descriptor Import publishes.
func describe(b Backend, name string) iqkvs.Descriptor {
	profile, retention, durability, consistency, expiration := b.guarantees()

	support := map[iqkvs.Capability]iqkvs.SupportLevel{
		// StorageExists is a real existence test on KVSMemory and a GET whose
		// value is discarded on KVSRedis. Both answer the question correctly,
		// and the second costs a transfer, which is a cost and not a weaker
		// guarantee, so the level is the strong one.
		iqkvs.CapExists: iqkvs.EmulatedStrong,
		// A read, a decode and a write, so two callers racing lose an update.
		iqkvs.CapCounter: iqkvs.EmulatedWeak,
	}
	capabilities := b.capabilities()
	if capabilities.Has(iqkvs.CapTTL) {
		// An expiry is StorageSave followed by StorageExpire, so a failure
		// between them leaves a value stored with no expiry at all.
		support[iqkvs.CapTTL] = iqkvs.EmulatedWeak
	}

	notes := []string{
		// the driver report item 2 asks a store to honour cancellation. This one
		// cannot, and the limitation is published rather than passed over:
		// GenericKVStore has no context on any method, so a call already in
		// flight cannot be cancelled and a deadline cannot be communicated.
		// Every method here checks the context before it touches the store, so
		// a context cancelled before the call returns without a round trip,
		// and that is the whole of what cancellation means here.
		"cancellation is checked before each call and cannot interrupt one in flight: the interface underneath has no context",
		// The same in the other direction.
		"a context deadline bounds nothing the backing store does",
		// Enumeration is absent on purpose; the reason is in Import's doc.
		"enumeration is not published: the incumbent's three backends do not agree on what a prefix means",
	}
	if capabilities.Has(iqkvs.CapTTL) {
		notes = append(notes,
			"an increment preserves an expiry this store set itself, in this process; one set elsewhere is lost by an increment, as it was on the incumbent")
	}
	if capabilities.Has(iqkvs.CapTTL) && b.expireHidesAMiss() {
		notes = append(notes,
			"touch checks that the key exists and then sets its expiry, in two calls: a key that goes away between them is reported as found")
	}
	if b == BackendUnknown {
		notes = append(notes,
			"no incumbent backend was named, so every guarantee here is the weakest of the three; name one with WithIncumbentBackend")
	}

	return iqkvs.Descriptor{
		Driver:          "legacy",
		Implementation:  name,
		Profile:         profile,
		Capabilities:    capabilities,
		Support:         support,
		Probed:          false,
		CounterEncoding: iqkvs.DecimalASCII,
		Retention:       retention,
		Durability:      durability,
		Consistency:     consistency,
		Atomicity:       iqkvs.SingleKey,
		Ordering:        iqkvs.Unordered,
		Expiration:      expiration,
		TTL:             b.ttl(),
		Notes:           notes,
	}
}

// Descriptor returns what this store can actually do.
func (s *imported) Descriptor() iqkvs.Descriptor { return s.d }

// Unwrap returns the incumbent store underneath.
func (s *imported) Unwrap() GenericKVStore { return s.g }

// pre checks the caller's context before anything is sent.
//
// It is the whole of this store's cancellation. A context already cancelled
// returns here, so a caller that gave up before the call does not reach the
// backing store; a context cancelled while a call is in flight changes
// nothing, because the interface underneath has no way to be told.
func (s *imported) pre(ctx context.Context, op iqkvs.Operation, isWrite bool) error {
	if err := ctx.Err(); err != nil {
		return driverutil.Wrap(op, "legacy", err, driverutil.Classify(err, isWrite, false))
	}
	if s.g == nil || !s.g.Ready() {
		return driverutil.Wrap(op, "legacy", ErrNotReady,
			driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff})
	}
	return nil
}

// Get returns the value stored under key.
//
// A miss is (nil, false, nil) however the incumbent reported it: KVSRedis
// returned (nil, nil) and the others returned a 404, and both arrive here as
// the one miss this repository has. See [IsIncumbentMiss] and [WithMissTest].
func (s *imported) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := s.pre(ctx, iqkvs.OpGet, false); err != nil {
		return nil, false, err
	}
	value, err := s.g.StorageLoad(key)
	if err != nil {
		if s.cfg.isMiss(err) {
			return nil, false, nil
		}
		return nil, false, driverutil.Wrap(iqkvs.OpGet, "legacy", err, driverutil.Classify(err, false, true))
	}
	if value == nil {
		// KVSRedis' miss. An empty value stored deliberately comes back as a
		// non-nil empty slice, so this does not swallow one.
		return nil, false, nil
	}
	// KVSMemory returns the slice it is holding (storage_memory.go:56), so a
	// caller who modified a result modified the store. The returned bytes
	// belong to the caller here, which means they cannot be the store's.
	return append(make([]byte, 0, len(value)), value...), true, nil
}

// Set stores value under key with no expiry.
func (s *imported) Set(ctx context.Context, key string, value []byte) error {
	if err := s.pre(ctx, iqkvs.OpSet, true); err != nil {
		return err
	}
	value = ownedCopy(value)
	if err := s.g.StorageSave(key, value); err != nil {
		return driverutil.Wrap(iqkvs.OpSet, "legacy", err, driverutil.Classify(err, true, true))
	}
	s.forget(key)
	return nil
}

// ownedCopy returns the copy of a caller's value that is handed to the store
// underneath, which is never nil.
//
// The incumbent's memory backend stored a nil value happily and then refused to
// read it back: StorageLoad asserts the stored value to []byte and returns a
// 500 saying the type assertion failed when the result is nil
// (storage_memory.go:52-55). A value written here has to be readable here, so a
// nil slice is stored as an empty one, which is what every caller meant and
// what the round trip then preserves.
//
// The store underneath may keep the caller's slice rather than copy it:
// KVSMemory does exactly that (storage_memory.go:39), so a caller reusing its
// buffer changed what was stored. [iqkvs.Writer] says the store copies or fully
// consumes the value before returning, so the copy happens here, once, where
// the incumbent's behaviour stops being observable.
//
// make rather than append(nil, ...): appending nothing to a nil slice yields a
// nil slice.
func ownedCopy(value []byte) []byte {
	return append(make([]byte, 0, len(value)), value...)
}

// Delete removes key. A key that is not there is not an error.
func (s *imported) Delete(ctx context.Context, key string) error {
	if err := s.pre(ctx, iqkvs.OpDelete, true); err != nil {
		return err
	}
	if err := s.g.StorageDelete(key); err != nil {
		if s.cfg.isMiss(err) {
			return nil
		}
		return driverutil.Wrap(iqkvs.OpDelete, "legacy", err, driverutil.Classify(err, true, true))
	}
	s.forget(key)
	return nil
}

// Exists reports whether key is present.
func (s *imported) Exists(ctx context.Context, key string) (bool, error) {
	if err := s.pre(ctx, iqkvs.OpExists, false); err != nil {
		return false, err
	}
	found, err := s.g.StorageExists(key)
	if err != nil {
		if s.cfg.isMiss(err) {
			return false, nil
		}
		return false, driverutil.Wrap(iqkvs.OpExists, "legacy", err, driverutil.Classify(err, false, true))
	}
	return found, nil
}

// SetTTL stores value under key and sets its expiry.
//
// It is two calls, which is why the descriptor says [iqkvs.EmulatedWeak]: a
// failure between them leaves the value stored with no expiry, and a reader in
// between sees a key that will never go away. The incumbent had the same window
// and no way to close it.
func (s *imported) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if err := s.pre(ctx, iqkvs.OpSet, true); err != nil {
		return err
	}
	seconds, err := wholeSeconds(ttl)
	if err != nil {
		return driverutil.Invalid(iqkvs.OpSet, "legacy", err)
	}
	if err := s.g.StorageSave(key, ownedCopy(value)); err != nil {
		return driverutil.Wrap(iqkvs.OpSet, "legacy", err, driverutil.Classify(err, true, true))
	}
	// The save cleared any earlier expiry. If the new one now fails, an
	// increment that restored the earlier one would delete a value that has none.
	s.forget(key)
	if err := s.g.StorageExpire(key, seconds); err != nil {
		return expireFailed(iqkvs.OpSet, err)
	}
	s.remember(key, seconds)
	return nil
}

// expireFailed reports a StorageExpire that failed after the StorageSave of the
// same operation had succeeded.
//
// The value is already stored, so the operation is ambiguous whatever the
// failure was, including one [driverutil.Classify] does not recognise and
// reports as a write that did not happen. A caller told that would not know to
// look for a value with no expiry, or would count an increment twice.
func expireFailed(op iqkvs.Operation, err error) error {
	c := driverutil.Classify(err, true, true)
	c.Retry, c.Ambiguous = iqkvs.RetryUnsafe, true
	return driverutil.Wrap(op, "legacy", err, c)
}

// Touch sets a new expiry on an existing key.
//
// KVSRedis returned nil from StorageExpire whether or not the key was there
// (storage_redis.go:198), so over it, and over a backend nobody named, a nil is
// not evidence of a key and StorageExists is asked first. A key that goes away
// between the two calls is still reported as found, and the descriptor says so:
// the interface underneath has no call that answers both at once.
func (s *imported) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	if err := s.pre(ctx, iqkvs.OpTouch, true); err != nil {
		return false, err
	}
	seconds, err := wholeSeconds(ttl)
	if err != nil {
		return false, driverutil.Invalid(iqkvs.OpTouch, "legacy", err)
	}
	if s.cfg.backend.expireHidesAMiss() {
		found, err := s.g.StorageExists(key)
		switch {
		case err != nil && !s.cfg.isMiss(err):
			return false, driverutil.Wrap(iqkvs.OpTouch, "legacy", err, driverutil.Classify(err, false, true))
		case err != nil || !found:
			return false, nil
		}
	}
	if err := s.g.StorageExpire(key, seconds); err != nil {
		if s.cfg.isMiss(err) {
			return false, nil
		}
		return false, driverutil.Wrap(iqkvs.OpTouch, "legacy", err, driverutil.Classify(err, true, true))
	}
	s.remember(key, seconds)
	return true, nil
}

// Increment adds delta to the counter under key and returns the result.
//
// It reads, decodes, adds and writes, rather than calling StorageIncr, for the
// reason [Import] gives: the incumbent's own increment adds exactly one and
// cannot say why it failed. Two callers doing this at once lose an update,
// which the descriptor declares by putting [iqkvs.CapCounter] at
// [iqkvs.EmulatedWeak] rather than by hoping nobody notices.
func (s *imported) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	if err := s.pre(ctx, iqkvs.OpIncrement, true); err != nil {
		return 0, err
	}
	seconds := 0
	if ttl != 0 {
		var err error
		if seconds, err = wholeSeconds(ttl); err != nil {
			return 0, driverutil.Invalid(iqkvs.OpIncrement, "legacy", err)
		}
	}

	current, err := s.g.StorageLoad(key)
	found := true
	if err != nil {
		if !s.cfg.isMiss(err) {
			return 0, driverutil.Wrap(iqkvs.OpIncrement, "legacy", err, driverutil.Classify(err, false, true))
		}
		found, current = false, nil
	}
	if current == nil {
		found = false
	}

	var n int64
	if found && len(current) > 0 {
		n, err = strconv.ParseInt(string(current), 10, 64)
		if err != nil {
			return 0, driverutil.Wrap(iqkvs.OpIncrement, "legacy", iqkvs.ErrNotAnInteger,
				driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
		}
	}

	sum, ok := addChecked(n, delta)
	if !ok {
		return 0, driverutil.Wrap(iqkvs.OpIncrement, "legacy", iqkvs.ErrOverflow,
			driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
	}

	// What the expiry has to be after the write, decided before it, because
	// StorageSave clears whatever was there.
	//
	// An expiry applies only where this call created the key, which is what
	// [iqkvs.Counter] says and what a counter that refreshed its own expiry on
	// every increment would get wrong. Where the key existed, the expiry this
	// store gave it has to be put back, because the write is about to remove
	// it; see the comment on deadlines.
	restore := 0
	switch {
	case !found && seconds > 0:
		restore = seconds
	case found:
		restore = s.remaining(key)
	}

	if err := s.g.StorageSave(key, strconv.AppendInt(nil, sum, 10)); err != nil {
		return 0, driverutil.Wrap(iqkvs.OpIncrement, "legacy", err, driverutil.Classify(err, true, true))
	}
	s.forget(key)
	if restore > 0 {
		if err := s.g.StorageExpire(key, restore); err != nil {
			return 0, expireFailed(iqkvs.OpIncrement, err)
		}
		s.remember(key, restore)
	}
	return sum, nil
}

// remember records that key expires after seconds from now.
//
// It sweeps what has already expired whenever the table is larger than a
// handful, so that a program that gives every key an expiry does not accumulate
// one entry per key it has ever written. The sweep is the whole of the bound:
// entries only survive while the keys they describe are still alive, which is
// the same population the store underneath is holding.
func (s *imported) remember(key string, seconds int) {
	if seconds <= 0 {
		return
	}
	deadline := s.now().Add(time.Duration(seconds) * time.Second)

	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.deadlines) >= sweepAbove {
		now := s.now()
		for k, d := range s.deadlines {
			if !d.After(now) {
				delete(s.deadlines, k)
			}
		}
	}
	s.deadlines[key] = deadline
}

// remaining returns the whole seconds left on an expiry this store set, or zero
// when it did not set one or the one it set has passed. It rounds up, so that a
// key restored from it never disappears earlier than it would have.
func (s *imported) remaining(key string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	deadline, ok := s.deadlines[key]
	if !ok {
		return 0
	}
	left := deadline.Sub(s.now())
	if left <= 0 {
		delete(s.deadlines, key)
		return 0
	}
	seconds, err := wholeSeconds(left)
	if err != nil {
		return 0
	}
	return seconds
}

// forget drops any expiry remembered for key.
func (s *imported) forget(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.deadlines, key)
}

// sweepAbove is how large the deadline table grows before expired entries are
// removed from it.
const sweepAbove = 64

// Ping reports whether the incumbent store says it is ready. It is the only
// health signal the interface underneath has, and it is a field rather than a
// round trip on every incumbent backend, so it detects a store that never
// started and not one that has since gone away.
func (s *imported) Ping(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return driverutil.Wrap(iqkvs.OpPing, "legacy", err, driverutil.Classify(err, false, false))
	}
	if s.g == nil || !s.g.Ready() {
		return driverutil.Wrap(iqkvs.OpPing, "legacy", ErrNotReady,
			driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff})
	}
	return nil
}

// wholeSeconds converts an expiry to the whole seconds StorageExpire takes,
// rounding up so that a key never disappears before the caller asked. An expiry
// past what a 32-bit int holds is refused rather than shortened to fit, for the
// same reason.
func wholeSeconds(ttl time.Duration) (int, error) {
	if ttl <= 0 {
		return 0, iqkvs.ErrInvalidTTL
	}
	seconds := driverutil.TTLSeconds(ttl)
	if seconds > math.MaxInt32 {
		return 0, iqkvs.ErrInvalidTTL
	}
	return int(seconds), nil
}

// addChecked adds two signed 64-bit integers, reporting overflow rather than
// wrapping.
func addChecked(a, b int64) (int64, bool) {
	sum := a + b
	if (b > 0 && sum < a) || (b < 0 && sum > a) {
		return 0, false
	}
	return sum, true
}

var (
	_ iqkvs.Store     = (*imported)(nil)
	_ iqkvs.Exister   = (*imported)(nil)
	_ iqkvs.Counter   = (*imported)(nil)
	_ iqkvs.TTLWriter = (*imported)(nil)
	_ iqkvs.Toucher   = (*imported)(nil)
	_ iqkvs.Pinger    = (*imported)(nil)

	_ iqkvs.Store   = withoutExpiry{}
	_ iqkvs.Exister = withoutExpiry{}
	_ iqkvs.Counter = withoutExpiry{}
	_ iqkvs.Pinger  = withoutExpiry{}
)
