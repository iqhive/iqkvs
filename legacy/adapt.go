package legacy

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/iqhive/iqkvs"
)

// Adapter is what [Adapt] returns. It is exported for the one method that is
// not on [GenericKVStore]: [Adapter.FlushPendingSave], which only matters with
// [WithAtomicExpire]. Callers hold the interface.
type Adapter struct {
	store    iqkvs.Store
	features iqkvs.FeatureSet
	desc     iqkvs.Descriptor
	cfg      config

	// saves guards pending and landing. It is not mu, which Ready holds across
	// a ping, and it is never held across a call to the store.
	saves   sync.Mutex
	pending *pendingSave
	landing map[string]*landingSave

	// mu guards what Ready remembers.
	mu      sync.Mutex
	ready   bool
	readyAt time.Time
	pinged  bool
}

// pendingSave is a write [WithAtomicExpire] has accepted and not performed.
type pendingSave struct {
	key   string
	value []byte
}

// Adapt puts an [iqkvs.Store] behind the incumbent's interface, so that a call
// site holding a [GenericKVStore] keeps compiling while what is underneath is
// a store from this repository.
//
// It is the one-line half of the migration: the line that constructs the
// incumbent store changes, and nothing else at that call site does, until the
// call site itself is rewritten against [iqkvs.Store]. What it cannot make
// identical is listed in docs/migration/quirks.md, and the one worth reading
// before the first call is the miss: see [WithMissError].
//
// A nil store is not a failure here. The incumbent's constructors logged and
// returned nil, so its callers routinely held a nil store, and every incumbent
// method answered that by testing Ready and refusing rather than panicking.
// Adapt(nil) behaves the same way: Ready reports false and every method returns
// [ErrNotReady].
func Adapt(s iqkvs.Store, opts ...Option) GenericKVStore {
	cfg := defaults()
	for _, o := range opts {
		if o != nil {
			o(&cfg)
		}
	}
	a := &Adapter{store: s, cfg: cfg}
	if s != nil {
		a.features = iqkvs.FeaturesOf(s)
		a.desc = iqkvs.Inspect(s)
	}
	return a
}

// ctx is the context every adapted call runs under.
//
// The incumbent's interface has no context on any method, so there is no
// caller context to pass and none can be invented: a deadline this module
// chose would be a deadline no caller asked for, and cancelling on a context
// the caller cannot see is worse than not cancelling. Calls therefore run
// under the background context, exactly as the incumbent's did, and a caller
// who wants cancellation has finished migrating and is using [iqkvs.Store]
// directly.
func (a *Adapter) ctx() context.Context { return context.Background() }

// Ready reports whether the backend answers.
//
// The incumbent's Ready returned a field set at construction and never
// revisited, so a backend that went away stayed ready for ever, which is the
// defect [iqkvs.Pinger] exists to fix. This one pings, at most once per
// [WithReadyTTL], and reports the last answer in between. A store with no
// Pinger is in this process, where the incumbent's answer was right, and
// reports ready.
func (a *Adapter) Ready() bool {
	if a == nil || a.store == nil {
		// Compat: Q-21 docs/migration/incumbent.md#a-nil-store-is-not-ready
		// -- every incumbent Ready tested its receiver for nil first.
		return false
	}
	p, ok := a.features.Pinger()
	if !ok {
		return true
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	if a.pinged && a.cfg.readyTTL > 0 && a.cfg.now().Sub(a.readyAt) < a.cfg.readyTTL {
		return a.ready
	}

	ctx := a.ctx()
	if a.cfg.readyTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, a.cfg.readyTimeout)
		defer cancel()
	}
	a.ready = p.Ping(ctx) == nil
	a.readyAt = a.cfg.now()
	a.pinged = true
	return a.ready
}

// StorageLoad returns the value stored under key.
func (a *Adapter) StorageLoad(key string) ([]byte, error) {
	if a.store == nil {
		return nil, ErrNotReady
	}
	if err := a.FlushPendingSave(); err != nil {
		return nil, err
	}
	if value, ok := a.landingValue(key); ok {
		return value, nil
	}
	value, found, err := a.store.Get(a.ctx(), key)
	if err != nil {
		return nil, err
	}
	if !found {
		// Compat: Q-01 docs/migration/incumbent.md#three-miss-representations
		// -- KVSMemory and KVSBigTable returned a 404; KVSRedis returned (nil, nil).
		return nil, a.cfg.miss()
	}
	return value, nil
}

// StorageSave stores value under key, removing any expiry the key had, which
// is what the incumbent's memory backend did by writing with cache.NoExpiration
// and what SET does on Redis.
func (a *Adapter) StorageSave(key string, value []byte) error {
	if a.store == nil {
		return ErrNotReady
	}
	if a.cfg.atomicExpire {
		return a.deferSave(&pendingSave{key: key, value: append([]byte(nil), value...)})
	}
	// Compat: Q-16 docs/migration/incumbent.md#memory-values-aliased-the-callers-slice
	// -- the incumbent kept the caller's slice; every store here copies it.
	return a.store.Set(a.ctx(), key, value)
}

// deferSave records p as the deferred save, once the one before it is flushed.
//
// Another call can defer a save of its own while this one flushes, so the slot
// is looked at again after each flush: p would otherwise replace that save, and
// it would never be written.
func (a *Adapter) deferSave(p *pendingSave) error {
	for {
		a.saves.Lock()
		if a.pending == nil {
			a.pending = p
			a.saves.Unlock()
			return nil
		}
		a.saves.Unlock()
		if err := a.FlushPendingSave(); err != nil {
			return err
		}
	}
}

// FlushPendingSave performs a write [WithAtomicExpire] deferred, if there is
// one. It is a no-op otherwise and is safe to call at any time.
//
// It never waits for another call. Where an earlier save of the same key is
// still being written, the call writing that one writes this one after it and
// reports its error, and this returns nil.
func (a *Adapter) FlushPendingSave() error {
	if !a.cfg.atomicExpire || a.store == nil {
		return nil
	}
	a.saves.Lock()
	p := a.pending
	a.pending = nil
	if p == nil {
		a.saves.Unlock()
		return nil
	}
	if f := a.landing[p.key]; f != nil {
		f.next = p
		a.saves.Unlock()
		return nil
	}
	f := a.beginLanding(p)
	a.saves.Unlock()
	return a.land(f, func() error { return a.store.Set(a.ctx(), p.key, p.value) })
}

// landingSave is a deferred save being written to the store.
//
// Two calls can each be writing a deferred save of one key, and the store would
// keep whichever arrived last rather than whichever the caller saved last. So a
// key has at most one of these, and a later save of it goes in next.
//
// It is a record rather than a lock held across the write because the write can
// call back into this adapter: a store that tells a hook about each key it
// wrote has the hook read that key, or write another, before the write returns.
type landingSave struct {
	current *pendingSave
	// next is the newest save handed over while current is being written. One
	// is enough: a save it replaces would have been overwritten at once.
	next *pendingSave
	done chan struct{}
}

// beginLanding claims p's key for one write. The caller holds saves, has seen
// that nothing is landing on the key, and passes the result to land.
func (a *Adapter) beginLanding(p *pendingSave) *landingSave {
	f := &landingSave{current: p, done: make(chan struct{})}
	if a.landing == nil {
		a.landing = map[string]*landingSave{}
	}
	a.landing[p.key] = f
	return f
}

// land performs write, then every save handed over meanwhile, and gives up the
// key. It returns the errors of all of them, because the calls that handed the
// later ones over have already returned.
func (a *Adapter) land(f *landingSave, write func() error) error {
	key := f.current.key
	released := false
	defer func() {
		// Only a store that panicked leaves this to do. A caller that recovers
		// would otherwise find every later delete of the key waiting for ever.
		if !released {
			a.saves.Lock()
			delete(a.landing, key)
			close(f.done)
			a.saves.Unlock()
		}
	}()

	err := write()
	for {
		a.saves.Lock()
		p := f.next
		if p == nil {
			delete(a.landing, key)
			close(f.done)
			released = true
			a.saves.Unlock()
			return err
		}
		f.current, f.next = p, nil
		a.saves.Unlock()
		err = errors.Join(err, a.store.Set(a.ctx(), key, p.value))
	}
}

// awaitLanding returns, holding saves, once nothing is landing on key.
func (a *Adapter) awaitLanding(key string) {
	a.saves.Lock()
	for f := a.landing[key]; f != nil; f = a.landing[key] {
		a.saves.Unlock()
		<-f.done
		a.saves.Lock()
	}
}

// settle flushes the deferred save and waits for any save of key to land, so
// that a write to key which is not a deferred save comes after the saves made
// before it.
func (a *Adapter) settle(key string) error {
	if err := a.FlushPendingSave(); err != nil {
		return err
	}
	if a.cfg.atomicExpire {
		a.awaitLanding(key)
		a.saves.Unlock()
	}
	return nil
}

// landingValue returns a copy of the newest value being written to key, if one
// is. A read answers with it rather than waiting, because the read may be made
// by a hook inside that very write.
func (a *Adapter) landingValue(key string) ([]byte, bool) {
	if !a.cfg.atomicExpire {
		return nil, false
	}
	a.saves.Lock()
	defer a.saves.Unlock()
	f := a.landing[key]
	if f == nil {
		return nil, false
	}
	p := f.current
	if f.next != nil {
		p = f.next
	}
	return append(make([]byte, 0, len(p.value)), p.value...), true
}

// takePending claims the deferred write for key, if it is that key's, once the
// saves of key before it have landed. The caller passes what it gets to land.
func (a *Adapter) takePending(key string) *landingSave {
	if !a.cfg.atomicExpire {
		return nil
	}
	a.awaitLanding(key)
	defer a.saves.Unlock()
	if a.pending == nil || a.pending.key != key {
		return nil
	}
	p := a.pending
	a.pending = nil
	return a.beginLanding(p)
}

// StorageExpire sets an expiry on an existing key.
//
// The incumbent wrote the value and its expiry as two calls and could not do
// otherwise, which is the window [iqkvs.TTLWriter] closes and [WithAtomicExpire]
// uses. Without that option this is a touch: the value is not rewritten, which
// is what both incumbent backends did.
func (a *Adapter) StorageExpire(key string, seconds int) error {
	if a.store == nil {
		return ErrNotReady
	}

	if seconds <= 0 {
		return a.expireNonPositive(key)
	}

	ttl := time.Duration(seconds) * time.Second

	// Compat: Q-03 docs/migration/incumbent.md#save-and-expire-were-two-calls
	// -- with WithAtomicExpire the deferred save and this expiry become one SetTTL.
	if f := a.takePending(key); f != nil {
		value := f.current.value
		if w, ok := a.features.TTLWriter(); ok {
			return a.land(f, func() error { return w.SetTTL(a.ctx(), key, value, ttl) })
		}
		if err := a.land(f, func() error { return a.store.Set(a.ctx(), key, value) }); err != nil {
			return err
		}
	}
	if err := a.settle(key); err != nil {
		return err
	}

	if t, ok := a.features.Toucher(); ok {
		found, err := t.Touch(a.ctx(), key, ttl)
		if err != nil {
			return err
		}
		if !found {
			// Compat: Q-02 docs/migration/incumbent.md#expire-on-an-absent-key
			// -- KVSMemory returned a 404 and KVSRedis returned nil.
			return a.cfg.miss()
		}
		return nil
	}

	w, ok := a.features.TTLWriter()
	if !ok {
		return fmt.Errorf("iqkvs/legacy: StorageExpire: %w", iqkvs.ErrUnsupported)
	}
	value, found, err := a.store.Get(a.ctx(), key)
	if err != nil {
		return err
	}
	if !found {
		// Compat: Q-02 docs/migration/incumbent.md#expire-on-an-absent-key
		// -- the same answer by the other route, for a store with no Toucher.
		return a.cfg.miss()
	}
	return w.SetTTL(a.ctx(), key, value, ttl)
}

// expireNonPositive is StorageExpire with seconds at or below zero, where the
// incumbent's two backends did opposite things.
func (a *Adapter) expireNonPositive(key string) error {
	if err := a.settle(key); err != nil {
		return err
	}
	if a.cfg.redisMiss {
		// Compat: Q-17 docs/migration/incumbent.md#a-non-positive-expiry
		// -- EXPIRE with zero or a negative number of seconds deletes the key.
		return a.store.Delete(a.ctx(), key)
	}

	// Compat: Q-17 docs/migration/incumbent.md#a-non-positive-expiry
	// -- go-cache stored a non-positive duration as no expiry at all, so the
	// key became permanent; nothing was deleted and nothing failed.
	if p, ok := a.features.Persister(); ok {
		found, err := p.Persist(a.ctx(), key)
		if err != nil {
			return err
		}
		if !found {
			return a.cfg.miss()
		}
		return nil
	}
	value, found, err := a.store.Get(a.ctx(), key)
	if err != nil {
		return err
	}
	if !found {
		return a.cfg.miss()
	}
	return a.store.Set(a.ctx(), key, value)
}

// StorageExists reports whether key is present.
func (a *Adapter) StorageExists(key string) (bool, error) {
	if a.store == nil {
		return false, ErrNotReady
	}
	if err := a.FlushPendingSave(); err != nil {
		return false, err
	}
	if _, ok := a.landingValue(key); ok {
		return true, nil
	}
	// Compat: Q-06 docs/migration/incumbent.md#redis-exists-discarded-its-error
	// -- KVSRedis fetched the whole value with GET and replaced every error
	// that was not redis.ErrNil with the string "Database query execution 1".
	if e, ok := a.features.Exister(); ok {
		return e.Exists(a.ctx(), key)
	}
	_, found, err := a.store.Get(a.ctx(), key)
	if err != nil {
		return false, err
	}
	return found, nil
}

// StorageDelete removes key. Deleting a key that is not there is not an error,
// which is what all three incumbent backends did.
func (a *Adapter) StorageDelete(key string) error {
	if a.store == nil {
		return ErrNotReady
	}
	if err := a.settle(key); err != nil {
		return err
	}
	return a.store.Delete(a.ctx(), key)
}

// StoragePrefixScan returns the keys beginning with keyprefix.
//
// The prefix is literal. The incumbent's memory backend read it literally with
// strings.HasPrefix and its Bigtable backend read it literally with a prefix
// range, while its Redis backend passed it to KEYS with a "*" appended and no
// escaping, so a prefix containing "[", "?" or "*" selected a different set of
// keys depending on which backend answered. Two of three, and the one the
// tests ran against, read it literally.
func (a *Adapter) StoragePrefixScan(keyprefix string) ([]string, error) {
	if a.store == nil {
		return nil, ErrNotReady
	}
	if err := a.FlushPendingSave(); err != nil {
		return nil, err
	}
	sc, ok := a.features.Scanner()
	if !ok {
		return nil, fmt.Errorf("iqkvs/legacy: StoragePrefixScan: %w", iqkvs.ErrUnsupported)
	}

	o := iqkvs.ScanOptions{Prefix: keyprefix}
	switch {
	case a.cfg.scanLimit > 0:
		// One more than the limit, so that reaching it is distinguishable from
		// a key space that happens to be exactly that size.
		o.Limit = a.cfg.scanLimit + 1
	default:
		// Compat: Q-04 docs/migration/incumbent.md#prefix-scan-was-unbounded
		// -- WithScanLimit(0) restores the incumbent's unbounded materialisation.
		o.Unbounded = true
	}

	// Compat: Q-05 docs/migration/incumbent.md#an-empty-scan-returns-nil
	// -- KVSMemory and KVSRedis returned a nil slice, so this one starts nil.
	var keys []string
	for k, err := range sc.Keys(a.ctx(), o) {
		if err != nil {
			return nil, err
		}
		keys = append(keys, k)
		if a.cfg.scanLimit > 0 && len(keys) > a.cfg.scanLimit {
			return nil, fmt.Errorf("iqkvs/legacy: StoragePrefixScan reached %d keys: %w",
				a.cfg.scanLimit, iqkvs.ErrBatchTooLarge)
		}
	}
	return keys, nil
}

// StorageIncr adds one to the value under key and returns the result.
func (a *Adapter) StorageIncr(key string) (int, error) { return a.increment(key, 1) }

// StorageDecr subtracts one from the value under key and returns the result.
func (a *Adapter) StorageDecr(key string) (int, error) { return a.increment(key, -1) }

// increment is StorageIncr and StorageDecr, which the incumbent's memory and
// Bigtable backends also wrote as one function taking the delta.
func (a *Adapter) increment(key string, delta int64) (int, error) {
	if a.store == nil {
		return 0, ErrNotReady
	}
	if err := a.settle(key); err != nil {
		return 0, err
	}
	c, ok := a.features.Counter()
	if !ok {
		return 0, fmt.Errorf("iqkvs/legacy: StorageIncr: %w", iqkvs.ErrUnsupported)
	}
	// Compat: Q-08 docs/migration/incumbent.md#a-value-and-a-counter-share-a-representation
	// -- the incumbent's own test increments a value saved as the text "12345"
	// to 12346, which holds only where a counter is decimal text.
	native := a.cfg.nativeCounters && a.desc.CounterEncoding == iqkvs.CounterEncodingNative
	if a.desc.CounterEncoding != iqkvs.DecimalASCII && !native {
		return 0, fmt.Errorf(
			"iqkvs/legacy: StorageIncr over a store whose counters are %v, not decimal text: %w",
			a.desc.CounterEncoding, iqkvs.ErrUnsupported)
	}
	n, err := c.Increment(a.ctx(), key, delta, 0)
	if err != nil {
		return 0, err
	}
	// Compat: Q-09 docs/migration/incumbent.md#counters-narrow-to-int
	// -- the incumbent returned int and truncated silently where int is 32 bits.
	if n > math.MaxInt || n < math.MinInt {
		return 0, fmt.Errorf("iqkvs/legacy: counter does not fit in an int: %w", iqkvs.ErrOverflow)
	}
	return int(n), nil
}

// Descriptor returns the descriptor of the store underneath, so that a caller
// part way through a migration can ask what it actually has. It is not on
// [GenericKVStore]; reaching it means holding the [Adapter].
func (a *Adapter) Descriptor() iqkvs.Descriptor { return a.desc }

// Unwrap returns the store this adapter was built over.
func (a *Adapter) Unwrap() iqkvs.Store { return a.store }

// ensure the adapter satisfies the interface it exists to satisfy.
var _ GenericKVStore = (*Adapter)(nil)
