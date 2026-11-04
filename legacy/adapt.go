package legacy

import (
	"context"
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

	mu      sync.Mutex
	pending *pendingSave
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
	if err := a.FlushPendingSave(); err != nil {
		return err
	}
	if a.cfg.atomicExpire {
		a.mu.Lock()
		a.pending = &pendingSave{key: key, value: append([]byte(nil), value...)}
		a.mu.Unlock()
		return nil
	}
	// Compat: Q-16 docs/migration/incumbent.md#memory-values-aliased-the-callers-slice
	// -- the incumbent kept the caller's slice; every store here copies it.
	return a.store.Set(a.ctx(), key, value)
}

// FlushPendingSave performs a write [WithAtomicExpire] deferred, if there is
// one. It is a no-op otherwise and is safe to call at any time.
func (a *Adapter) FlushPendingSave() error {
	if !a.cfg.atomicExpire || a.store == nil {
		return nil
	}
	a.mu.Lock()
	p := a.pending
	a.pending = nil
	a.mu.Unlock()
	if p == nil {
		return nil
	}
	return a.store.Set(a.ctx(), p.key, p.value)
}

// takePending returns and clears a deferred write for key, if it is that key's.
func (a *Adapter) takePending(key string) *pendingSave {
	if !a.cfg.atomicExpire {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.pending == nil || a.pending.key != key {
		return nil
	}
	p := a.pending
	a.pending = nil
	return p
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
	if p := a.takePending(key); p != nil {
		if w, ok := a.features.TTLWriter(); ok {
			return w.SetTTL(a.ctx(), key, p.value, ttl)
		}
		if err := a.store.Set(a.ctx(), p.key, p.value); err != nil {
			return err
		}
	}
	if err := a.FlushPendingSave(); err != nil {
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
	if err := a.FlushPendingSave(); err != nil {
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
	if err := a.FlushPendingSave(); err != nil {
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
	if err := a.FlushPendingSave(); err != nil {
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
