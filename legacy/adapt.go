package legacy

import (
	"context"
	"fmt"
	"github.com/iqhive/iqkvs"
	"math"
	"sync"
	"time"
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

		return a.store.Delete(a.ctx(), key)
	}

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

		o.Unbounded = true
	}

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

// Backend names which of the incumbent's three implementations is underneath
// an imported store.
//
// It exists because a descriptor has to answer questions the interface cannot:
// whether reads may be stale, whether data outlives the process, whether the
// store discards entries on its own. The three incumbent backends answer those
// differently, and [GenericKVStore] is the same nine methods whichever one it
// is, so the only way to publish the truth is for the caller to say which they
// have. A caller that does not say gets the weakest answer that is true of all
// three, which is what an honest descriptor says when it does not know.
type Backend uint8

// The incumbent's backends.
const (
	// BackendUnknown is the default: no claim beyond what is true of all three.
	BackendUnknown Backend = iota
	// BackendMemory is KVSMemory, over patrickmn/go-cache in this process.
	BackendMemory
	// BackendRedis is KVSRedis, over redigo with a hand-written pool.
	BackendRedis

	BackendBigtable
)

// String returns the backend's name, which is also the implementation name the
// descriptor reports.
func (b Backend) String() string {
	switch b {
	case BackendMemory:
		return "kvsmemory"
	case BackendRedis:
		return "kvsredis"
	case BackendBigtable:
		return "kvsbigtable"
	case BackendUnknown:
		return "incumbent"
	default:
		return "incumbent"
	}
}

// guarantees returns the descriptor fields that depend on which backend is
// underneath.
//
// Each line is a fact about that backend and not a preference. The unknown case
// is the weakest of the three in every field, because a descriptor that claimed
// more than the store underneath could deliver would be worse than one that
// claimed nothing.
func (b Backend) guarantees() (p iqkvs.Profile, r iqkvs.Retention, d iqkvs.Durability, c iqkvs.Consistency, e iqkvs.ExpirationModel) {
	switch b {
	case BackendMemory:
		// go-cache holds everything in this process, discards nothing except
		// by expiry or by request, and filters expired entries on read while a
		// janitor reclaims them later.
		return iqkvs.ProfileVolatileKV, iqkvs.NoEviction, iqkvs.ProcessLocal,
			iqkvs.ProcessLinearizable, iqkvs.LogicallyEnforced

	case BackendRedis:
		// A Redis server may evict under maxmemory, which is a server setting
		// this adapter does not read, and expires keys itself.
		return iqkvs.ProfileCache, iqkvs.RetentionBackendConfigured, iqkvs.OSBuffered,
			iqkvs.Linearizable, iqkvs.NativeExact

	case BackendBigtable:

		return iqkvs.ProfileDurableKV, iqkvs.NoEviction, iqkvs.Replicated,
			iqkvs.Eventual, iqkvs.ExpirationUnsupported

	default:
		// True of all three: a cache may evict, nothing survives the process,
		// a read may be stale, and an expiry happens near the time asked for.
		return iqkvs.ProfileCache, iqkvs.MayEvict, iqkvs.Volatile,
			iqkvs.Eventual, iqkvs.ApproximateExpiration
	}
}

// capabilities returns what an imported store of this backend can do.
func (b Backend) capabilities() iqkvs.Capability {
	base := iqkvs.CapExists | iqkvs.CapCounter
	if b == BackendBigtable {
		return base
	}
	return base | iqkvs.CapTTL
}

// ttl returns the expiries an imported store of this backend accepts.
func (b Backend) ttl() iqkvs.TTLDescriptor {
	if b == BackendBigtable {
		return iqkvs.TTLDescriptor{}
	}
	// StorageExpire takes a whole number of seconds and nothing finer can be
	// asked for, so an expiry is rounded up to the next second.
	return iqkvs.TTLDescriptor{Min: time.Second, Resolution: time.Second}
}

// DefaultScanLimit is how many keys StoragePrefixScan returns before it
// refuses.
//
// The incumbent had no limit: memory copied the whole key space and filtered
// it, and Redis ran KEYS, which blocks the server for the duration. A limit is
// the one place this adapter declines to preserve behaviour without an
// equivalent, because the behaviour it would preserve is an outage. Above the
// limit the scan returns [iqkvs.ErrBatchTooLarge] rather than logging a
// warning and continuing, because a warning is a thing nobody reads and a
// truncated key list is a wrong answer that looks like a right one.
const DefaultScanLimit = 10000

// DefaultReadyTTL is how long [Adapt] trusts a successful ping before it makes
// another one.
const DefaultReadyTTL = 5 * time.Second

// DefaultReadyTimeout bounds the ping Ready makes. The incumbent's Ready read
// a boolean and could not block; this one can reach the network, so it is
// given a deadline rather than the caller's patience.
const DefaultReadyTimeout = time.Second

// Option configures [Adapt].
type Option func(*config)

type config struct {
	miss           func() error
	redisMiss      bool
	atomicExpire   bool
	nativeCounters bool
	scanLimit      int
	readyTTL       time.Duration
	readyTimeout   time.Duration
	now            func() time.Time
}

func defaults() config {
	return config{
		miss:         func() error { return ErrNotFound },
		scanLimit:    DefaultScanLimit,
		readyTTL:     DefaultReadyTTL,
		readyTimeout: DefaultReadyTimeout,
		now:          time.Now,
	}
}

// WithMissError sets what StorageLoad returns for a key that is not there.
//
// This is the option the migration turns on, because it is the one thing an
// adapter cannot get right by itself. The incumbent's callers test a miss with
// apierror.Is404Error, and no error constructed outside apierror satisfies it,
// so an application that already imports apierror passes its own here:
//
//	legacy.WithMissError(func() error {
//	        return apierror.NewAPIDebug(nil, 404, "KVSMemory", "not found")
//	})
//
// and every call site it is migrating keeps the miss test it has.
//
// The function takes no arguments on purpose. The incumbent's own miss errors
// carry no key — every one of them is a fixed subsystem string and the words
// "not found" — and a callback handed the key is a key handed to whatever the
// application does with the error, which is usually to log it. Keys never
// appear in anything this repository emits, and an option that made it easy to
// break that would be this repository's fault rather than the caller's.
func WithMissError(f func() error) Option {
	return func(c *config) {
		if f != nil {
			c.miss = f
			c.redisMiss = false
		}
	}
}

// WithRedisMissSemantics makes an absent key behave the way KVSRedis behaved
// rather than the way KVSMemory and KVSBigTable behaved.
//
// It changes more than StorageLoad, because the backends differed in more than
// one place: with this set, StorageExpire on an absent key returns nil the way
// Redis's EXPIRE did, and StorageExpire with a non-positive number of seconds
// deletes the key the way Redis's EXPIRE did, rather than making it permanent
// the way go-cache did. One option selects one incumbent backend, because a
// mixture of two is a fourth behaviour nobody ever ran.
func WithRedisMissSemantics() Option {
	return func(c *config) {
		c.redisMiss = true
		c.miss = func() error { return nil }
	}
}

// WithAtomicExpire closes the window between a save and the expiry that
// follows it, by deferring the save until the adapter knows whether an expiry
// is coming.
//
// The incumbent had no way to write a value and its expiry in one operation,
// so every caller that wanted one wrote StorageSave followed by
// StorageExpire, and a crash or a reader between them saw a permanent key.
// This repository's [iqkvs.TTLWriter] does both in one call, and this option
// uses it: StorageSave records the write instead of performing it, and a
// StorageExpire for the same key immediately afterwards becomes one SetTTL.
//
// It is off by default because it changes when a write happens and when its
// error is reported. With it on, StorageSave returns nil without having
// written, and the error from that write is returned by whichever call flushes
// it: the next call on the adapter, of any kind. A save that is never followed
// by another call is never written. If a caller needs the flush without making
// another call, the value [Adapt] returns satisfies
//
//	interface{ FlushPendingSave() error }
//
// which performs it. Nothing in the incumbent behaved this way, so nothing
// should turn this on without reading the register row for it.
func WithAtomicExpire() Option {
	return func(c *config) { c.atomicExpire = true }
}

// WithNativeCounters lets StorageIncr and StorageDecr through over a store
// whose counters are native, the way KVSBigTable's were.
func WithNativeCounters() Option {
	return func(c *config) { c.nativeCounters = true }
}

// WithScanLimit sets how many keys StoragePrefixScan returns before it refuses
// with [iqkvs.ErrBatchTooLarge]. Zero restores the incumbent's behaviour, which
// was to return however many there were.
func WithScanLimit(n int) Option {
	return func(c *config) {
		if n >= 0 {
			c.scanLimit = n
		}
	}
}

// WithReadyTTL sets how long a successful ping is trusted. Zero means every
// call to Ready pings.
//
// The incumbent's Ready returned a boolean fixed at construction, so a backend
// that went away stayed ready for ever. This one pings, at most once per TTL,
// and a store with no [iqkvs.Pinger] reports ready always, which is the
// incumbent's behaviour and is the honest answer for an in-process store.
func WithReadyTTL(d time.Duration) Option {
	return func(c *config) {
		if d >= 0 {
			c.readyTTL = d
		}
	}
}

// WithReadyTimeout bounds the ping Ready makes. Zero means no deadline, which
// is what a caller wants only when the store is in this process.
func WithReadyTimeout(d time.Duration) Option {
	return func(c *config) {
		if d >= 0 {
			c.readyTimeout = d
		}
	}
}

// ImportOption configures [Import].
type ImportOption func(*importConfig)

type importConfig struct {
	isMiss  func(error) bool
	backend Backend
	name    string
}

func importDefaults() importConfig {
	return importConfig{
		isMiss:  IsIncumbentMiss,
		backend: BackendUnknown,
		name:    BackendUnknown.String(),
	}
}

// WithMissTest sets how [Import] tells an incumbent miss from an incumbent
// failure.
//
// It has to be settable because the incumbent answered the question three
// ways, and it has a usable default because two of the three can be recognised
// without importing anything: see [IsIncumbentMiss].
func WithMissTest(f func(error) bool) ImportOption {
	return func(c *importConfig) {
		if f != nil {
			c.isMiss = f
		}
	}
}

// WithIncumbentBackend says which of the incumbent's three implementations is
// underneath, so that the descriptor can answer the questions the interface
// cannot: whether reads may be stale, whether data outlives the process,
// whether entries are discarded, and whether an expiry works at all. See
// [Backend].
//
// It is not a hint. Naming KVSBigTable removes [iqkvs.CapTTL] from the
// descriptor, because that backend's StorageExpire fails for every key, and a
// caller that needs expiries is then refused by [iqkvs.Require] at startup
// rather than at the write.
func WithIncumbentBackend(b Backend) ImportOption {
	return func(c *importConfig) {
		c.backend = b
		c.name = b.String()
	}
}

// WithIncumbentName overrides the name the imported store's descriptor reports
// as its implementation, so that two stores of the same backend can be told
// apart in a log line or on a dashboard. It is never a location and never a
// credential.
func WithIncumbentName(name string) ImportOption {
	return func(c *importConfig) {
		if name != "" {
			c.name = name
		}
	}
}
