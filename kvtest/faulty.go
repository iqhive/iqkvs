package kvtest

import (
	"context"
	"io"
	"maps"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/iqhive/iqkvs"
)

// FaultConfig describes the failures to inject.
//
// Code that talks to a network store spends most of its life on the happy path
// and all of its incidents off it. This makes the unhappy paths reachable in an
// ordinary test, deterministically, without a proxy or a container.
type FaultConfig struct {
	// Seed makes the injected failures reproducible. A failure that cannot be
	// reproduced cannot be debugged.
	Seed uint64

	// ErrorRate is the probability of failure per operation, from 0 to 1. It
	// may be set per operation; the zero value means never.
	ErrorRate map[iqkvs.Operation]float64

	// DefaultErrorRate applies to operations not named in ErrorRate.
	DefaultErrorRate float64

	// Error is the failure to inject. Nil means an unavailable-backend error.
	Error error

	// AmbiguousWriteRate is the probability that a write succeeds and then
	// reports an ambiguous failure, from 0 to 1.
	//
	// This is the case worth testing above all others, and the one almost no
	// test suite covers: the write happened, the caller does not know, and
	// retrying would apply it twice.
	AmbiguousWriteRate float64

	// Latency is added to every operation, so that timeout handling can be
	// exercised.
	Latency time.Duration

	// LatencyJitter is added to Latency, uniformly at random.
	LatencyJitter time.Duration

	// SlowClose delays Close, so that shutdown ordering bugs become visible.
	SlowClose time.Duration

	// Classify decides the classification attached to an injected failure,
	// and is called with the operation and with whether the write had already
	// been applied when the failure was decided.
	//
	// The wrapper's own answer covers the two failures it invents, an
	// unreachable backend and an ambiguous write, and a table of fault shapes
	// needs more than two: a refused credential and an exhausted connection
	// pool are neither, and a caller that treated them as an unreachable
	// backend would retry what cannot recover. A nil hook keeps the wrapper's
	// own answer, which is what every existing caller gets. The hook must
	// return a non-nil error, because returning nil would turn an injected
	// failure into a silent success.
	Classify func(op iqkvs.Operation, ambiguous bool) error
}

// Faulty wraps a store and injects failures into it.
//
// It forwards the descriptor of the store beneath: a store that fails
// intermittently still has the same capabilities and semantics, and pretending
// otherwise would mean testing against a store that does not exist.
type Faulty struct {
	inner iqkvs.Store
	cfg   FaultConfig

	mu        sync.Mutex
	rng       *rand.Rand
	partition bool

	calls  map[iqkvs.Operation]int
	failed map[iqkvs.Operation]int
}

// NewFaulty wraps a store with fault injection.
func NewFaulty(inner iqkvs.Store, cfg FaultConfig) *Faulty {
	return &Faulty{
		inner:  inner,
		cfg:    cfg,
		rng:    rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0x9e3779b97f4a7c15)),
		calls:  map[iqkvs.Operation]int{},
		failed: map[iqkvs.Operation]int{},
	}
}

// Descriptor returns the wrapped store's description.
func (f *Faulty) Descriptor() iqkvs.Descriptor { return iqkvs.Inspect(f.inner) }

// Features returns this wrapper's optional interfaces, reduced to what the
// wrapped store can actually do.
//
// This wrapper's own implementations, not the inner store's: returning the
// inner store's would hand callers interfaces that skip the fault injection, so
// a test obtaining a Scanner from the feature set would quietly exercise a
// store with no faults in it at all.
func (f *Faulty) Features() iqkvs.FeatureSet {
	// Within as well, because one capability covers several interfaces and
	// this wrapper forwards each one to one: over a store that has only part
	// of a group, the set would otherwise offer a method whose every call
	// refuses.
	return iqkvs.FeatureSetOf(f).Without(^iqkvs.Inspect(f.inner).Capabilities).
		Within(iqkvs.FeaturesOf(f.inner), 0)
}

// Unwrap returns the wrapped store.
func (f *Faulty) Unwrap() iqkvs.Store { return f.inner }

// Partition makes every operation fail as if the backend were unreachable,
// until Heal is called.
func (f *Faulty) Partition() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.partition = true
}

// Heal ends a partition.
func (f *Faulty) Heal() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.partition = false
}

// Counts returns how many times each operation was called and how many times it
// was failed, so that a test can assert it actually exercised the paths it
// meant to.
func (f *Faulty) Counts() (calls, failed map[iqkvs.Operation]int) {
	f.mu.Lock()
	defer f.mu.Unlock()

	return maps.Clone(f.calls), maps.Clone(f.failed)
}

// enter decides whether an operation fails, and waits out any configured
// latency. It returns the error to report, or nil to proceed.
func (f *Faulty) enter(ctx context.Context, op iqkvs.Operation) error {
	f.mu.Lock()
	f.calls[op]++
	partitioned := f.partition
	rate, ok := f.cfg.ErrorRate[op]
	if !ok {
		rate = f.cfg.DefaultErrorRate
	}
	fail := partitioned || (rate > 0 && f.rng.Float64() < rate)
	latency := f.cfg.Latency
	if f.cfg.LatencyJitter > 0 {
		latency += time.Duration(f.rng.Int64N(int64(f.cfg.LatencyJitter)))
	}
	if fail {
		f.failed[op]++
	}
	f.mu.Unlock()

	if latency > 0 {
		timer := time.NewTimer(latency)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	if !fail {
		return nil
	}
	return f.injected(op, false)
}

// ambiguous decides whether a write that succeeded should nevertheless report
// failure, leaving the caller unable to tell whether it happened.
func (f *Faulty) ambiguous(op iqkvs.Operation) error {
	if f.cfg.AmbiguousWriteRate <= 0 {
		return nil
	}
	f.mu.Lock()
	hit := f.rng.Float64() < f.cfg.AmbiguousWriteRate
	if hit {
		f.failed[op]++
	}
	f.mu.Unlock()

	if !hit {
		return nil
	}
	return f.injected(op, true)
}

// appliedErr reports a write that took effect, together with the ambiguity the
// configuration may inject for it.
//
// Every write goes through one of these three. The rate is documented as the
// probability that a write succeeds and then reports failure, and for a long
// time only Set, SetTTL and Delete consulted it, so a caller asking for
// ambiguity got it on three paths out of twenty and nothing said so.
func (f *Faulty) appliedErr(op iqkvs.Operation, err error) error {
	if err != nil {
		return err
	}
	return f.ambiguous(op)
}

// applied1 is [Faulty.appliedErr] for a write that also reports a result.
//
// The result is zeroed when the ambiguity is injected, because a caller whose
// response never arrived did not learn the result either: a Create reporting
// both an error and created would be describing a reply that did not come back.
func applied1[T any](f *Faulty, op iqkvs.Operation, value T, err error) (T, error) {
	if err != nil {
		return value, err
	}
	if aerr := f.ambiguous(op); aerr != nil {
		var zero T
		return zero, aerr
	}
	return value, nil
}

// applied2 is [applied1] for a write that reports two results.
func applied2[A, B any](f *Faulty, op iqkvs.Operation, a A, b B, err error) (A, B, error) {
	if err != nil {
		return a, b, err
	}
	if aerr := f.ambiguous(op); aerr != nil {
		var zeroA A
		var zeroB B
		return zeroA, zeroB, aerr
	}
	return a, b, nil
}

func (f *Faulty) injected(op iqkvs.Operation, ambiguous bool) error {
	if f.cfg.Classify != nil {
		return f.cfg.Classify(op, ambiguous)
	}
	err := f.cfg.Error
	kind := iqkvs.KindNotAvailable
	retry := iqkvs.RetryBackoff
	if err == nil {
		err = iqkvs.ErrUnavailable
	}
	if ambiguous {
		// A write that may have been applied is never automatically retried,
		// whatever its kind suggests.
		kind = iqkvs.KindTimeout
		retry = iqkvs.RetryUnsafe
		err = iqkvs.ErrTimeout
	}
	return &iqkvs.OpError{
		Operation: op, Driver: "kvtest/faulty", Kind: kind,
		Retry: retry, Ambiguous: ambiguous, Err: err,
	}
}

// Get returns the value stored under key.
func (f *Faulty) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := f.enter(ctx, iqkvs.OpGet); err != nil {
		return nil, false, err
	}
	return f.inner.Get(ctx, key)
}

// Set stores value under key.
func (f *Faulty) Set(ctx context.Context, key string, value []byte) error {
	if err := f.enter(ctx, iqkvs.OpSet); err != nil {
		return err
	}
	if err := f.inner.Set(ctx, key, value); err != nil {
		return err
	}
	// Applied, then reported as failed: the caller cannot tell.
	return f.ambiguous(iqkvs.OpSet)
}

// Delete removes key.
func (f *Faulty) Delete(ctx context.Context, key string) error {
	if err := f.enter(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	if err := f.inner.Delete(ctx, key); err != nil {
		return err
	}
	return f.ambiguous(iqkvs.OpDelete)
}

// Close closes the wrapped store, after any configured delay.
func (f *Faulty) Close() error {
	if f.cfg.SlowClose > 0 {
		time.Sleep(f.cfg.SlowClose)
	}
	return iqkvs.Close(f.inner)
}

// SetTTL stores value under key with an expiry.
func (f *Faulty) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	w, ok := iqkvs.FeaturesOf(f.inner).TTLWriter()
	if !ok {
		return unsupportedBy(iqkvs.OpSet)
	}
	if err := f.enter(ctx, iqkvs.OpSet); err != nil {
		return err
	}
	if err := w.SetTTL(ctx, key, value, ttl); err != nil {
		return err
	}
	return f.ambiguous(iqkvs.OpSet)
}

// Touch sets a new expiry on an existing key.
func (f *Faulty) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	t, ok := iqkvs.FeaturesOf(f.inner).Toucher()
	if !ok {
		return false, unsupportedBy(iqkvs.OpTouch)
	}
	if err := f.enter(ctx, iqkvs.OpTouch); err != nil {
		return false, err
	}
	found, err := t.Touch(ctx, key, ttl)
	return applied1(f, iqkvs.OpTouch, found, err)
}

// Persist removes a key's expiry.
func (f *Faulty) Persist(ctx context.Context, key string) (bool, error) {
	p, ok := iqkvs.FeaturesOf(f.inner).Persister()
	if !ok {
		return false, unsupportedBy(iqkvs.OpPersist)
	}
	if err := f.enter(ctx, iqkvs.OpPersist); err != nil {
		return false, err
	}
	found, err := p.Persist(ctx, key)
	return applied1(f, iqkvs.OpPersist, found, err)
}

// GetAndTouch reads a value and sets a new expiry.
func (f *Faulty) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	g, ok := iqkvs.FeaturesOf(f.inner).GetToucher()
	if !ok {
		return nil, false, unsupportedBy(iqkvs.OpGetAndTouch)
	}
	if err := f.enter(ctx, iqkvs.OpGetAndTouch); err != nil {
		return nil, false, err
	}
	value, found, err := g.GetAndTouch(ctx, key, ttl)
	return applied2(f, iqkvs.OpGetAndTouch, value, found, err)
}

// Expiration returns the key's expiry state.
func (f *Faulty) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	r, ok := iqkvs.FeaturesOf(f.inner).ExpirationReader()
	if !ok {
		return iqkvs.ExpirationInfo{}, unsupportedBy(iqkvs.OpExpiration)
	}
	if err := f.enter(ctx, iqkvs.OpExpiration); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	return r.Expiration(ctx, key)
}

// Exists reports whether key is present.
func (f *Faulty) Exists(ctx context.Context, key string) (bool, error) {
	e, ok := iqkvs.FeaturesOf(f.inner).Exister()
	if !ok {
		return false, unsupportedBy(iqkvs.OpExists)
	}
	if err := f.enter(ctx, iqkvs.OpExists); err != nil {
		return false, err
	}
	return e.Exists(ctx, key)
}

// Create stores value only if the key does not exist.
func (f *Faulty) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	c, ok := iqkvs.FeaturesOf(f.inner).ConditionalWriter()
	if !ok {
		return false, unsupportedBy(iqkvs.OpCreate)
	}
	if err := f.enter(ctx, iqkvs.OpCreate); err != nil {
		return false, err
	}
	created, err := c.Create(ctx, key, value, o)
	return applied1(f, iqkvs.OpCreate, created, err)
}

// Replace stores value only if the key already exists.
func (f *Faulty) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	c, ok := iqkvs.FeaturesOf(f.inner).ConditionalWriter()
	if !ok {
		return false, unsupportedBy(iqkvs.OpReplace)
	}
	if err := f.enter(ctx, iqkvs.OpReplace); err != nil {
		return false, err
	}
	replaced, err := c.Replace(ctx, key, value, o)
	return applied1(f, iqkvs.OpReplace, replaced, err)
}

// GetVersioned returns the value with its version.
func (f *Faulty) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	r, ok := iqkvs.FeaturesOf(f.inner).VersionedReader()
	if !ok {
		return iqkvs.VersionedValue{}, false, unsupportedBy(iqkvs.OpGet)
	}
	if err := f.enter(ctx, iqkvs.OpGet); err != nil {
		return iqkvs.VersionedValue{}, false, err
	}
	return r.GetVersioned(ctx, key)
}

// CompareAndSwap replaces the value if the version matches.
func (f *Faulty) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version, replacement []byte, o iqkvs.WriteOptions) (bool, iqkvs.Version, error) {
	c, ok := iqkvs.FeaturesOf(f.inner).CompareAndSwapper()
	if !ok {
		return false, iqkvs.Version{}, unsupportedBy(iqkvs.OpCompareAndSwap)
	}
	if err := f.enter(ctx, iqkvs.OpCompareAndSwap); err != nil {
		return false, iqkvs.Version{}, err
	}
	swapped, version, err := c.CompareAndSwap(ctx, key, expected, replacement, o)
	return applied2(f, iqkvs.OpCompareAndSwap, swapped, version, err)
}

// CompareAndDelete removes the key if the version matches.
func (f *Faulty) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	c, ok := iqkvs.FeaturesOf(f.inner).CompareAndSwapper()
	if !ok {
		return false, unsupportedBy(iqkvs.OpCompareAndDelete)
	}
	if err := f.enter(ctx, iqkvs.OpCompareAndDelete); err != nil {
		return false, err
	}
	deleted, err := c.CompareAndDelete(ctx, key, expected)
	return applied1(f, iqkvs.OpCompareAndDelete, deleted, err)
}

// Increment adds delta to the value under key.
func (f *Faulty) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	c, ok := iqkvs.FeaturesOf(f.inner).Counter()
	if !ok {
		return 0, unsupportedBy(iqkvs.OpIncrement)
	}
	if err := f.enter(ctx, iqkvs.OpIncrement); err != nil {
		return 0, err
	}
	value, err := c.Increment(ctx, key, delta, ttl)
	return applied1(f, iqkvs.OpIncrement, value, err)
}

// Swap stores value and returns the previous one.
func (f *Faulty) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	sw, ok := iqkvs.FeaturesOf(f.inner).Swapper()
	if !ok {
		return nil, false, unsupportedBy(iqkvs.OpSwap)
	}
	if err := f.enter(ctx, iqkvs.OpSwap); err != nil {
		return nil, false, err
	}
	previous, found, err := sw.Swap(ctx, key, value, o)
	return applied2(f, iqkvs.OpSwap, previous, found, err)
}

// GetMany reads several keys.
func (f *Faulty) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	br, ok := iqkvs.FeaturesOf(f.inner).BatchReader()
	if !ok {
		return dst, unsupportedBy(iqkvs.OpGetMany)
	}
	if err := f.enter(ctx, iqkvs.OpGetMany); err != nil {
		return dst, err
	}
	return br.GetMany(ctx, keys, dst)
}

// SetMany stores several items.
func (f *Faulty) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	bw, ok := iqkvs.FeaturesOf(f.inner).BatchWriter()
	if !ok {
		return unsupportedBy(iqkvs.OpSetMany)
	}
	if err := f.enter(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}
	return f.appliedErr(iqkvs.OpSetMany, bw.SetMany(ctx, items))
}

// DeleteMany removes several keys.
func (f *Faulty) DeleteMany(ctx context.Context, keys []string) error {
	bw, ok := iqkvs.FeaturesOf(f.inner).BatchWriter()
	if !ok {
		return unsupportedBy(iqkvs.OpDeleteMany)
	}
	if err := f.enter(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}
	return f.appliedErr(iqkvs.OpDeleteMany, bw.DeleteMany(ctx, keys))
}

// Scan yields entries matching o.
func (f *Faulty) Scan(ctx context.Context, o iqkvs.ScanOptions) iqkvs.PairVisitor[iqkvs.ScanEntry, error] {
	sc, ok := iqkvs.ScannerOf(iqkvs.FeaturesOf(f.inner))
	if !ok {
		return iqkvs.ScanError(unsupportedBy(iqkvs.OpScan))
	}
	if err := f.enter(ctx, iqkvs.OpScan); err != nil {
		return iqkvs.ScanError(err)
	}
	return sc.Scan(ctx, o)
}

// Keys yields the keys matching o.
func (f *Faulty) Keys(ctx context.Context, o iqkvs.ScanOptions) iqkvs.PairVisitor[string, error] {
	sc, ok := iqkvs.ScannerOf(iqkvs.FeaturesOf(f.inner))
	if !ok {
		return iqkvs.KeyScanError(unsupportedBy(iqkvs.OpScan))
	}
	if err := f.enter(ctx, iqkvs.OpScan); err != nil {
		return iqkvs.KeyScanError(err)
	}
	return sc.Keys(ctx, o)
}

// Watch yields events matching o.
func (f *Faulty) Watch(ctx context.Context, o iqkvs.WatchOptions) iqkvs.PairVisitor[iqkvs.Event, error] {
	w, ok := iqkvs.FeaturesOf(f.inner).Watcher()
	if !ok {
		err := unsupportedBy(iqkvs.OpWatch)
		return func(yield func(iqkvs.Event, error) bool) { yield(iqkvs.Event{}, err) }
	}
	return w.Watch(ctx, o)
}

// Len returns the number of entries.
func (f *Faulty) Len(ctx context.Context) (int64, error) {
	sz, ok := iqkvs.FeaturesOf(f.inner).Sizer()
	if !ok {
		return -1, unsupportedBy(iqkvs.OpLen)
	}
	if err := f.enter(ctx, iqkvs.OpLen); err != nil {
		return -1, err
	}
	return sz.Len(ctx)
}

// Bytes returns the size in bytes.
func (f *Faulty) Bytes(ctx context.Context) (int64, error) {
	sz, ok := iqkvs.FeaturesOf(f.inner).Sizer()
	if !ok {
		return -1, unsupportedBy(iqkvs.OpBytes)
	}
	if err := f.enter(ctx, iqkvs.OpBytes); err != nil {
		return -1, err
	}
	return sz.Bytes(ctx)
}

// Clear removes everything.
func (f *Faulty) Clear(ctx context.Context) error {
	c, ok := iqkvs.FeaturesOf(f.inner).Clearer()
	if !ok {
		return unsupportedBy(iqkvs.OpClear)
	}
	if err := f.enter(ctx, iqkvs.OpClear); err != nil {
		return err
	}
	return f.appliedErr(iqkvs.OpClear, c.Clear(ctx))
}

// Flush forces buffered writes to their declared durability.
func (f *Faulty) Flush(ctx context.Context) error {
	fl, ok := iqkvs.FeaturesOf(f.inner).Flusher()
	if !ok {
		return unsupportedBy(iqkvs.OpFlush)
	}
	if err := f.enter(ctx, iqkvs.OpFlush); err != nil {
		return err
	}
	return f.appliedErr(iqkvs.OpFlush, fl.Flush(ctx))
}

// View calls fn with the value, borrowed for the duration of the call.
func (f *Faulty) View(ctx context.Context, key string, fn func([]byte) error) (bool, error) {
	v, ok := iqkvs.FeaturesOf(f.inner).Viewer()
	if !ok {
		return false, unsupportedBy(iqkvs.OpGet)
	}
	if err := f.enter(ctx, iqkvs.OpGet); err != nil {
		return false, err
	}
	return v.View(ctx, key, fn)
}

// Ping reports whether the backend responds.
func (f *Faulty) Ping(ctx context.Context) error {
	if err := f.enter(ctx, iqkvs.OpPing); err != nil {
		return err
	}
	p, ok := iqkvs.FeaturesOf(f.inner).Pinger()
	if !ok {
		return nil
	}
	return p.Ping(ctx)
}

// Txn runs fn within a transaction.
func (f *Faulty) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error {
	tr, ok := iqkvs.FeaturesOf(f.inner).Transactor()
	if !ok {
		return unsupportedBy(iqkvs.OpTxn)
	}
	if err := f.enter(ctx, iqkvs.OpTxn); err != nil {
		return err
	}
	return f.appliedErr(iqkvs.OpTxn, tr.Txn(ctx, fn))
}

// SaveImage writes the store's contents.
func (f *Faulty) SaveImage(ctx context.Context, w io.Writer) error {
	im, ok := iqkvs.FeaturesOf(f.inner).Imager()
	if !ok {
		return unsupportedBy(iqkvs.OpSaveImage)
	}
	if err := f.enter(ctx, iqkvs.OpSaveImage); err != nil {
		return err
	}
	return im.SaveImage(ctx, w)
}

// LoadImage replaces the store's contents.
func (f *Faulty) LoadImage(ctx context.Context, r io.Reader) error {
	im, ok := iqkvs.FeaturesOf(f.inner).Imager()
	if !ok {
		return unsupportedBy(iqkvs.OpLoadImage)
	}
	if err := f.enter(ctx, iqkvs.OpLoadImage); err != nil {
		return err
	}
	return f.appliedErr(iqkvs.OpLoadImage, im.LoadImage(ctx, r))
}

func unsupportedBy(op iqkvs.Operation) error {
	return &iqkvs.OpError{
		Operation: op, Driver: "kvtest/faulty", Kind: iqkvs.KindUnsupported,
		Retry: iqkvs.RetryNever, Err: iqkvs.ErrUnsupported,
	}
}

// The methods below forward without injecting faults. They exist because a
// wrapper that advertises a capability and does not implement it makes its own
// descriptor a lie, and because a test stack built on this one would lose the
// capability silently.

// Revision returns the key's revision.
func (f *Faulty) Revision(ctx context.Context, key string) (uint64, bool, error) {
	n, ok := iqkvs.FeaturesOf(f.inner).NumericVersion()
	if !ok {
		return 0, false, unsupportedBy(iqkvs.OpGet)
	}
	if err := f.enter(ctx, iqkvs.OpGet); err != nil {
		return 0, false, err
	}
	return n.Revision(ctx, key)
}

// CompareAndSwapValue replaces the value if the current value matches.
func (f *Faulty) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte, o iqkvs.WriteOptions) (bool, error) {
	c, ok := iqkvs.FeaturesOf(f.inner).ValueCompareAndSwapper()
	if !ok {
		return false, unsupportedBy(iqkvs.OpCompareAndSwap)
	}
	if err := f.enter(ctx, iqkvs.OpCompareAndSwap); err != nil {
		return false, err
	}
	swapped, err := c.CompareAndSwapValue(ctx, key, old, replacement, o)
	return applied1(f, iqkvs.OpCompareAndSwap, swapped, err)
}

// AtomicSetMany stores every item or none.
func (f *Faulty) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	ab, ok := iqkvs.FeaturesOf(f.inner).AtomicBatcher()
	if !ok {
		return unsupportedBy(iqkvs.OpSetMany)
	}
	if err := f.enter(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}
	return f.appliedErr(iqkvs.OpSetMany, ab.AtomicSetMany(ctx, items))
}

// AtomicDeleteMany removes every key or none.
func (f *Faulty) AtomicDeleteMany(ctx context.Context, keys []string) error {
	ab, ok := iqkvs.FeaturesOf(f.inner).AtomicBatcher()
	if !ok {
		return unsupportedBy(iqkvs.OpDeleteMany)
	}
	if err := f.enter(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}
	return f.appliedErr(iqkvs.OpDeleteMany, ab.AtomicDeleteMany(ctx, keys))
}

// DeletePrefix removes every key beginning with prefix.
func (f *Faulty) DeletePrefix(ctx context.Context, prefix string) error {
	pd, ok := iqkvs.FeaturesOf(f.inner).PrefixDeleter()
	if !ok {
		return unsupportedBy(iqkvs.OpDelete)
	}
	if err := f.enter(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	return f.appliedErr(iqkvs.OpDelete, pd.DeletePrefix(ctx, prefix))
}

// LenPrefix counts the keys beginning with prefix.
func (f *Faulty) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	pc, ok := iqkvs.FeaturesOf(f.inner).PrefixCounter()
	if !ok {
		return -1, unsupportedBy(iqkvs.OpLen)
	}
	if err := f.enter(ctx, iqkvs.OpLen); err != nil {
		return -1, err
	}
	return pc.LenPrefix(ctx, prefix)
}

// NewIterator returns an iterator over entries matching o.
func (f *Faulty) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	is, ok := iqkvs.FeaturesOf(f.inner).IteratorScanner()
	if !ok {
		return nil, unsupportedBy(iqkvs.OpScan)
	}
	if err := f.enter(ctx, iqkvs.OpScan); err != nil {
		return nil, err
	}
	return is.NewIterator(ctx, o)
}

// Stats returns the wrapped store's counters.
func (f *Faulty) Stats() iqkvs.Stats {
	st, ok := iqkvs.FeaturesOf(f.inner).Statser()
	if !ok {
		return iqkvs.Stats{}
	}
	return st.Stats()
}
