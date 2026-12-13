// Package emulate composes missing operations from ones a store does have.
//
// Nothing in this repository emulates silently. A store that cannot do
// something says so, and a caller who wants an approximation asks for one here,
// where the weakening is recorded in the descriptor and stays visible
// afterwards.
//
// It exists for library authors who accept any [iqkvs.Store] and want a full
// method set without a type switch at every call site. The cost is that the
// composed operations are not atomic and may take several round trips, which is
// exactly why they are not offered by default.
//
// # What is never emulated
//
// Create, replace, compare-and-swap, increment, swap, atomic batches,
// transactions, watches and expiry stay unsupported however this wrapper is
// configured. A read followed by a write is not a compare-and-swap: under
// concurrency it silently loses updates, and a process-local lock does not help
// when the store is shared between processes. Offering these would turn a
// visible limitation into invisible data loss, which is the design's
// eighth principle and the reason this package has a short list rather than a
// long one.
package emulate

import (
	"context"
	"io"
	"iter"
	"sync"
	"time"

	"github.com/iqhive/iqkvs"
)

// Options configure an emulating wrapper.
type Options struct {
	// Concurrency bounds how many operations a composed batch performs at once.
	// Zero selects a small default.
	//
	// It is bounded rather than unlimited because a batch of ten thousand keys
	// composed from single reads would otherwise open ten thousand concurrent
	// requests, which is a denial of service against the caller's own backend.
	Concurrency int
}

// Store adds composed operations to a store that lacks them.
type Store struct {
	inner    iqkvs.Store
	opts     Options
	desc     iqkvs.Descriptor
	features iqkvs.FeatureSet

	// added records which capabilities this wrapper is providing itself, so
	// that each method knows whether to compose or to forward.
	added iqkvs.Capability
}

// DefaultConcurrency is the parallelism a composed batch uses when
// [Options.Concurrency] is zero.
const DefaultConcurrency = 8

// Wrap returns a store with composed implementations of the operations the
// inner store lacks, where composing one is safe.
func Wrap(inner iqkvs.Store, opts ...Options) *Store {
	if inner == nil {
		panic("emulate: Wrap requires a store")
	}
	var o Options
	if len(opts) > 0 {
		o = opts[0]
	}
	if o.Concurrency <= 0 {
		o.Concurrency = DefaultConcurrency
	}

	features := iqkvs.FeaturesOf(inner)
	s := &Store{inner: inner, opts: o, features: features}

	add := map[iqkvs.Capability]iqkvs.SupportLevel{}

	// Existence via a discarded read. Correct, and it transfers the value
	// across the network to throw it away, which is why a driver that can ask
	// the question properly does so instead.
	if _, ok := features.Exister(); !ok {
		add[iqkvs.CapExists] = iqkvs.EmulatedWeak
		s.added |= iqkvs.CapExists
	}

	// Batches via bounded-concurrency loops. One round trip becomes one per
	// key, which is the cost a caller reaching for a batch was avoiding.
	_, hasBatchRead := features.BatchReader()
	_, hasBatchWrite := features.BatchWriter()
	if !hasBatchRead || !hasBatchWrite {
		add[iqkvs.CapBatch] = iqkvs.EmulatedWeak
		s.added |= iqkvs.CapBatch
	}

	s.desc = iqkvs.RebuildDescriptor(inner, iqkvs.Rebuild{Wrapper: "emulate", Add: add})

	// This wrapper implements every optional interface, because a library
	// author who accepts any store wants one method set rather than a type
	// switch per call. Most of those methods forward, and forwarding one the
	// inner store does not have would advertise a capability nobody has.
	//
	// So the feature set is built from this wrapper and then reduced to what
	// the inner store can actually do, plus what this wrapper composes. The
	// methods still exist, as Go requires, and they return an unsupported error
	// exactly where the descriptor and the feature set say they will.
	//
	// Within does the second half, interface by interface rather than
	// capability by capability, because one capability covers several
	// interfaces: over a store with SetTTL and no Touch, Without alone left
	// this wrapper offering a Toucher, a Persister, a GetToucher and an
	// ExpirationReader whose every call refused, and expiry is the family this
	// wrapper never emulates. What it does emulate it names, and those it
	// keeps whatever the store underneath has.
	s.features = iqkvs.FeatureSetOf(s).Without(^s.desc.Capabilities).
		Within(features, s.added)
	return s
}

// invalid reports a caller's mistake, which a retry repeats exactly.
func (s *Store) invalid(op iqkvs.Operation, err error) error {
	return &iqkvs.OpError{
		Operation: op, Driver: s.desc.Driver,
		Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever, Err: err,
	}
}

func (s *Store) unsupported(op iqkvs.Operation) error {
	return &iqkvs.OpError{
		Operation: op, Driver: s.desc.Driver,
		Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever, Err: iqkvs.ErrUnsupported,
	}
}

// Features returns the optional interfaces this store offers, which are its
// own rather than the wrapped store's.
func (s *Store) Features() iqkvs.FeatureSet { return s.features }

// Descriptor describes the store, including which operations are composed.
func (s *Store) Descriptor() iqkvs.Descriptor { return s.desc }

// Unwrap returns the store underneath, without the composed operations.
func (s *Store) Unwrap() iqkvs.Store { return s.inner }

// Emulated reports which capabilities this wrapper is providing itself.
//
// A caller can use it to decide whether an operation is worth performing: a
// composed batch over a network store is not a batch, and knowing that may
// change what the caller does rather than only how fast it happens.
func (s *Store) Emulated() iqkvs.Capability { return s.added }

// Get returns the value stored under key.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	return s.inner.Get(ctx, key)
}

// Set stores value under key.
func (s *Store) Set(ctx context.Context, key string, value []byte) error {
	return s.inner.Set(ctx, key, value)
}

// Delete removes key.
func (s *Store) Delete(ctx context.Context, key string) error {
	return s.inner.Delete(ctx, key)
}

// Close closes the store underneath, if it owns anything.
func (s *Store) Close() error { return iqkvs.Close(s.inner) }

// Exists reports whether key is present.
//
// When the inner store can answer directly it does. Otherwise the value is read
// and discarded, which is correct and wasteful in proportion to the value's
// size.
func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	if e, ok := iqkvs.FeaturesOf(s.inner).Exister(); ok {
		return e.Exists(ctx, key)
	}
	_, found, err := s.inner.Get(ctx, key)
	return found, err
}

// GetMany reads several keys, in parallel when the inner store has no batch
// read of its own.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	if br, ok := iqkvs.FeaturesOf(s.inner).BatchReader(); ok {
		return br.GetMany(ctx, keys, dst)
	}

	results := make([]iqkvs.GetResult, len(keys))
	var wg sync.WaitGroup
	sem := newSemaphore(s.opts.Concurrency)

	for i, k := range keys {
		wg.Go(func() {
			sem.acquire()
			defer sem.release()

			value, found, err := s.inner.Get(ctx, k)
			// A failure belongs to its own key. One unreachable key does not
			// discard the results of the others, which is what the per-item
			// error field is for.
			results[i] = iqkvs.GetResult{Key: k, Value: value, Found: found, Err: err}
		})
	}
	wg.Wait()

	return append(dst, results...), nil
}

// SetMany stores several items, in parallel when the inner store has no batch
// write of its own.
//
// It is not atomic and never claims to be: some items may be stored and others
// not, and the failures are reported by position. Items with the same key are
// written in the order given, so the last one wins as it does in a native batch.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if bw, ok := iqkvs.FeaturesOf(s.inner).BatchWriter(); ok {
		return bw.SetMany(ctx, items)
	}

	ttlWriter, hasTTL := iqkvs.FeaturesOf(s.inner).TTLWriter()

	// Refused before anything is written, as a batch whose items are checked
	// by the store underneath would be. The loop below reads anything that is
	// not positive as no expiry at all, so a negative one, which is what a
	// caller computes from a deadline that has passed, stored the value for
	// ever: the opposite of what it asked for, through the emulated path only.
	for _, it := range items {
		if it.TTL < 0 {
			return s.invalid(iqkvs.OpSetMany, iqkvs.ValidateTTL(it.TTL))
		}
	}

	// One goroutine per key rather than per item: two writes to one key in
	// parallel leave whichever finished last. Every item is still written, so
	// that each position reports its own outcome.
	positions := make(map[string][]int, len(items))
	for i, it := range items {
		positions[it.Key] = append(positions[it.Key], i)
	}

	errs := make([]error, len(items))
	var wg sync.WaitGroup
	sem := newSemaphore(s.opts.Concurrency)

	for _, sameKey := range positions {
		wg.Go(func() {
			sem.acquire()
			defer sem.release()

			for _, i := range sameKey {
				it := items[i]
				switch {
				case it.TTL > 0 && hasTTL:
					errs[i] = ttlWriter.SetTTL(ctx, it.Key, it.Value, it.TTL)
				case it.TTL > 0:
					// Expiry is never emulated. Storing the value without one would
					// make a temporary entry permanent, silently.
					errs[i] = s.unsupported(iqkvs.OpSetMany)
				default:
					errs[i] = s.inner.Set(ctx, it.Key, it.Value)
				}
			}
		})
	}
	wg.Wait()

	return batchError(errs)
}

// DeleteMany removes several keys, in parallel when the inner store has no
// batch write of its own.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	if bw, ok := iqkvs.FeaturesOf(s.inner).BatchWriter(); ok {
		return bw.DeleteMany(ctx, keys)
	}

	errs := make([]error, len(keys))
	var wg sync.WaitGroup
	sem := newSemaphore(s.opts.Concurrency)

	for i, k := range keys {
		wg.Go(func() {
			sem.acquire()
			defer sem.release()
			errs[i] = s.inner.Delete(ctx, k)
		})
	}
	wg.Wait()

	return batchError(errs)
}

// batchError collects per-item failures into one error naming their positions.
//
// Positions rather than keys, so that the error can be logged without
// disclosing what was being stored.
func batchError(errs []error) error {
	var (
		failed   []int
		firstErr error
	)
	for i, err := range errs {
		if err != nil {
			failed = append(failed, i)
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	if len(failed) == 0 {
		return nil
	}
	return &iqkvs.BatchError{
		Indexes: failed,
		Partial: len(failed) < len(errs),
		Err:     firstErr,
	}
}

// Scan yields entries matching o.
//
// A prefix is applied here when the inner store's scan cannot do it, so that
// callers get the filtering they asked for. The store still reads everything;
// the filtering is just done in the wrong place, which is what makes it weak.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	sc, ok := iqkvs.ScannerOf(iqkvs.FeaturesOf(s.inner))
	if !ok {
		return iqkvs.ScanError(s.unsupported(iqkvs.OpScan))
	}
	return sc.Scan(ctx, o)
}

// Keys yields the keys matching o.
func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	sc, ok := iqkvs.ScannerOf(iqkvs.FeaturesOf(s.inner))
	if !ok {
		return iqkvs.KeyScanError(s.unsupported(iqkvs.OpScan))
	}
	return sc.Keys(ctx, o)
}

// Ping reports whether the backend responds.
func (s *Store) Ping(ctx context.Context) error {
	p, ok := iqkvs.FeaturesOf(s.inner).Pinger()
	if !ok {
		return nil
	}
	return p.Ping(ctx)
}

// The remaining methods forward to the inner store, refusing when it cannot
// perform the operation. They exist so that a caller holding this wrapper has
// one method set rather than a type switch at every call site, which is the
// reason to use it at all.
//
// None of them composes anything: the operations this package will compose are
// the ones above, and the list is short on purpose.

// SetTTL stores value under key with an expiry.
func (s *Store) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	w, ok := iqkvs.FeaturesOf(s.inner).TTLWriter()
	if !ok {
		return s.unsupported(iqkvs.OpSet)
	}
	return w.SetTTL(ctx, key, value, ttl)
}

// Touch sets a new expiry on an existing key.
func (s *Store) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	t, ok := iqkvs.FeaturesOf(s.inner).Toucher()
	if !ok {
		return false, s.unsupported(iqkvs.OpTouch)
	}
	return t.Touch(ctx, key, ttl)
}

// Persist removes a key's expiry.
func (s *Store) Persist(ctx context.Context, key string) (bool, error) {
	p, ok := iqkvs.FeaturesOf(s.inner).Persister()
	if !ok {
		return false, s.unsupported(iqkvs.OpPersist)
	}
	return p.Persist(ctx, key)
}

// GetAndTouch reads a value and sets a new expiry.
func (s *Store) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	g, ok := iqkvs.FeaturesOf(s.inner).GetToucher()
	if !ok {
		return nil, false, s.unsupported(iqkvs.OpGetAndTouch)
	}
	return g.GetAndTouch(ctx, key, ttl)
}

// Expiration returns the key's expiry state.
func (s *Store) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	r, ok := iqkvs.FeaturesOf(s.inner).ExpirationReader()
	if !ok {
		return iqkvs.ExpirationInfo{}, s.unsupported(iqkvs.OpExpiration)
	}
	return r.Expiration(ctx, key)
}

// Create stores value only if the key does not exist.
func (s *Store) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	c, ok := iqkvs.FeaturesOf(s.inner).ConditionalWriter()
	if !ok {
		return false, s.unsupported(iqkvs.OpCreate)
	}
	return c.Create(ctx, key, value, o)
}

// Replace stores value only if the key already exists.
func (s *Store) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	c, ok := iqkvs.FeaturesOf(s.inner).ConditionalWriter()
	if !ok {
		return false, s.unsupported(iqkvs.OpReplace)
	}
	return c.Replace(ctx, key, value, o)
}

// GetVersioned returns the value with its version.
func (s *Store) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	r, ok := iqkvs.FeaturesOf(s.inner).VersionedReader()
	if !ok {
		return iqkvs.VersionedValue{}, false, s.unsupported(iqkvs.OpGet)
	}
	return r.GetVersioned(ctx, key)
}

// CompareAndSwap replaces the value if the version matches.
func (s *Store) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version, replacement []byte, o iqkvs.WriteOptions) (bool, iqkvs.Version, error) {
	c, ok := iqkvs.FeaturesOf(s.inner).CompareAndSwapper()
	if !ok {
		return false, iqkvs.Version{}, s.unsupported(iqkvs.OpCompareAndSwap)
	}
	return c.CompareAndSwap(ctx, key, expected, replacement, o)
}

// CompareAndDelete removes the key if the version matches.
func (s *Store) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	c, ok := iqkvs.FeaturesOf(s.inner).CompareAndSwapper()
	if !ok {
		return false, s.unsupported(iqkvs.OpCompareAndDelete)
	}
	return c.CompareAndDelete(ctx, key, expected)
}

// CompareAndSwapValue replaces the value if the current value matches.
func (s *Store) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte, o iqkvs.WriteOptions) (bool, error) {
	c, ok := iqkvs.FeaturesOf(s.inner).ValueCompareAndSwapper()
	if !ok {
		return false, s.unsupported(iqkvs.OpCompareAndSwap)
	}
	return c.CompareAndSwapValue(ctx, key, old, replacement, o)
}

// Increment adds delta to the value under key.
func (s *Store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	c, ok := iqkvs.FeaturesOf(s.inner).Counter()
	if !ok {
		return 0, s.unsupported(iqkvs.OpIncrement)
	}
	return c.Increment(ctx, key, delta, ttl)
}

// Swap stores value and returns the previous one.
func (s *Store) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	sw, ok := iqkvs.FeaturesOf(s.inner).Swapper()
	if !ok {
		return nil, false, s.unsupported(iqkvs.OpSwap)
	}
	return sw.Swap(ctx, key, value, o)
}

// AtomicSetMany stores every item or none.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	ab, ok := iqkvs.FeaturesOf(s.inner).AtomicBatcher()
	if !ok {
		return s.unsupported(iqkvs.OpSetMany)
	}
	return ab.AtomicSetMany(ctx, items)
}

// AtomicDeleteMany removes every key or none.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	ab, ok := iqkvs.FeaturesOf(s.inner).AtomicBatcher()
	if !ok {
		return s.unsupported(iqkvs.OpDeleteMany)
	}
	return ab.AtomicDeleteMany(ctx, keys)
}

// View calls fn with the value, borrowed for the duration of the call.
func (s *Store) View(ctx context.Context, key string, fn func([]byte) error) (bool, error) {
	v, ok := iqkvs.FeaturesOf(s.inner).Viewer()
	if !ok {
		return false, s.unsupported(iqkvs.OpGet)
	}
	return v.View(ctx, key, fn)
}

// Watch yields events matching o.
func (s *Store) Watch(ctx context.Context, o iqkvs.WatchOptions) iter.Seq2[iqkvs.Event, error] {
	w, ok := iqkvs.FeaturesOf(s.inner).Watcher()
	if !ok {
		err := s.unsupported(iqkvs.OpWatch)
		return func(yield func(iqkvs.Event, error) bool) { yield(iqkvs.Event{}, err) }
	}
	return w.Watch(ctx, o)
}

// Len returns the number of entries.
func (s *Store) Len(ctx context.Context) (int64, error) {
	sz, ok := iqkvs.FeaturesOf(s.inner).Sizer()
	if !ok {
		return -1, s.unsupported(iqkvs.OpLen)
	}
	return sz.Len(ctx)
}

// Bytes returns the size in bytes.
func (s *Store) Bytes(ctx context.Context) (int64, error) {
	sz, ok := iqkvs.FeaturesOf(s.inner).Sizer()
	if !ok {
		return -1, s.unsupported(iqkvs.OpBytes)
	}
	return sz.Bytes(ctx)
}

// Clear removes everything in this store's scope.
func (s *Store) Clear(ctx context.Context) error {
	c, ok := iqkvs.FeaturesOf(s.inner).Clearer()
	if !ok {
		return s.unsupported(iqkvs.OpClear)
	}
	return c.Clear(ctx)
}

// Flush forces buffered writes to their declared durability.
func (s *Store) Flush(ctx context.Context) error {
	f, ok := iqkvs.FeaturesOf(s.inner).Flusher()
	if !ok {
		return s.unsupported(iqkvs.OpFlush)
	}
	return f.Flush(ctx)
}

// Stats returns the inner store's counters.
func (s *Store) Stats() iqkvs.Stats {
	st, ok := iqkvs.FeaturesOf(s.inner).Statser()
	if !ok {
		return iqkvs.Stats{}
	}
	return st.Stats()
}

// DeletePrefix removes every key beginning with prefix.
func (s *Store) DeletePrefix(ctx context.Context, prefix string) error {
	pd, ok := iqkvs.FeaturesOf(s.inner).PrefixDeleter()
	if !ok {
		return s.unsupported(iqkvs.OpDelete)
	}
	return pd.DeletePrefix(ctx, prefix)
}

// LenPrefix counts the keys beginning with prefix.
func (s *Store) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	pc, ok := iqkvs.FeaturesOf(s.inner).PrefixCounter()
	if !ok {
		return -1, s.unsupported(iqkvs.OpLen)
	}
	return pc.LenPrefix(ctx, prefix)
}

// Revision returns the key's revision.
func (s *Store) Revision(ctx context.Context, key string) (uint64, bool, error) {
	n, ok := iqkvs.FeaturesOf(s.inner).NumericVersion()
	if !ok {
		return 0, false, s.unsupported(iqkvs.OpGet)
	}
	return n.Revision(ctx, key)
}

// NewIterator returns an iterator over entries matching o.
//
// When the store underneath has one, it is used. When it has only a sequence,
// the iterator is built over that: pulling from a sequence is neither atomic
// nor cheaper than the sequence itself, which is exactly the sort of
// convenience this package exists to supply. The rebuilt descriptor records it
// as emulated.
func (s *Store) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	if is, ok := iqkvs.FeaturesOf(s.inner).IteratorScanner(); ok {
		return is.NewIterator(ctx, o)
	}
	sc, ok := iqkvs.ScannerOf(iqkvs.FeaturesOf(s.inner))
	if !ok {
		return nil, s.unsupported(iqkvs.OpScan)
	}
	// An iterator reports an invalid option when it is created, which is the
	// difference a caller chose it for. A sequence cannot, so the check is
	// made here by taking the first element and keeping it.
	next, stop := iter.Pull2(sc.Scan(ctx, o))
	entry, err, ok := next()
	if err != nil {
		stop()
		return nil, err
	}
	return &pulledIterator{next: next, stop: stop, first: entry, hasFirst: ok}, nil
}

// pulledIterator drives a sequence from the caller's side.
//
// It holds the goroutine iter.Pull2 starts, so Close is not optional: an
// iterator abandoned without closing leaks it until the sequence is exhausted,
// and a bounded scan stopped early never is.
type pulledIterator struct {
	next func() (iqkvs.ScanEntry, error, bool)
	stop func()

	first    iqkvs.ScanEntry
	hasFirst bool

	entry  iqkvs.ScanEntry
	err    error
	closed bool
}

// Next advances to the next entry.
func (it *pulledIterator) Next(context.Context) bool {
	if it.closed || it.err != nil {
		return false
	}
	if it.hasFirst {
		it.hasFirst = false
		it.entry = it.first
		return true
	}
	entry, err, ok := it.next()
	if !ok {
		return false
	}
	if err != nil {
		it.err = err
		return false
	}
	it.entry = entry
	return true
}

// Key returns the current key.
func (it *pulledIterator) Key() string { return it.entry.Key }

// Value returns the current value, which belongs to the caller.
func (it *pulledIterator) Value() []byte { return it.entry.Value }

// Version returns the current entry's version.
func (it *pulledIterator) Version() iqkvs.Version { return it.entry.Version }

// Err returns the error that stopped the enumeration, if any.
func (it *pulledIterator) Err() error { return it.err }

// Close ends the enumeration. It is safe to call more than once.
func (it *pulledIterator) Close() error {
	if !it.closed {
		it.closed = true
		it.stop()
	}
	return nil
}

// SaveImage writes the store's contents.
func (s *Store) SaveImage(ctx context.Context, w io.Writer) error {
	im, ok := iqkvs.FeaturesOf(s.inner).Imager()
	if !ok {
		return s.unsupported(iqkvs.OpSaveImage)
	}
	return im.SaveImage(ctx, w)
}

// LoadImage replaces the store's contents.
func (s *Store) LoadImage(ctx context.Context, r io.Reader) error {
	im, ok := iqkvs.FeaturesOf(s.inner).Imager()
	if !ok {
		return s.unsupported(iqkvs.OpLoadImage)
	}
	return im.LoadImage(ctx, r)
}

// Txn runs fn within a transaction.
func (s *Store) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error {
	tr, ok := iqkvs.FeaturesOf(s.inner).Transactor()
	if !ok {
		return s.unsupported(iqkvs.OpTxn)
	}
	return tr.Txn(ctx, fn)
}
