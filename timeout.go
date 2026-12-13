package iqkvs

import (
	"context"
	"io"
	"iter"
	"sync/atomic"
	"time"
)

// TimeoutStore is a store that gives every operation a deadline.
type TimeoutStore struct {
	inner   Store
	timeout time.Duration
	desc    Descriptor

	// features is what callers see; innerFeatures is what this wrapper
	// forwards through.
	features      FeatureSet
	innerFeatures FeatureSet

	// closed is set by Close and read only where NewIterator, over a store
	// with no iterator of its own, refuses a walk: the store underneath is not
	// asked there, so it cannot say it is closed.
	closed atomic.Bool
}

// WithTimeout returns a store that applies a deadline to every operation.
//
// It is for the case where a caller has no deadline of their own and a
// backend that stops responding would otherwise block them indefinitely. A
// context that already has an earlier deadline keeps it: this adds an upper
// bound, it does not extend anything.
//
// Watches are exempt. A subscription is meant to last, and applying an
// operation timeout to it would end every subscription after the timeout with
// no explanation a caller could act on.
func WithTimeout(inner Store, timeout time.Duration) *TimeoutStore {
	if inner == nil {
		panic("iqkvs: WithTimeout requires a store")
	}
	if timeout <= 0 {
		panic("iqkvs: WithTimeout requires a positive timeout")
	}

	t := &TimeoutStore{inner: inner, timeout: timeout}
	t.desc = RebuildDescriptor(inner, Rebuild{
		Wrapper: "timeout",
		Mutate: func(d *Descriptor) {
			d.Notes = append(d.Notes, "every operation except Watch is bounded by "+timeout.String())
		},
	})
	t.innerFeatures = FeaturesOf(inner)
	// Within as well as Without, because this store implements every optional
	// interface and refuses the ones the store underneath lacks. Without works
	// a capability at a time, so it left a Toucher offered over a store with
	// SetTTL and no Touch, and it never removed the interfaces that carry no
	// capability at all: over any store without them, a caller was handed a
	// StringWriter, an ImmutableReader and an AppendReader whose every call
	// refused, instead of finding none and converting to Set and Get. That was
	// live over namespace.Prefix and emulate.Wrap, neither of which has them.
	t.features = FeatureSetOf(t).Without(^t.desc.Capabilities).Within(t.innerFeatures, 0)
	return t
}

// Descriptor describes the store.
func (t *TimeoutStore) Descriptor() Descriptor { return t.desc }

// Features returns the optional interfaces this store offers.
func (t *TimeoutStore) Features() FeatureSet { return t.features }

// Unwrap returns the store underneath, whose operations are unbounded.
func (t *TimeoutStore) Unwrap() Store { return t.inner }

// with returns a context bounded by the timeout.
func (t *TimeoutStore) with(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, t.timeout)
}

// Get returns the value stored under key.
func (t *TimeoutStore) Get(ctx context.Context, key string) ([]byte, bool, error) {
	ctx, cancel := t.with(ctx)
	defer cancel()
	return t.inner.Get(ctx, key)
}

// Set stores value under key.
func (t *TimeoutStore) Set(ctx context.Context, key string, value []byte) error {
	ctx, cancel := t.with(ctx)
	defer cancel()
	return t.inner.Set(ctx, key, value)
}

// Delete removes key.
func (t *TimeoutStore) Delete(ctx context.Context, key string) error {
	ctx, cancel := t.with(ctx)
	defer cancel()
	return t.inner.Delete(ctx, key)
}

// Close closes the store underneath, if it owns anything.
func (t *TimeoutStore) Close() error {
	t.closed.Store(true)
	return Close(t.inner)
}

// SetTTL stores value under key with an expiry.
func (t *TimeoutStore) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	w, ok := t.innerFeatures.TTLWriter()
	if !ok {
		return t.unsupported(OpSet)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return w.SetTTL(ctx, key, value, ttl)
}

// Exists reports whether key is present.
func (t *TimeoutStore) Exists(ctx context.Context, key string) (bool, error) {
	e, ok := t.innerFeatures.Exister()
	if !ok {
		return false, t.unsupported(OpExists)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return e.Exists(ctx, key)
}

// Increment adds delta to the value under key.
func (t *TimeoutStore) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	c, ok := t.innerFeatures.Counter()
	if !ok {
		return 0, t.unsupported(OpIncrement)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return c.Increment(ctx, key, delta, ttl)
}

// GetMany reads several keys.
func (t *TimeoutStore) GetMany(ctx context.Context, keys []string, dst []GetResult) ([]GetResult, error) {
	br, ok := t.innerFeatures.BatchReader()
	if !ok {
		return dst, t.unsupported(OpGetMany)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return br.GetMany(ctx, keys, dst)
}

// Scan yields entries matching o.
//
// The deadline covers the whole enumeration, not each element: a scan that has
// yielded a million entries and is still going has taken as long as a scan that
// is stuck, from the caller's point of view.
func (t *TimeoutStore) Scan(ctx context.Context, o ScanOptions) iter.Seq2[ScanEntry, error] {
	sc, ok := ScannerOf(t.innerFeatures)
	if !ok {
		return ScanError(t.unsupported(OpScan))
	}
	return func(yield func(ScanEntry, error) bool) {
		ctx, cancel := t.with(ctx)
		defer cancel()
		for entry, err := range sc.Scan(ctx, o) {
			if !yield(entry, err) {
				return
			}
		}
	}
}

// Keys yields the keys matching o.
func (t *TimeoutStore) Keys(ctx context.Context, o ScanOptions) iter.Seq2[string, error] {
	sc, ok := ScannerOf(t.innerFeatures)
	if !ok {
		return KeyScanError(t.unsupported(OpScan))
	}
	return func(yield func(string, error) bool) {
		ctx, cancel := t.with(ctx)
		defer cancel()
		for key, err := range sc.Keys(ctx, o) {
			if !yield(key, err) {
				return
			}
		}
	}
}

// Watch yields events matching o.
//
// The caller's context is passed through untouched. A subscription is meant to
// last, and ending one after the operation timeout would look like the backend
// failing.
func (t *TimeoutStore) Watch(ctx context.Context, o WatchOptions) iter.Seq2[Event, error] {
	w, ok := t.innerFeatures.Watcher()
	if !ok {
		err := t.unsupported(OpWatch)
		return func(yield func(Event, error) bool) { yield(Event{}, err) }
	}
	return w.Watch(ctx, o)
}

// Ping reports whether the backend responds.
func (t *TimeoutStore) Ping(ctx context.Context) error {
	p, ok := t.innerFeatures.Pinger()
	if !ok {
		return nil
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return p.Ping(ctx)
}

func (t *TimeoutStore) unsupported(op Operation) error {
	return &OpError{
		Operation: op, Driver: t.desc.Driver, Kind: KindUnsupported,
		Retry: RetryNever, Err: ErrUnsupported,
	}
}

// The rest of this file forwards the remaining optional interfaces.
//
// A timeout wrapper has to implement every one of them. Its descriptor keeps
// the wrapped store's capabilities, because bounding an operation does not
// remove it, and a capability advertised without a method behind it is exactly
// the dishonesty the descriptor exists to prevent. The alternative, dropping
// the capabilities it had not got round to forwarding, would mean that adding
// a timeout silently took away compare-and-swap.

// GetString returns the value under key as a string.
func (t *TimeoutStore) GetString(ctx context.Context, key string) (string, bool, error) {
	r, ok := t.innerFeatures.ImmutableReader()
	if !ok {
		return "", false, t.unsupported(OpGet)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return r.GetString(ctx, key)
}

// Append appends the value under key to dst.
func (t *TimeoutStore) Append(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	r, ok := t.innerFeatures.AppendReader()
	if !ok {
		return dst, false, t.unsupported(OpGet)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return r.Append(ctx, key, dst)
}

// SetString stores a string under key.
func (t *TimeoutStore) SetString(ctx context.Context, key, value string) error {
	w, ok := t.innerFeatures.StringWriter()
	if !ok {
		return t.unsupported(OpSet)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return w.SetString(ctx, key, value)
}

// View calls fn with the value under key.
func (t *TimeoutStore) View(ctx context.Context, key string, fn func([]byte) error) (bool, error) {
	v, ok := t.innerFeatures.Viewer()
	if !ok {
		return false, t.unsupported(OpGet)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return v.View(ctx, key, fn)
}

// Touch resets the expiry of key.
func (t *TimeoutStore) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	x, ok := t.innerFeatures.Toucher()
	if !ok {
		return false, t.unsupported(OpTouch)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return x.Touch(ctx, key, ttl)
}

// Persist removes the expiry of key.
func (t *TimeoutStore) Persist(ctx context.Context, key string) (bool, error) {
	p, ok := t.innerFeatures.Persister()
	if !ok {
		return false, t.unsupported(OpPersist)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return p.Persist(ctx, key)
}

// GetAndTouch returns the value under key and resets its expiry.
func (t *TimeoutStore) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	g, ok := t.innerFeatures.GetToucher()
	if !ok {
		return nil, false, t.unsupported(OpGetAndTouch)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return g.GetAndTouch(ctx, key, ttl)
}

// Expiration reports when key expires.
func (t *TimeoutStore) Expiration(ctx context.Context, key string) (ExpirationInfo, error) {
	e, ok := t.innerFeatures.ExpirationReader()
	if !ok {
		return ExpirationInfo{}, t.unsupported(OpExpiration)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return e.Expiration(ctx, key)
}

// Create stores value under key only if key is absent.
func (t *TimeoutStore) Create(ctx context.Context, key string, value []byte, o WriteOptions) (bool, error) {
	c, ok := t.innerFeatures.ConditionalWriter()
	if !ok {
		return false, t.unsupported(OpCreate)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return c.Create(ctx, key, value, o)
}

// Replace stores value under key only if key is present.
func (t *TimeoutStore) Replace(ctx context.Context, key string, value []byte, o WriteOptions) (bool, error) {
	c, ok := t.innerFeatures.ConditionalWriter()
	if !ok {
		return false, t.unsupported(OpReplace)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return c.Replace(ctx, key, value, o)
}

// GetVersioned returns the value under key with its version.
func (t *TimeoutStore) GetVersioned(ctx context.Context, key string) (VersionedValue, bool, error) {
	v, ok := t.innerFeatures.VersionedReader()
	if !ok {
		return VersionedValue{}, false, t.unsupported(OpGet)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return v.GetVersioned(ctx, key)
}

// Revision returns the numeric revision of key.
func (t *TimeoutStore) Revision(ctx context.Context, key string) (uint64, bool, error) {
	n, ok := t.innerFeatures.NumericVersion()
	if !ok {
		return 0, false, t.unsupported(OpGet)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return n.Revision(ctx, key)
}

// CompareAndSwap replaces the value under key if its version is unchanged.
func (t *TimeoutStore) CompareAndSwap(ctx context.Context, key string, expected Version,
	replacement []byte, o WriteOptions,
) (bool, Version, error) {
	c, ok := t.innerFeatures.CompareAndSwapper()
	if !ok {
		return false, Version{}, t.unsupported(OpCompareAndSwap)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return c.CompareAndSwap(ctx, key, expected, replacement, o)
}

// CompareAndDelete removes key if its version is unchanged.
func (t *TimeoutStore) CompareAndDelete(ctx context.Context, key string, expected Version) (bool, error) {
	c, ok := t.innerFeatures.CompareAndSwapper()
	if !ok {
		return false, t.unsupported(OpCompareAndDelete)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return c.CompareAndDelete(ctx, key, expected)
}

// CompareAndSwapValue replaces the value under key if it equals old.
func (t *TimeoutStore) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte,
	o WriteOptions,
) (bool, error) {
	c, ok := t.innerFeatures.ValueCompareAndSwapper()
	if !ok {
		return false, t.unsupported(OpCompareAndSwap)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return c.CompareAndSwapValue(ctx, key, old, replacement, o)
}

// Swap stores value under key and returns the previous value.
func (t *TimeoutStore) Swap(ctx context.Context, key string, value []byte, o WriteOptions) ([]byte, bool, error) {
	sw, ok := t.innerFeatures.Swapper()
	if !ok {
		return nil, false, t.unsupported(OpSwap)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return sw.Swap(ctx, key, value, o)
}

// SetMany writes several keys.
func (t *TimeoutStore) SetMany(ctx context.Context, items []SetItem) error {
	bw, ok := t.innerFeatures.BatchWriter()
	if !ok {
		return t.unsupported(OpSetMany)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return bw.SetMany(ctx, items)
}

// DeleteMany removes several keys.
func (t *TimeoutStore) DeleteMany(ctx context.Context, keys []string) error {
	bw, ok := t.innerFeatures.BatchWriter()
	if !ok {
		return t.unsupported(OpDeleteMany)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return bw.DeleteMany(ctx, keys)
}

// AtomicSetMany writes several keys as one indivisible operation.
func (t *TimeoutStore) AtomicSetMany(ctx context.Context, items []SetItem) error {
	ab, ok := t.innerFeatures.AtomicBatcher()
	if !ok {
		return t.unsupported(OpSetMany)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return ab.AtomicSetMany(ctx, items)
}

// AtomicDeleteMany removes several keys as one indivisible operation.
func (t *TimeoutStore) AtomicDeleteMany(ctx context.Context, keys []string) error {
	ab, ok := t.innerFeatures.AtomicBatcher()
	if !ok {
		return t.unsupported(OpDeleteMany)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return ab.AtomicDeleteMany(ctx, keys)
}

// NewIterator returns a pull-style enumeration.
//
// The deadline is applied to the whole enumeration, as it is for Scan, and it
// starts when the iterator is created rather than when it is first advanced.
// An iterator held open across a caller's own pauses will therefore expire, so
// a caller who wants a long enumeration should use the store underneath.
//
// Over a store that has only a sequence, the sequence is adapted, as
// [TTLStore.NewIterator] does and for the same reason.
func (t *TimeoutStore) NewIterator(ctx context.Context, o ScanOptions) (Iterator, error) {
	if is, ok := t.innerFeatures.IteratorScanner(); ok {
		ctx, cancel := t.with(ctx)
		it, err := is.NewIterator(ctx, o)
		if err != nil {
			cancel()
			return nil, err
		}
		return &timeoutIterator{Iterator: it, cancel: cancel}, nil
	}
	sc, ok := ScannerOf(t.innerFeatures)
	if !ok {
		return nil, t.unsupported(OpScan)
	}
	// A sequence can refuse only once it is pulled, which is too late for an
	// iterator; see [scanOffered] and [refusedScan].
	if err := o.Validate(); err != nil || !scanOffered(t.desc, o) {
		return nil, refusedScan(ctx, t.closed.Load(), t.desc.Driver, err)
	}
	ctx, cancel := t.with(ctx)
	return &timeoutIterator{Iterator: IterSeq(sc.Scan(ctx, o)), cancel: cancel}, nil
}

// timeoutIterator releases the deadline's context when the iteration ends.
type timeoutIterator struct {
	Iterator
	cancel context.CancelFunc
}

// Close ends the iteration and releases its deadline.
func (it *timeoutIterator) Close() error {
	err := it.Iterator.Close()
	it.cancel()
	return err
}

// DeletePrefix removes every key beginning with prefix.
func (t *TimeoutStore) DeletePrefix(ctx context.Context, prefix string) error {
	p, ok := t.innerFeatures.PrefixDeleter()
	if !ok {
		return t.unsupported(OpDelete)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return p.DeletePrefix(ctx, prefix)
}

// LenPrefix counts the keys beginning with prefix.
func (t *TimeoutStore) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	p, ok := t.innerFeatures.PrefixCounter()
	if !ok {
		return -1, t.unsupported(OpLen)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return p.LenPrefix(ctx, prefix)
}

// Len returns the number of entries.
func (t *TimeoutStore) Len(ctx context.Context) (int64, error) {
	sz, ok := t.innerFeatures.Sizer()
	if !ok {
		return -1, t.unsupported(OpLen)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return sz.Len(ctx)
}

// Bytes returns the size of the stored data.
func (t *TimeoutStore) Bytes(ctx context.Context) (int64, error) {
	sz, ok := t.innerFeatures.Sizer()
	if !ok {
		return -1, t.unsupported(OpBytes)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return sz.Bytes(ctx)
}

// Clear removes everything in the store's scope.
func (t *TimeoutStore) Clear(ctx context.Context) error {
	c, ok := t.innerFeatures.Clearer()
	if !ok {
		return t.unsupported(OpClear)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return c.Clear(ctx)
}

// Flush forces buffered writes to the declared durability.
func (t *TimeoutStore) Flush(ctx context.Context) error {
	f, ok := t.innerFeatures.Flusher()
	if !ok {
		return t.unsupported(OpFlush)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return f.Flush(ctx)
}

// Stats returns the store's counters.
func (t *TimeoutStore) Stats() Stats {
	st, ok := t.innerFeatures.Statser()
	if !ok {
		return Stats{}
	}
	return st.Stats()
}

// Txn groups operations with the declared isolation.
//
// The deadline covers the whole transaction, including the caller's own
// function. A transaction that is still running when it expires is cancelled,
// which is the right outcome: a transaction holding a backend's locks for
// longer than the operation timeout is the problem the timeout exists for.
func (t *TimeoutStore) Txn(ctx context.Context, fn func(Tx) error) error {
	tr, ok := t.innerFeatures.Transactor()
	if !ok {
		return t.unsupported(OpTxn)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return tr.Txn(ctx, fn)
}

// SaveImage writes the store's contents.
func (t *TimeoutStore) SaveImage(ctx context.Context, w io.Writer) error {
	im, ok := t.innerFeatures.Imager()
	if !ok {
		return t.unsupported(OpSaveImage)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return im.SaveImage(ctx, w)
}

// LoadImage replaces the store's contents.
func (t *TimeoutStore) LoadImage(ctx context.Context, r io.Reader) error {
	im, ok := t.innerFeatures.Imager()
	if !ok {
		return t.unsupported(OpLoadImage)
	}
	ctx, cancel := t.with(ctx)
	defer cancel()
	return im.LoadImage(ctx, r)
}
