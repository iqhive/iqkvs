package validate

import (
	"context"
	"io"
	"iter"
	"time"

	"github.com/iqhive/iqkvs"
)

// This file forwards the optional interfaces, checking what each one accepts.
//
// Every one of them is implemented, because the rebuilt descriptor keeps the
// wrapped store's capabilities: checking a request does not remove the
// operation, and a capability advertised with no method behind it is the
// dishonesty the descriptor exists to prevent.

// GetString returns the value under key as a string.
func (s *Store) GetString(ctx context.Context, key string) (string, bool, error) {
	r, ok := s.innerFeatures.ImmutableReader()
	if !ok {
		return "", false, s.unsupported(iqkvs.OpGet)
	}
	if err := s.key(key); err != nil {
		return "", false, err
	}
	return r.GetString(ctx, key)
}

// Append appends the value under key to dst.
func (s *Store) Append(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	r, ok := s.innerFeatures.AppendReader()
	if !ok {
		return dst, false, s.unsupported(iqkvs.OpGet)
	}
	if err := s.key(key); err != nil {
		return dst, false, err
	}
	return r.Append(ctx, key, dst)
}

// SetString stores a string under key.
func (s *Store) SetString(ctx context.Context, key, value string) error {
	w, ok := s.innerFeatures.StringWriter()
	if !ok {
		return s.unsupported(iqkvs.OpSet)
	}
	if err := s.key(key); err != nil {
		return err
	}
	if s.maxValue > 0 && len(value) > s.maxValue {
		return s.value(make([]byte, len(value)))
	}
	return w.SetString(ctx, key, value)
}

// View calls fn with the value under key.
func (s *Store) View(ctx context.Context, key string, fn func([]byte) error) (bool, error) {
	v, ok := s.innerFeatures.Viewer()
	if !ok {
		return false, s.unsupported(iqkvs.OpGet)
	}
	if err := s.key(key); err != nil {
		return false, err
	}
	return v.View(ctx, key, fn)
}

// Exists reports whether key is present.
func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	e, ok := s.innerFeatures.Exister()
	if !ok {
		return false, s.unsupported(iqkvs.OpExists)
	}
	if err := s.key(key); err != nil {
		return false, err
	}
	return e.Exists(ctx, key)
}

// SetTTL stores value under key with an expiry.
func (s *Store) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	w, ok := s.innerFeatures.TTLWriter()
	if !ok {
		return s.unsupported(iqkvs.OpSet)
	}
	if err := s.writeChecks(key, value, ttl); err != nil {
		return err
	}
	return w.SetTTL(ctx, key, value, ttl)
}

// writeChecks applies the key, value and expiry rules together.
func (s *Store) writeChecks(key string, value []byte, ttl time.Duration) error {
	if err := s.key(key); err != nil {
		return err
	}
	if err := s.value(value); err != nil {
		return err
	}
	return s.ttl(ttl)
}

// Touch resets the expiry of key.
func (s *Store) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	x, ok := s.innerFeatures.Toucher()
	if !ok {
		return false, s.unsupported(iqkvs.OpTouch)
	}
	if err := s.key(key); err != nil {
		return false, err
	}
	if err := s.ttl(ttl); err != nil {
		return false, err
	}
	return x.Touch(ctx, key, ttl)
}

// Persist removes the expiry of key.
func (s *Store) Persist(ctx context.Context, key string) (bool, error) {
	p, ok := s.innerFeatures.Persister()
	if !ok {
		return false, s.unsupported(iqkvs.OpPersist)
	}
	if err := s.key(key); err != nil {
		return false, err
	}
	return p.Persist(ctx, key)
}

// GetAndTouch returns the value under key and resets its expiry.
func (s *Store) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	g, ok := s.innerFeatures.GetToucher()
	if !ok {
		return nil, false, s.unsupported(iqkvs.OpGetAndTouch)
	}
	if err := s.key(key); err != nil {
		return nil, false, err
	}
	if err := s.ttl(ttl); err != nil {
		return nil, false, err
	}
	return g.GetAndTouch(ctx, key, ttl)
}

// Expiration reports when key expires.
func (s *Store) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	e, ok := s.innerFeatures.ExpirationReader()
	if !ok {
		return iqkvs.ExpirationInfo{}, s.unsupported(iqkvs.OpExpiration)
	}
	if err := s.key(key); err != nil {
		return iqkvs.ExpirationInfo{}, err
	}
	return e.Expiration(ctx, key)
}

// Create stores value under key only if key is absent.
func (s *Store) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	c, ok := s.innerFeatures.ConditionalWriter()
	if !ok {
		return false, s.unsupported(iqkvs.OpCreate)
	}
	if err := s.optionalWrite(key, value, o); err != nil {
		return false, err
	}
	return c.Create(ctx, key, value, o)
}

// Replace stores value under key only if key is present.
func (s *Store) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	c, ok := s.innerFeatures.ConditionalWriter()
	if !ok {
		return false, s.unsupported(iqkvs.OpReplace)
	}
	if err := s.optionalWrite(key, value, o); err != nil {
		return false, err
	}
	return c.Replace(ctx, key, value, o)
}

// optionalWrite checks a write whose expiry may legitimately be zero.
func (s *Store) optionalWrite(key string, value []byte, o iqkvs.WriteOptions) error {
	if err := s.key(key); err != nil {
		return err
	}
	if err := s.value(value); err != nil {
		return err
	}
	if o.TTL < 0 {
		return s.ttl(o.TTL)
	}
	return nil
}

// GetVersioned returns the value under key with its version.
func (s *Store) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	v, ok := s.innerFeatures.VersionedReader()
	if !ok {
		return iqkvs.VersionedValue{}, false, s.unsupported(iqkvs.OpGet)
	}
	if err := s.key(key); err != nil {
		return iqkvs.VersionedValue{}, false, err
	}
	return v.GetVersioned(ctx, key)
}

// Revision returns the numeric revision of key.
func (s *Store) Revision(ctx context.Context, key string) (uint64, bool, error) {
	n, ok := s.innerFeatures.NumericVersion()
	if !ok {
		return 0, false, s.unsupported(iqkvs.OpGet)
	}
	if err := s.key(key); err != nil {
		return 0, false, err
	}
	return n.Revision(ctx, key)
}

// CompareAndSwap replaces the value under key if its version is unchanged.
func (s *Store) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version,
	replacement []byte, o iqkvs.WriteOptions,
) (bool, iqkvs.Version, error) {
	c, ok := s.innerFeatures.CompareAndSwapper()
	if !ok {
		return false, iqkvs.Version{}, s.unsupported(iqkvs.OpCompareAndSwap)
	}
	if err := s.optionalWrite(key, replacement, o); err != nil {
		return false, iqkvs.Version{}, err
	}
	return c.CompareAndSwap(ctx, key, expected, replacement, o)
}

// CompareAndDelete removes key if its version is unchanged.
func (s *Store) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	c, ok := s.innerFeatures.CompareAndSwapper()
	if !ok {
		return false, s.unsupported(iqkvs.OpCompareAndDelete)
	}
	if err := s.key(key); err != nil {
		return false, err
	}
	return c.CompareAndDelete(ctx, key, expected)
}

// CompareAndSwapValue replaces the value under key if it equals old.
func (s *Store) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte,
	o iqkvs.WriteOptions,
) (bool, error) {
	c, ok := s.innerFeatures.ValueCompareAndSwapper()
	if !ok {
		return false, s.unsupported(iqkvs.OpCompareAndSwap)
	}
	if err := s.optionalWrite(key, replacement, o); err != nil {
		return false, err
	}
	return c.CompareAndSwapValue(ctx, key, old, replacement, o)
}

// Increment adds delta to the value under key.
func (s *Store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	c, ok := s.innerFeatures.Counter()
	if !ok {
		return 0, s.unsupported(iqkvs.OpIncrement)
	}
	if err := s.key(key); err != nil {
		return 0, err
	}
	if ttl < 0 {
		return 0, s.ttl(ttl)
	}
	return c.Increment(ctx, key, delta, ttl)
}

// Swap stores value under key and returns the previous value.
func (s *Store) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	sw, ok := s.innerFeatures.Swapper()
	if !ok {
		return nil, false, s.unsupported(iqkvs.OpSwap)
	}
	if err := s.optionalWrite(key, value, o); err != nil {
		return nil, false, err
	}
	return sw.Swap(ctx, key, value, o)
}

// GetMany reads several keys.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	br, ok := s.innerFeatures.BatchReader()
	if !ok {
		return dst, s.unsupported(iqkvs.OpGetMany)
	}
	if err := s.batch(len(keys)); err != nil {
		return dst, err
	}
	for _, key := range keys {
		if err := s.key(key); err != nil {
			return dst, err
		}
	}
	return br.GetMany(ctx, keys, dst)
}

// SetMany writes several keys.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	bw, ok := s.innerFeatures.BatchWriter()
	if !ok {
		return s.unsupported(iqkvs.OpSetMany)
	}
	if err := s.items(items); err != nil {
		return err
	}
	return bw.SetMany(ctx, items)
}

// DeleteMany removes several keys.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	bw, ok := s.innerFeatures.BatchWriter()
	if !ok {
		return s.unsupported(iqkvs.OpDeleteMany)
	}
	if err := s.keys(keys); err != nil {
		return err
	}
	return bw.DeleteMany(ctx, keys)
}

// AtomicSetMany writes several keys as one indivisible operation.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	ab, ok := s.innerFeatures.AtomicBatcher()
	if !ok {
		return s.unsupported(iqkvs.OpSetMany)
	}
	if err := s.items(items); err != nil {
		return err
	}
	return ab.AtomicSetMany(ctx, items)
}

// AtomicDeleteMany removes several keys as one indivisible operation.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	ab, ok := s.innerFeatures.AtomicBatcher()
	if !ok {
		return s.unsupported(iqkvs.OpDeleteMany)
	}
	if err := s.keys(keys); err != nil {
		return err
	}
	return ab.AtomicDeleteMany(ctx, keys)
}

// items checks a batch of writes. A batch is checked whole before any of it is
// sent, because a batch half applied and then refused is worse than one
// refused outright.
func (s *Store) items(items []iqkvs.SetItem) error {
	if err := s.batch(len(items)); err != nil {
		return err
	}
	for _, item := range items {
		if err := s.key(item.Key); err != nil {
			return err
		}
		if err := s.value(item.Value); err != nil {
			return err
		}
		if item.TTL < 0 {
			return s.ttl(item.TTL)
		}
	}
	return nil
}

func (s *Store) keys(keys []string) error {
	if err := s.batch(len(keys)); err != nil {
		return err
	}
	for _, key := range keys {
		if err := s.key(key); err != nil {
			return err
		}
	}
	return nil
}

// NewIterator returns a pull-style enumeration.
func (s *Store) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	is, ok := s.innerFeatures.IteratorScanner()
	if !ok {
		return nil, s.unsupported(iqkvs.OpScan)
	}
	if err := s.scanOptions(o); err != nil {
		return nil, err
	}
	return is.NewIterator(ctx, o)
}

// Watch yields events matching o.
func (s *Store) Watch(ctx context.Context, o iqkvs.WatchOptions) iter.Seq2[iqkvs.Event, error] {
	w, ok := s.innerFeatures.Watcher()
	if !ok {
		err := s.unsupported(iqkvs.OpWatch)
		return func(yield func(iqkvs.Event, error) bool) { yield(iqkvs.Event{}, err) }
	}
	return w.Watch(ctx, o)
}

// DeletePrefix removes every key beginning with prefix.
func (s *Store) DeletePrefix(ctx context.Context, prefix string) error {
	p, ok := s.innerFeatures.PrefixDeleter()
	if !ok {
		return s.unsupported(iqkvs.OpDelete)
	}
	return p.DeletePrefix(ctx, prefix)
}

// LenPrefix counts the keys beginning with prefix.
func (s *Store) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	p, ok := s.innerFeatures.PrefixCounter()
	if !ok {
		return -1, s.unsupported(iqkvs.OpLen)
	}
	return p.LenPrefix(ctx, prefix)
}

// Len returns the number of entries.
func (s *Store) Len(ctx context.Context) (int64, error) {
	sz, ok := s.innerFeatures.Sizer()
	if !ok {
		return -1, s.unsupported(iqkvs.OpLen)
	}
	return sz.Len(ctx)
}

// Bytes returns the size of the stored data.
func (s *Store) Bytes(ctx context.Context) (int64, error) {
	sz, ok := s.innerFeatures.Sizer()
	if !ok {
		return -1, s.unsupported(iqkvs.OpBytes)
	}
	return sz.Bytes(ctx)
}

// Clear removes everything in the store's scope.
func (s *Store) Clear(ctx context.Context) error {
	c, ok := s.innerFeatures.Clearer()
	if !ok {
		return s.unsupported(iqkvs.OpClear)
	}
	return c.Clear(ctx)
}

// Flush forces buffered writes to the declared durability.
func (s *Store) Flush(ctx context.Context) error {
	f, ok := s.innerFeatures.Flusher()
	if !ok {
		return s.unsupported(iqkvs.OpFlush)
	}
	return f.Flush(ctx)
}

// Ping reports whether the backend responds.
func (s *Store) Ping(ctx context.Context) error {
	p, ok := s.innerFeatures.Pinger()
	if !ok {
		return nil
	}
	return p.Ping(ctx)
}

// Stats returns the store's counters.
func (s *Store) Stats() iqkvs.Stats {
	st, ok := s.innerFeatures.Statser()
	if !ok {
		return iqkvs.Stats{}
	}
	return st.Stats()
}

// Txn groups operations with the declared isolation.
//
// The operations inside a transaction are checked too, by wrapping the handle
// the caller is given: a transaction is the one place where an unchecked write
// would reach the backend through this wrapper.
func (s *Store) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error {
	tr, ok := s.innerFeatures.Transactor()
	if !ok {
		return s.unsupported(iqkvs.OpTxn)
	}
	return tr.Txn(ctx, func(tx iqkvs.Tx) error { return fn(&checkedTx{Tx: tx, s: s}) })
}

// checkedTx applies the same rules inside a transaction.
type checkedTx struct {
	iqkvs.Tx
	s *Store
}

// Get returns the value under key.
func (t *checkedTx) Get(key string) ([]byte, bool, error) {
	if err := t.s.key(key); err != nil {
		return nil, false, err
	}
	return t.Tx.Get(key)
}

// Set stores value under key.
func (t *checkedTx) Set(key string, value []byte, o iqkvs.WriteOptions) error {
	if err := t.s.optionalWrite(key, value, o); err != nil {
		return err
	}
	return t.Tx.Set(key, value, o)
}

// Delete removes key.
func (t *checkedTx) Delete(key string) error {
	if err := t.s.key(key); err != nil {
		return err
	}
	return t.Tx.Delete(key)
}

// SaveImage writes the store's contents.
func (s *Store) SaveImage(ctx context.Context, w io.Writer) error {
	im, ok := s.innerFeatures.Imager()
	if !ok {
		return s.unsupported(iqkvs.OpSaveImage)
	}
	return im.SaveImage(ctx, w)
}

// LoadImage replaces the store's contents.
func (s *Store) LoadImage(ctx context.Context, r io.Reader) error {
	im, ok := s.innerFeatures.Imager()
	if !ok {
		return s.unsupported(iqkvs.OpLoadImage)
	}
	return im.LoadImage(ctx, r)
}
