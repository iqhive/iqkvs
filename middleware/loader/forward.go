package loader

import (
	"context"
	"io"
	"iter"
	"time"

	"github.com/iqhive/iqkvs"
)

// This file forwards every operation, and there are three kinds of them.
//
// The single-key reads go through the loader: they consult the negative cache,
// they fill a miss, and they may start a refresh. The writes, a change to an
// expiry included, keep a load that overlaps them from being kept over them
// (see gate.go), and forget what this wrapper remembers about the key they
// touch, because a negative cache that survived a write to its own key would
// report no value for a value this caller had just written. Everything else
// forwards untouched.
//
// A batch read does not load. GetMany reports what the store has, so a key it
// misses is a key a Get would have filled, and a program that mixes the two
// sees the difference. Saying so is the alternative to a batch that calls a
// caller's function once per missing key under a context none of them supplied.

// Get returns the value stored under key, loading it if the store has not got it.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	// The implementation is in loader.go, beside the machinery it uses.
	return s.get(ctx, key)
}

// GetString returns the value under key as a string, loading it on a miss.
func (s *Store) GetString(ctx context.Context, key string) (string, bool, error) {
	r, ok := s.innerFeatures.ImmutableReader()
	if !ok {
		return "", false, s.unsupported(iqkvs.OpGet)
	}
	if ctx == nil {
		return "", false, s.nilContext()
	}
	seen := s.gates.at(key).done.Load()
	if s.negativeHit(key) {
		return "", false, nil
	}

	value, found, err := r.GetString(ctx, key)
	if err != nil {
		return "", false, err
	}
	if found {
		if s.wantsRefresh(ctx, key) {
			s.refresh(key)
		}
		return value, true, nil
	}

	loaded, found, err := s.fill(ctx, key, seen)
	return string(loaded), found, err
}

// Append appends the value under key to dst, loading it on a miss.
func (s *Store) Append(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	r, ok := s.innerFeatures.AppendReader()
	if !ok {
		return dst, false, s.unsupported(iqkvs.OpGet)
	}
	if ctx == nil {
		return dst, false, s.nilContext()
	}
	seen := s.gates.at(key).done.Load()
	if s.negativeHit(key) {
		return dst, false, nil
	}

	out, found, err := r.Append(ctx, key, dst)
	if err != nil {
		return dst, false, err
	}
	if found {
		if s.wantsRefresh(ctx, key) {
			s.refresh(key)
		}
		return out, true, nil
	}

	loaded, found, err := s.fill(ctx, key, seen)
	if err != nil || !found {
		return dst, found, err
	}
	return append(dst, loaded...), true, nil
}

// View calls fn with the value under key, loading it on a miss.
//
// What fn is shown after a load is the loaded value rather than the stored one,
// which is a copy this wrapper already holds. The borrowing promise is about
// not modifying what fn is shown, and it is kept either way.
func (s *Store) View(ctx context.Context, key string, fn func([]byte) error) (bool, error) {
	v, ok := s.innerFeatures.Viewer()
	if !ok {
		return false, s.unsupported(iqkvs.OpGet)
	}
	if ctx == nil {
		return false, s.nilContext()
	}
	seen := s.gates.at(key).done.Load()
	if s.negativeHit(key) {
		return false, nil
	}

	found, err := v.View(ctx, key, fn)
	if err != nil || found {
		if found && s.wantsRefresh(ctx, key) {
			s.refresh(key)
		}
		return found, err
	}

	loaded, found, err := s.fill(ctx, key, seen)
	if err != nil || !found {
		return found, err
	}
	return true, fn(loaded)
}

// Set stores value under key.
func (s *Store) Set(ctx context.Context, key string, value []byte) error {
	if err := s.beginWrite(ctx, key); err != nil {
		return err
	}
	defer s.endWrite(key)
	return s.inner.Set(ctx, key, value)
}

// Delete removes key.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := s.beginWrite(ctx, key); err != nil {
		return err
	}
	defer s.endWrite(key)
	return s.inner.Delete(ctx, key)
}

// SetString stores a string under key.
func (s *Store) SetString(ctx context.Context, key, value string) error {
	w, ok := s.innerFeatures.StringWriter()
	if !ok {
		return s.unsupported(iqkvs.OpSet)
	}
	if err := s.beginWrite(ctx, key); err != nil {
		return err
	}
	defer s.endWrite(key)
	return w.SetString(ctx, key, value)
}

// Exists reports whether key is present, without loading it.
//
// A key this wrapper would load on a Get is a key that is not there, and
// answering otherwise would mean fetching a whole value to answer a question
// about its existence.
func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	e, ok := s.innerFeatures.Exister()
	if !ok {
		return false, s.unsupported(iqkvs.OpExists)
	}
	return e.Exists(ctx, key)
}

// SetTTL stores value under key with an expiry.
func (s *Store) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	w, ok := s.innerFeatures.TTLWriter()
	if !ok {
		return s.unsupported(iqkvs.OpSet)
	}
	if err := s.beginWrite(ctx, key); err != nil {
		return err
	}
	defer s.endWrite(key)
	return w.SetTTL(ctx, key, value, ttl)
}

// Touch resets the expiry of key.
func (s *Store) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	x, ok := s.innerFeatures.Toucher()
	if !ok {
		return false, s.unsupported(iqkvs.OpTouch)
	}
	if err := s.beginWrite(ctx, key); err != nil {
		return false, err
	}
	defer s.endWrite(key)
	return x.Touch(ctx, key, ttl)
}

// Persist removes the expiry of key.
//
// A value this wrapper loaded carries the expiry its freshness window implies,
// so persisting one makes it fresh for ever, which is a caller's decision and
// not this wrapper's to refuse.
func (s *Store) Persist(ctx context.Context, key string) (bool, error) {
	p, ok := s.innerFeatures.Persister()
	if !ok {
		return false, s.unsupported(iqkvs.OpPersist)
	}
	if err := s.beginWrite(ctx, key); err != nil {
		return false, err
	}
	defer s.endWrite(key)
	return p.Persist(ctx, key)
}

// GetAndTouch returns the value under key and resets its expiry, without
// loading: it is a write as much as a read, and a load followed by a touch
// would be two decisions taken on the caller's behalf rather than one.
func (s *Store) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	g, ok := s.innerFeatures.GetToucher()
	if !ok {
		return nil, false, s.unsupported(iqkvs.OpGetAndTouch)
	}
	if err := s.beginWrite(ctx, key); err != nil {
		return nil, false, err
	}
	defer s.endWrite(key)
	return g.GetAndTouch(ctx, key, ttl)
}

// Expiration reports when key expires.
func (s *Store) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	e, ok := s.innerFeatures.ExpirationReader()
	if !ok {
		return iqkvs.ExpirationInfo{}, s.unsupported(iqkvs.OpExpiration)
	}
	return e.Expiration(ctx, key)
}

// Create stores value under key only if key is absent.
func (s *Store) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	c, ok := s.innerFeatures.ConditionalWriter()
	if !ok {
		return false, s.unsupported(iqkvs.OpCreate)
	}
	if err := s.beginWrite(ctx, key); err != nil {
		return false, err
	}
	defer s.endWrite(key)
	return c.Create(ctx, key, value, o)
}

// Replace stores value under key only if key is present.
func (s *Store) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	c, ok := s.innerFeatures.ConditionalWriter()
	if !ok {
		return false, s.unsupported(iqkvs.OpReplace)
	}
	if err := s.beginWrite(ctx, key); err != nil {
		return false, err
	}
	defer s.endWrite(key)
	return c.Replace(ctx, key, value, o)
}

// GetVersioned returns the value under key with its version, without loading:
// a version is the store's, and a value this wrapper loaded has none until it
// has been written.
func (s *Store) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	v, ok := s.innerFeatures.VersionedReader()
	if !ok {
		return iqkvs.VersionedValue{}, false, s.unsupported(iqkvs.OpGet)
	}
	return v.GetVersioned(ctx, key)
}

// Revision returns the numeric revision of key.
func (s *Store) Revision(ctx context.Context, key string) (uint64, bool, error) {
	n, ok := s.innerFeatures.NumericVersion()
	if !ok {
		return 0, false, s.unsupported(iqkvs.OpGet)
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
	if err := s.beginWrite(ctx, key); err != nil {
		return false, iqkvs.Version{}, err
	}
	defer s.endWrite(key)
	return c.CompareAndSwap(ctx, key, expected, replacement, o)
}

// CompareAndDelete removes key if its version is unchanged.
func (s *Store) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	c, ok := s.innerFeatures.CompareAndSwapper()
	if !ok {
		return false, s.unsupported(iqkvs.OpCompareAndDelete)
	}
	if err := s.beginWrite(ctx, key); err != nil {
		return false, err
	}
	defer s.endWrite(key)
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
	if err := s.beginWrite(ctx, key); err != nil {
		return false, err
	}
	defer s.endWrite(key)
	return c.CompareAndSwapValue(ctx, key, old, replacement, o)
}

// Increment adds delta to the value under key.
func (s *Store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	c, ok := s.innerFeatures.Counter()
	if !ok {
		return 0, s.unsupported(iqkvs.OpIncrement)
	}
	if err := s.beginWrite(ctx, key); err != nil {
		return 0, err
	}
	defer s.endWrite(key)
	return c.Increment(ctx, key, delta, ttl)
}

// Swap stores value under key and returns the previous value.
func (s *Store) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	sw, ok := s.innerFeatures.Swapper()
	if !ok {
		return nil, false, s.unsupported(iqkvs.OpSwap)
	}
	if err := s.beginWrite(ctx, key); err != nil {
		return nil, false, err
	}
	defer s.endWrite(key)
	return sw.Swap(ctx, key, value, o)
}

// GetMany reads several keys, and loads none of them.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	br, ok := s.innerFeatures.BatchReader()
	if !ok {
		return dst, s.unsupported(iqkvs.OpGetMany)
	}
	return br.GetMany(ctx, keys, dst)
}

// SetMany writes several keys.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	bw, ok := s.innerFeatures.BatchWriter()
	if !ok {
		return s.unsupported(iqkvs.OpSetMany)
	}
	end, err := s.writeMany(ctx, keysOf(items))
	if err != nil {
		return err
	}
	defer end()
	return bw.SetMany(ctx, items)
}

// DeleteMany removes several keys.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	bw, ok := s.innerFeatures.BatchWriter()
	if !ok {
		return s.unsupported(iqkvs.OpDeleteMany)
	}
	end, err := s.writeMany(ctx, keys)
	if err != nil {
		return err
	}
	defer end()
	return bw.DeleteMany(ctx, keys)
}

func keysOf(items []iqkvs.SetItem) []string {
	keys := make([]string, len(items))
	for i, item := range items {
		keys[i] = item.Key
	}
	return keys
}

// AtomicSetMany writes several keys as one indivisible operation.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	ab, ok := s.innerFeatures.AtomicBatcher()
	if !ok {
		return s.unsupported(iqkvs.OpSetMany)
	}
	end, err := s.writeMany(ctx, keysOf(items))
	if err != nil {
		return err
	}
	defer end()
	return ab.AtomicSetMany(ctx, items)
}

// AtomicDeleteMany removes several keys as one indivisible operation.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	ab, ok := s.innerFeatures.AtomicBatcher()
	if !ok {
		return s.unsupported(iqkvs.OpDeleteMany)
	}
	end, err := s.writeMany(ctx, keys)
	if err != nil {
		return err
	}
	defer end()
	return ab.AtomicDeleteMany(ctx, keys)
}

// Scan yields entries matching o, and loads nothing: an enumeration is of what
// the store holds, and a loader has no list of keys to fill it from.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	sc, ok := iqkvs.ScannerOf(s.innerFeatures)
	if !ok {
		return iqkvs.ScanError(s.unsupported(iqkvs.OpScan))
	}
	return sc.Scan(ctx, o)
}

// Keys yields the keys matching o.
func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	sc, ok := iqkvs.ScannerOf(s.innerFeatures)
	if !ok {
		return iqkvs.KeyScanError(s.unsupported(iqkvs.OpScan))
	}
	return sc.Keys(ctx, o)
}

// NewIterator returns a pull-style enumeration.
func (s *Store) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	is, ok := s.innerFeatures.IteratorScanner()
	if !ok {
		return nil, s.unsupported(iqkvs.OpScan)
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
	// Which keys went is not something this wrapper can enumerate from here, so
	// everything it remembers is dropped rather than some of it.
	end, err := s.writeAll(ctx)
	if err != nil {
		return err
	}
	defer end()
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

// Len returns the number of entries the store holds, which is not the number of
// keys this wrapper could produce.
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
	end, err := s.writeAll(ctx)
	if err != nil {
		return err
	}
	defer end()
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

// Txn groups operations with the declared isolation, and loads nothing inside
// one: a transaction's reads are the store's own.
func (s *Store) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error {
	tr, ok := s.innerFeatures.Transactor()
	if !ok {
		return s.unsupported(iqkvs.OpTxn)
	}
	// What a transaction wrote is not enumerable from here, so everything
	// remembered is dropped.
	end, err := s.writeAll(ctx)
	if err != nil {
		return err
	}
	defer end()
	return tr.Txn(ctx, fn)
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
	end, err := s.writeAll(ctx)
	if err != nil {
		return err
	}
	defer end()
	return im.LoadImage(ctx, r)
}
