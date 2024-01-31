package observe

import (
	"context"
	"io"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sequtil"
)

// This file forwards every operation to the store underneath and reports what
// it saw.
//
// Every optional interface is re-implemented by hand and resolved through the
// feature set cached at wrap time. A wrapper that embedded the store would
// advertise, through [iqkvs.FeatureSetOf], every capability the inner store has
// and would forward the ones it had written a method for, which is checkpoint
// 4.1a's defect and the reason this file is long.
//
// The gate at the top of each method asks this wrapper's own set, which is the
// inner store's less nothing, because instrumentation takes nothing away. It is
// asked anyway: a method that skipped the gate would call a nil interface the
// moment somebody wrapped a store that lacks it. After the gate, a call made
// with a nil context is refused and recorded, and neither starts a span nor
// reaches the store; nilContext in observe.go says why.

// Get returns the value stored under key.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if ctx == nil {
		return nil, false, s.refuseRead(ctx, iqkvs.OpGet, key)
	}
	spanCtx, end := s.begin(ctx, iqkvs.OpGet)
	start := s.now()
	value, found, err := s.inner.Get(spanCtx, key)
	if end != nil {
		end(err)
	}
	s.read(ctx, iqkvs.OpGet, key, start, err, found, len(value))
	return value, found, err
}

// Set stores value under key.
func (s *Store) Set(ctx context.Context, key string, value []byte) error {
	if ctx == nil {
		return s.refuseWrite(ctx, iqkvs.OpSet, key, len(value))
	}
	spanCtx, end := s.begin(ctx, iqkvs.OpSet)
	start := s.now()
	err := s.inner.Set(spanCtx, key, value)
	if end != nil {
		end(err)
	}
	s.wrote(ctx, iqkvs.OpSet, key, start, err, len(value))
	return err
}

// Delete removes key.
func (s *Store) Delete(ctx context.Context, key string) error {
	if ctx == nil {
		return s.refuseWrite(ctx, iqkvs.OpDelete, key, 0)
	}
	spanCtx, end := s.begin(ctx, iqkvs.OpDelete)
	start := s.now()
	err := s.inner.Delete(spanCtx, key)
	if end != nil {
		end(err)
	}
	s.wrote(ctx, iqkvs.OpDelete, key, start, err, 0)
	return err
}

// GetString returns the value under key as a string.
func (s *Store) GetString(ctx context.Context, key string) (string, bool, error) {
	r, ok := s.inf.ImmutableReader()
	if !ok {
		return "", false, s.unsupported(iqkvs.OpGet)
	}
	if ctx == nil {
		return "", false, s.refuseRead(ctx, iqkvs.OpGet, key)
	}
	spanCtx, end := s.begin(ctx, iqkvs.OpGet)
	start := s.now()
	value, found, err := r.GetString(spanCtx, key)
	if end != nil {
		end(err)
	}
	s.read(ctx, iqkvs.OpGet, key, start, err, found, len(value))
	return value, found, err
}

// Append appends the value under key to dst.
func (s *Store) Append(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	r, ok := s.inf.AppendReader()
	if !ok {
		return dst, false, s.unsupported(iqkvs.OpGet)
	}
	if ctx == nil {
		return dst, false, s.refuseRead(ctx, iqkvs.OpGet, key)
	}
	given := len(dst)
	spanCtx, end := s.begin(ctx, iqkvs.OpGet)
	start := s.now()
	out, found, err := r.Append(spanCtx, key, dst)
	if end != nil {
		end(err)
	}
	s.read(ctx, iqkvs.OpGet, key, start, err, found, len(out)-given)
	return out, found, err
}

// View calls fn with the value under key.
//
// The time recorded is the whole call including fn, because that is what the
// store was asked for and this wrapper cannot see where the boundary is. A
// caller whose fn is slow sees it here, which is more useful than a number that
// excluded the only part they wrote.
func (s *Store) View(ctx context.Context, key string, fn func([]byte) error) (bool, error) {
	v, ok := s.inf.Viewer()
	if !ok {
		return false, s.unsupported(iqkvs.OpGet)
	}
	if ctx == nil {
		return false, s.refuseRead(ctx, iqkvs.OpGet, key)
	}
	spanCtx, end := s.begin(ctx, iqkvs.OpGet)
	start := s.now()
	found, err := v.View(spanCtx, key, fn)
	if end != nil {
		end(err)
	}
	s.read(ctx, iqkvs.OpGet, key, start, err, found, 0)
	return found, err
}

// SetString stores a string under key.
func (s *Store) SetString(ctx context.Context, key, value string) error {
	w, ok := s.inf.StringWriter()
	if !ok {
		return s.unsupported(iqkvs.OpSet)
	}
	if ctx == nil {
		return s.refuseWrite(ctx, iqkvs.OpSet, key, len(value))
	}
	spanCtx, end := s.begin(ctx, iqkvs.OpSet)
	start := s.now()
	err := w.SetString(spanCtx, key, value)
	if end != nil {
		end(err)
	}
	s.wrote(ctx, iqkvs.OpSet, key, start, err, len(value))
	return err
}

// Exists reports whether key is present.
func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	e, ok := s.inf.Exister()
	if !ok {
		return false, s.unsupported(iqkvs.OpExists)
	}
	if ctx == nil {
		return false, s.refuseRead(ctx, iqkvs.OpExists, key)
	}
	spanCtx, end := s.begin(ctx, iqkvs.OpExists)
	start := s.now()
	found, err := e.Exists(spanCtx, key)
	if end != nil {
		end(err)
	}
	s.read(ctx, iqkvs.OpExists, key, start, err, found, 0)
	return found, err
}

// SetTTL stores value under key with an expiry.
func (s *Store) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	w, ok := s.inf.TTLWriter()
	if !ok {
		return s.unsupported(iqkvs.OpSet)
	}
	if ctx == nil {
		return s.refuseWrite(ctx, iqkvs.OpSet, key, len(value))
	}
	spanCtx, end := s.begin(ctx, iqkvs.OpSet)
	start := s.now()
	err := w.SetTTL(spanCtx, key, value, ttl)
	if end != nil {
		end(err)
	}
	s.wrote(ctx, iqkvs.OpSet, key, start, err, len(value))
	return err
}

// Touch resets the expiry on key.
func (s *Store) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	t, ok := s.inf.Toucher()
	if !ok {
		return false, s.unsupported(iqkvs.OpTouch)
	}
	if ctx == nil {
		return false, s.refuseWrite(ctx, iqkvs.OpTouch, key, 0)
	}
	spanCtx, end := s.begin(ctx, iqkvs.OpTouch)
	start := s.now()
	found, err := t.Touch(spanCtx, key, ttl)
	if end != nil {
		end(err)
	}
	s.wrote(ctx, iqkvs.OpTouch, key, start, err, 0)
	return found, err
}

// Persist removes the expiry from key.
func (s *Store) Persist(ctx context.Context, key string) (bool, error) {
	p, ok := s.inf.Persister()
	if !ok {
		return false, s.unsupported(iqkvs.OpPersist)
	}
	if ctx == nil {
		return false, s.refuseWrite(ctx, iqkvs.OpPersist, key, 0)
	}
	spanCtx, end := s.begin(ctx, iqkvs.OpPersist)
	start := s.now()
	found, err := p.Persist(spanCtx, key)
	if end != nil {
		end(err)
	}
	s.wrote(ctx, iqkvs.OpPersist, key, start, err, 0)
	return found, err
}

// GetAndTouch reads key and resets its expiry.
func (s *Store) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	g, ok := s.inf.GetToucher()
	if !ok {
		return nil, false, s.unsupported(iqkvs.OpGetAndTouch)
	}
	if ctx == nil {
		return nil, false, s.refuseRead(ctx, iqkvs.OpGetAndTouch, key)
	}
	spanCtx, end := s.begin(ctx, iqkvs.OpGetAndTouch)
	start := s.now()
	value, found, err := g.GetAndTouch(spanCtx, key, ttl)
	if end != nil {
		end(err)
	}
	s.read(ctx, iqkvs.OpGetAndTouch, key, start, err, found, len(value))
	return value, found, err
}

// Expiration reports when key expires.
func (s *Store) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	r, ok := s.inf.ExpirationReader()
	if !ok {
		return iqkvs.ExpirationInfo{}, s.unsupported(iqkvs.OpExpiration)
	}
	if ctx == nil {
		return iqkvs.ExpirationInfo{}, s.refuseRead(ctx, iqkvs.OpExpiration, key)
	}
	spanCtx, end := s.begin(ctx, iqkvs.OpExpiration)
	start := s.now()
	info, err := r.Expiration(spanCtx, key)
	if end != nil {
		end(err)
	}
	s.read(ctx, iqkvs.OpExpiration, key, start, err, info.State != iqkvs.ExpirationMissing, 0)
	return info, err
}

// Increment adds delta to the counter under key.
func (s *Store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	c, ok := s.inf.Counter()
	if !ok {
		return 0, s.unsupported(iqkvs.OpIncrement)
	}
	if ctx == nil {
		return 0, s.refuseWrite(ctx, iqkvs.OpIncrement, key, 0)
	}
	spanCtx, end := s.begin(ctx, iqkvs.OpIncrement)
	start := s.now()
	next, err := c.Increment(spanCtx, key, delta, ttl)
	if end != nil {
		end(err)
	}
	s.wrote(ctx, iqkvs.OpIncrement, key, start, err, 0)
	return next, err
}

// Swap replaces the value under key and returns the previous one.
func (s *Store) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	sw, ok := s.inf.Swapper()
	if !ok {
		return nil, false, s.unsupported(iqkvs.OpSwap)
	}
	if ctx == nil {
		return nil, false, s.refuseWrite(ctx, iqkvs.OpSwap, key, len(value))
	}
	spanCtx, end := s.begin(ctx, iqkvs.OpSwap)
	start := s.now()
	prev, found, err := sw.Swap(spanCtx, key, value, o)
	if end != nil {
		end(err)
	}
	s.wrote(ctx, iqkvs.OpSwap, key, start, err, len(value))
	return prev, found, err
}

// Create stores value under key only if it is absent.
func (s *Store) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	w, ok := s.inf.ConditionalWriter()
	if !ok {
		return false, s.unsupported(iqkvs.OpCreate)
	}
	if ctx == nil {
		return false, s.refuseWrite(ctx, iqkvs.OpCreate, key, len(value))
	}
	spanCtx, end := s.begin(ctx, iqkvs.OpCreate)
	start := s.now()
	created, err := w.Create(spanCtx, key, value, o)
	if end != nil {
		end(err)
	}
	s.wrote(ctx, iqkvs.OpCreate, key, start, err, len(value))
	return created, err
}

// Replace stores value under key only if it is present.
func (s *Store) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	w, ok := s.inf.ConditionalWriter()
	if !ok {
		return false, s.unsupported(iqkvs.OpReplace)
	}
	if ctx == nil {
		return false, s.refuseWrite(ctx, iqkvs.OpReplace, key, len(value))
	}
	spanCtx, end := s.begin(ctx, iqkvs.OpReplace)
	start := s.now()
	replaced, err := w.Replace(spanCtx, key, value, o)
	if end != nil {
		end(err)
	}
	s.wrote(ctx, iqkvs.OpReplace, key, start, err, len(value))
	return replaced, err
}

// GetVersioned returns the value under key with its version.
func (s *Store) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	r, ok := s.inf.VersionedReader()
	if !ok {
		return iqkvs.VersionedValue{}, false, s.unsupported(iqkvs.OpGet)
	}
	if ctx == nil {
		return iqkvs.VersionedValue{}, false, s.refuseRead(ctx, iqkvs.OpGet, key)
	}
	spanCtx, end := s.begin(ctx, iqkvs.OpGet)
	start := s.now()
	value, found, err := r.GetVersioned(spanCtx, key)
	if end != nil {
		end(err)
	}
	s.read(ctx, iqkvs.OpGet, key, start, err, found, len(value.Value))
	return value, found, err
}

// Revision returns the numeric version of key.
func (s *Store) Revision(ctx context.Context, key string) (uint64, bool, error) {
	r, ok := s.inf.NumericVersion()
	if !ok {
		return 0, false, s.unsupported(iqkvs.OpGet)
	}
	if ctx == nil {
		return 0, false, s.refuseRead(ctx, iqkvs.OpGet, key)
	}
	spanCtx, end := s.begin(ctx, iqkvs.OpGet)
	start := s.now()
	revision, found, err := r.Revision(spanCtx, key)
	if end != nil {
		end(err)
	}
	s.read(ctx, iqkvs.OpGet, key, start, err, found, 0)
	return revision, found, err
}

// CompareAndSwap replaces the value under key if its version still matches.
func (s *Store) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version,
	replacement []byte, o iqkvs.WriteOptions,
) (bool, iqkvs.Version, error) {
	c, ok := s.inf.CompareAndSwapper()
	if !ok {
		return false, iqkvs.Version{}, s.unsupported(iqkvs.OpCompareAndSwap)
	}
	if ctx == nil {
		return false, iqkvs.Version{}, s.refuseWrite(ctx, iqkvs.OpCompareAndSwap, key, len(replacement))
	}
	spanCtx, end := s.begin(ctx, iqkvs.OpCompareAndSwap)
	start := s.now()
	swapped, next, err := c.CompareAndSwap(spanCtx, key, expected, replacement, o)
	if end != nil {
		end(err)
	}
	s.wrote(ctx, iqkvs.OpCompareAndSwap, key, start, err, len(replacement))
	return swapped, next, err
}

// CompareAndDelete removes key if its version still matches.
func (s *Store) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	c, ok := s.inf.CompareAndSwapper()
	if !ok {
		return false, s.unsupported(iqkvs.OpCompareAndDelete)
	}
	if ctx == nil {
		return false, s.refuseWrite(ctx, iqkvs.OpCompareAndDelete, key, 0)
	}
	spanCtx, end := s.begin(ctx, iqkvs.OpCompareAndDelete)
	start := s.now()
	deleted, err := c.CompareAndDelete(spanCtx, key, expected)
	if end != nil {
		end(err)
	}
	s.wrote(ctx, iqkvs.OpCompareAndDelete, key, start, err, 0)
	return deleted, err
}

// CompareAndSwapValue replaces the value under key if it still equals old.
func (s *Store) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte,
	o iqkvs.WriteOptions,
) (bool, error) {
	c, ok := s.inf.ValueCompareAndSwapper()
	if !ok {
		return false, s.unsupported(iqkvs.OpCompareAndSwap)
	}
	if ctx == nil {
		return false, s.refuseWrite(ctx, iqkvs.OpCompareAndSwap, key, len(replacement))
	}
	spanCtx, end := s.begin(ctx, iqkvs.OpCompareAndSwap)
	start := s.now()
	swapped, err := c.CompareAndSwapValue(spanCtx, key, old, replacement, o)
	if end != nil {
		end(err)
	}
	s.wrote(ctx, iqkvs.OpCompareAndSwap, key, start, err, len(replacement))
	return swapped, err
}

// GetMany reads several keys.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	br, ok := s.inf.BatchReader()
	if !ok {
		return dst, s.unsupported(iqkvs.OpGetMany)
	}
	if ctx == nil {
		return dst, s.refuseBatch(ctx, iqkvs.OpGetMany, len(keys), 0)
	}
	given := len(dst)
	spanCtx, end := s.begin(ctx, iqkvs.OpGetMany)
	start := s.now()
	out, err := br.GetMany(spanCtx, keys, dst)
	if end != nil {
		end(err)
	}
	bytes := 0
	failures := 0
	for _, r := range out[min(given, len(out)):] {
		bytes += len(r.Value)
		if r.Err != nil {
			failures++
		}
	}
	s.batch(ctx, iqkvs.OpGetMany, start, err, len(keys), 0, bytes, failures)
	return out, err
}

// SetMany writes several keys.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	bw, ok := s.inf.BatchWriter()
	if !ok {
		return s.unsupported(iqkvs.OpSetMany)
	}
	bytes := 0
	for _, item := range items {
		bytes += len(item.Value)
	}
	if ctx == nil {
		return s.refuseBatch(ctx, iqkvs.OpSetMany, len(items), bytes)
	}
	spanCtx, end := s.begin(ctx, iqkvs.OpSetMany)
	start := s.now()
	err := bw.SetMany(spanCtx, items)
	if end != nil {
		end(err)
	}
	s.batch(ctx, iqkvs.OpSetMany, start, err, len(items), bytes, 0, 0)
	return err
}

// DeleteMany removes several keys.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	bw, ok := s.inf.BatchWriter()
	if !ok {
		return s.unsupported(iqkvs.OpDeleteMany)
	}
	if ctx == nil {
		return s.refuseBatch(ctx, iqkvs.OpDeleteMany, len(keys), 0)
	}
	spanCtx, end := s.begin(ctx, iqkvs.OpDeleteMany)
	start := s.now()
	err := bw.DeleteMany(spanCtx, keys)
	if end != nil {
		end(err)
	}
	s.batch(ctx, iqkvs.OpDeleteMany, start, err, len(keys), 0, 0, 0)
	return err
}

// AtomicSetMany writes several keys as one indivisible operation.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	ab, ok := s.inf.AtomicBatcher()
	if !ok {
		return s.unsupported(iqkvs.OpSetMany)
	}
	bytes := 0
	for _, item := range items {
		bytes += len(item.Value)
	}
	if ctx == nil {
		return s.refuseBatch(ctx, iqkvs.OpSetMany, len(items), bytes)
	}
	spanCtx, end := s.begin(ctx, iqkvs.OpSetMany)
	start := s.now()
	err := ab.AtomicSetMany(spanCtx, items)
	if end != nil {
		end(err)
	}
	s.batch(ctx, iqkvs.OpSetMany, start, err, len(items), bytes, 0, 0)
	return err
}

// AtomicDeleteMany removes several keys as one indivisible operation.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	ab, ok := s.inf.AtomicBatcher()
	if !ok {
		return s.unsupported(iqkvs.OpDeleteMany)
	}
	if ctx == nil {
		return s.refuseBatch(ctx, iqkvs.OpDeleteMany, len(keys), 0)
	}
	spanCtx, end := s.begin(ctx, iqkvs.OpDeleteMany)
	start := s.now()
	err := ab.AtomicDeleteMany(spanCtx, keys)
	if end != nil {
		end(err)
	}
	s.batch(ctx, iqkvs.OpDeleteMany, start, err, len(keys), 0, 0, 0)
	return err
}

// Scan yields entries matching o.
//
// The span covers the whole enumeration and the event is reported when it ends,
// which is what a caller means by how long a scan took. The entries are counted
// as they pass, so a scan that yielded nothing and a scan that was abandoned
// after one entry are different numbers rather than the same one.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iqkvs.PairVisitor[iqkvs.ScanEntry, error] {
	sc, ok := iqkvs.ScannerOf(s.inf)
	if !ok {
		return iqkvs.ScanError(s.unsupported(iqkvs.OpScan))
	}
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		if ctx == nil {
			err := s.nilContext(iqkvs.OpScan)
			start := s.now()
			yield(iqkvs.ScanEntry{}, err)
			s.batch(ctx, iqkvs.OpScan, start, err, 0, 0, 0, 0)
			return
		}
		spanCtx, end := s.begin(ctx, iqkvs.OpScan)
		start := s.now()
		var failure error
		entries, bytes := 0, 0

		advance, finish := sequtil.Pull2(sc.Scan(spanCtx, o))
		defer finish()
		for {
			entry, err, available := advance()
			if !available {
				break
			}

			switch {
			case err != nil:
				failure = err
			default:
				entries++
				bytes += len(entry.Value)
			}
			if !yield(entry, err) {
				break
			}

		}
		finish()

		if end != nil {
			end(failure)
		}
		s.batch(ctx, iqkvs.OpScan, start, failure, entries, 0, bytes, 0)
	}
}

// Keys yields the keys matching o.
func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iqkvs.PairVisitor[string, error] {
	sc, ok := iqkvs.ScannerOf(s.inf)
	if !ok {
		return iqkvs.KeyScanError(s.unsupported(iqkvs.OpScan))
	}
	return func(yield func(string, error) bool) {
		if ctx == nil {
			err := s.nilContext(iqkvs.OpScan)
			start := s.now()
			yield("", err)
			s.batch(ctx, iqkvs.OpScan, start, err, 0, 0, 0, 0)
			return
		}
		spanCtx, end := s.begin(ctx, iqkvs.OpScan)
		start := s.now()
		var failure error
		entries := 0

		advance2, finish2 := sequtil.Pull2(sc.Keys(spanCtx, o))
		defer finish2()
		for {
			key, err, available2 := advance2()
			if !available2 {
				break
			}

			switch {
			case err != nil:
				failure = err
			default:
				entries++
			}
			if !yield(key, err) {
				break
			}

		}
		finish2()

		if end != nil {
			end(failure)
		}
		s.batch(ctx, iqkvs.OpScan, start, failure, entries, 0, 0, 0)
	}
}

// NewIterator returns a pull-style enumeration.
//
// What is reported is the cost of opening it. What the enumeration then costs
// belongs to the iterator, which this wrapper does not follow: an iterator's
// lifetime is the caller's and a wrapper that held one to report on it would
// outlive the call that made it.
func (s *Store) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	is, ok := s.inf.IteratorScanner()
	if !ok {
		return nil, s.unsupported(iqkvs.OpScan)
	}
	if ctx == nil {
		return nil, s.refuseBatch(ctx, iqkvs.OpScan, 0, 0)
	}
	spanCtx, end := s.begin(ctx, iqkvs.OpScan)
	start := s.now()
	it, err := is.NewIterator(spanCtx, o)
	if end != nil {
		end(err)
	}
	s.batch(ctx, iqkvs.OpScan, start, err, 0, 0, 0, 0)
	return it, err
}

// Watch yields the store's events.
//
// The span covers the subscription and the event is reported when it ends,
// because a watch is a call that lasts as long as the caller wants it to and a
// duration measured at its start would be zero for all of them.
func (s *Store) Watch(ctx context.Context, o iqkvs.WatchOptions) iqkvs.PairVisitor[iqkvs.Event, error] {
	w, ok := s.inf.Watcher()
	if !ok {
		err := s.unsupported(iqkvs.OpWatch)
		return func(yield func(iqkvs.Event, error) bool) { yield(iqkvs.Event{}, err) }
	}
	return func(yield func(iqkvs.Event, error) bool) {
		if ctx == nil {
			err := s.nilContext(iqkvs.OpWatch)
			start := s.now()
			yield(iqkvs.Event{}, err)
			s.batch(ctx, iqkvs.OpWatch, start, err, 0, 0, 0, 0)
			return
		}
		spanCtx, end := s.begin(ctx, iqkvs.OpWatch)
		start := s.now()
		var failure error
		delivered := 0

		advance3, finish3 := sequtil.Pull2(w.Watch(spanCtx, o))
		defer finish3()
		for {
			event, err, available3 := advance3()
			if !available3 {
				break
			}

			switch {
			case err != nil:
				failure = err
			default:
				delivered++
			}
			if !yield(event, err) {
				break
			}

		}
		finish3()

		if end != nil {
			end(failure)
		}
		s.batch(ctx, iqkvs.OpWatch, start, failure, delivered, 0, 0, 0)
	}
}

// DeletePrefix removes every key beginning with prefix.
func (s *Store) DeletePrefix(ctx context.Context, prefix string) error {
	p, ok := s.inf.PrefixDeleter()
	if !ok {
		return s.unsupported(iqkvs.OpDelete)
	}
	if ctx == nil {
		return s.refuseBatch(ctx, iqkvs.OpDelete, 0, 0)
	}
	spanCtx, end := s.begin(ctx, iqkvs.OpDelete)
	start := s.now()
	err := p.DeletePrefix(spanCtx, prefix)
	if end != nil {
		end(err)
	}
	s.batch(ctx, iqkvs.OpDelete, start, err, 0, 0, 0, 0)
	return err
}

// LenPrefix returns the number of entries under prefix.
func (s *Store) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	p, ok := s.inf.PrefixCounter()
	if !ok {
		return -1, s.unsupported(iqkvs.OpLen)
	}
	if ctx == nil {
		return -1, s.refuseBatch(ctx, iqkvs.OpLen, 0, 0)
	}
	start := s.now()
	n, err := p.LenPrefix(ctx, prefix)
	s.batch(ctx, iqkvs.OpLen, start, err, 0, 0, 0, 0)
	return n, err
}

// Len returns the number of entries.
func (s *Store) Len(ctx context.Context) (int64, error) {
	z, ok := s.inf.Sizer()
	if !ok {
		return -1, s.unsupported(iqkvs.OpLen)
	}
	if ctx == nil {
		return -1, s.refuseBatch(ctx, iqkvs.OpLen, 0, 0)
	}
	start := s.now()
	n, err := z.Len(ctx)
	s.batch(ctx, iqkvs.OpLen, start, err, 0, 0, 0, 0)
	return n, err
}

// Bytes returns the size in bytes.
func (s *Store) Bytes(ctx context.Context) (int64, error) {
	z, ok := s.inf.Sizer()
	if !ok {
		return -1, s.unsupported(iqkvs.OpBytes)
	}
	if ctx == nil {
		return -1, s.refuseBatch(ctx, iqkvs.OpBytes, 0, 0)
	}
	start := s.now()
	n, err := z.Bytes(ctx)
	s.batch(ctx, iqkvs.OpBytes, start, err, 0, 0, 0, 0)
	return n, err
}

// Clear empties the store.
func (s *Store) Clear(ctx context.Context) error {
	c, ok := s.inf.Clearer()
	if !ok {
		return s.unsupported(iqkvs.OpClear)
	}
	if ctx == nil {
		return s.refuseBatch(ctx, iqkvs.OpClear, 0, 0)
	}
	start := s.now()
	err := c.Clear(ctx)
	s.batch(ctx, iqkvs.OpClear, start, err, 0, 0, 0, 0)
	return err
}

// Flush pushes buffered writes to the backend.
func (s *Store) Flush(ctx context.Context) error {
	f, ok := s.inf.Flusher()
	if !ok {
		return s.unsupported(iqkvs.OpFlush)
	}
	if ctx == nil {
		return s.refuseBatch(ctx, iqkvs.OpFlush, 0, 0)
	}
	start := s.now()
	err := f.Flush(ctx)
	s.batch(ctx, iqkvs.OpFlush, start, err, 0, 0, 0, 0)
	return err
}

// Ping reports whether the store responds.
func (s *Store) Ping(ctx context.Context) error {
	p, ok := s.inf.Pinger()
	if !ok {
		return nil
	}
	if ctx == nil {
		return s.refuseBatch(ctx, iqkvs.OpPing, 0, 0)
	}
	start := s.now()
	err := p.Ping(ctx)
	s.batch(ctx, iqkvs.OpPing, start, err, 0, 0, 0, 0)
	return err
}

// Stats returns the store's own counters.
//
// Forwarded and not counted: these are the store's numbers rather than this
// wrapper's traffic, and a recorder that wants them has [Gatherer].
func (s *Store) Stats() iqkvs.Stats {
	st, ok := s.inf.Statser()
	if !ok {
		return iqkvs.Stats{}
	}
	return st.Stats()
}

// Txn runs fn as one transaction.
func (s *Store) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error {
	t, ok := s.inf.Transactor()
	if !ok {
		return s.unsupported(iqkvs.OpTxn)
	}
	if ctx == nil {
		return s.refuseBatch(ctx, iqkvs.OpTxn, 0, 0)
	}
	start := s.now()
	err := t.Txn(ctx, fn)
	s.batch(ctx, iqkvs.OpTxn, start, err, 0, 0, 0, 0)
	return err
}

// SaveImage writes the contents out.
func (s *Store) SaveImage(ctx context.Context, w io.Writer) error {
	i, ok := s.inf.Imager()
	if !ok {
		return s.unsupported(iqkvs.OpSaveImage)
	}
	if ctx == nil {
		return s.refuseBatch(ctx, iqkvs.OpSaveImage, 0, 0)
	}
	start := s.now()
	err := i.SaveImage(ctx, w)
	s.batch(ctx, iqkvs.OpSaveImage, start, err, 0, 0, 0, 0)
	return err
}

// LoadImage reads contents back in.
func (s *Store) LoadImage(ctx context.Context, r io.Reader) error {
	i, ok := s.inf.Imager()
	if !ok {
		return s.unsupported(iqkvs.OpLoadImage)
	}
	if ctx == nil {
		return s.refuseBatch(ctx, iqkvs.OpLoadImage, 0, 0)
	}
	start := s.now()
	err := i.LoadImage(ctx, r)
	s.batch(ctx, iqkvs.OpLoadImage, start, err, 0, 0, 0, 0)
	return err
}
