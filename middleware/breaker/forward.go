package breaker

import (
	"context"
	"io"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sequtil"
)

// This file forwards every operation but Stats through the state machine.
//
// Every optional interface the store underneath offers is implemented, because
// the rebuilt descriptor keeps its capabilities: refusing a call while the
// breaker is open neither adds an operation nor takes one away, and a
// capability advertised with no method behind it is the dishonesty the
// descriptor exists to prevent.
//
// The shape repeats: take the interface from the inner store's feature set,
// refuse if it is not there, then call through [Store.run] with the operation a
// refusal will be reported under. A call that is never the probe goes through
// [Store.admit] instead, and a batch through [Store.batch], which does either.
// The repetition is deliberate. A generic helper would have to name the
// results, and the results differ in every method.
//
// Everything but Stats is guarded, including the reads. A breaker exists to
// stop calling a backend that is not answering, and a read reaches the same
// backend as a write.

// Get returns the value stored under key.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	var value []byte
	var found bool
	err := s.run(ctx, iqkvs.OpGet, func() error {
		var err error
		value, found, err = s.inner.Get(ctx, key)
		return err
	})
	return value, found, err
}

// Set stores value under key.
func (s *Store) Set(ctx context.Context, key string, value []byte) error {
	return s.run(ctx, iqkvs.OpSet, func() error { return s.inner.Set(ctx, key, value) })
}

// Delete removes key.
func (s *Store) Delete(ctx context.Context, key string) error {
	return s.run(ctx, iqkvs.OpDelete, func() error { return s.inner.Delete(ctx, key) })
}

// GetString returns the value under key as a string.
func (s *Store) GetString(ctx context.Context, key string) (string, bool, error) {
	r, ok := s.innerFeatures.ImmutableReader()
	if !ok {
		return "", false, s.unsupported(iqkvs.OpGet)
	}
	var value string
	var found bool
	err := s.run(ctx, iqkvs.OpGet, func() error {
		var err error
		value, found, err = r.GetString(ctx, key)
		return err
	})
	return value, found, err
}

// Append appends the value under key to dst.
func (s *Store) Append(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	r, ok := s.innerFeatures.AppendReader()
	if !ok {
		return dst, false, s.unsupported(iqkvs.OpGet)
	}
	// The destination is reset to what the caller passed before each attempt,
	// because an attempt that appended part of a value before failing would
	// otherwise leave that part in front of the next attempt's.
	given := len(dst)
	var found bool
	err := s.run(ctx, iqkvs.OpGet, func() error {
		var err error
		dst, found, err = r.Append(ctx, key, dst[:given])
		return err
	})
	return dst, found, err
}

// SetString stores a string under key.
func (s *Store) SetString(ctx context.Context, key, value string) error {
	w, ok := s.innerFeatures.StringWriter()
	if !ok {
		return s.unsupported(iqkvs.OpSet)
	}
	return s.run(ctx, iqkvs.OpSet, func() error { return w.SetString(ctx, key, value) })
}

// View calls fn with the value under key.
func (s *Store) View(ctx context.Context, key string, fn func([]byte) error) (bool, error) {
	v, ok := s.innerFeatures.Viewer()
	if !ok {
		return false, s.unsupported(iqkvs.OpGet)
	}
	var found bool
	err := s.run(ctx, iqkvs.OpGet, func() error {
		var err error
		found, err = v.View(ctx, key, fn)
		return err
	})
	return found, err
}

// Exists reports whether key is present.
func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	e, ok := s.innerFeatures.Exister()
	if !ok {
		return false, s.unsupported(iqkvs.OpExists)
	}
	var found bool
	err := s.run(ctx, iqkvs.OpExists, func() error {
		var err error
		found, err = e.Exists(ctx, key)
		return err
	})
	return found, err
}

// SetTTL stores value under key with an expiry.
func (s *Store) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	w, ok := s.innerFeatures.TTLWriter()
	if !ok {
		return s.unsupported(iqkvs.OpSet)
	}
	return s.run(ctx, iqkvs.OpSet, func() error { return w.SetTTL(ctx, key, value, ttl) })
}

// Touch resets the expiry of key.
func (s *Store) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	x, ok := s.innerFeatures.Toucher()
	if !ok {
		return false, s.unsupported(iqkvs.OpTouch)
	}
	var found bool
	err := s.run(ctx, iqkvs.OpTouch, func() error {
		var err error
		found, err = x.Touch(ctx, key, ttl)
		return err
	})
	return found, err
}

// Persist removes the expiry of key.
func (s *Store) Persist(ctx context.Context, key string) (bool, error) {
	p, ok := s.innerFeatures.Persister()
	if !ok {
		return false, s.unsupported(iqkvs.OpPersist)
	}
	var found bool
	err := s.run(ctx, iqkvs.OpPersist, func() error {
		var err error
		found, err = p.Persist(ctx, key)
		return err
	})
	return found, err
}

// GetAndTouch returns the value under key and resets its expiry.
func (s *Store) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	g, ok := s.innerFeatures.GetToucher()
	if !ok {
		return nil, false, s.unsupported(iqkvs.OpGetAndTouch)
	}
	var value []byte
	var found bool
	err := s.run(ctx, iqkvs.OpGetAndTouch, func() error {
		var err error
		value, found, err = g.GetAndTouch(ctx, key, ttl)
		return err
	})
	return value, found, err
}

// Expiration reports when key expires.
func (s *Store) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	e, ok := s.innerFeatures.ExpirationReader()
	if !ok {
		return iqkvs.ExpirationInfo{}, s.unsupported(iqkvs.OpExpiration)
	}
	var info iqkvs.ExpirationInfo
	err := s.run(ctx, iqkvs.OpExpiration, func() error {
		var err error
		info, err = e.Expiration(ctx, key)
		return err
	})
	return info, err
}

// Create stores value under key only if key is absent.
func (s *Store) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	c, ok := s.innerFeatures.ConditionalWriter()
	if !ok {
		return false, s.unsupported(iqkvs.OpCreate)
	}
	var created bool
	err := s.run(ctx, iqkvs.OpCreate, func() error {
		var err error
		created, err = c.Create(ctx, key, value, o)
		return err
	})
	return created, err
}

// Replace stores value under key only if key is present.
func (s *Store) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	c, ok := s.innerFeatures.ConditionalWriter()
	if !ok {
		return false, s.unsupported(iqkvs.OpReplace)
	}
	var replaced bool
	err := s.run(ctx, iqkvs.OpReplace, func() error {
		var err error
		replaced, err = c.Replace(ctx, key, value, o)
		return err
	})
	return replaced, err
}

// GetVersioned returns the value under key with its version.
func (s *Store) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	v, ok := s.innerFeatures.VersionedReader()
	if !ok {
		return iqkvs.VersionedValue{}, false, s.unsupported(iqkvs.OpGet)
	}
	var value iqkvs.VersionedValue
	var found bool
	err := s.run(ctx, iqkvs.OpGet, func() error {
		var err error
		value, found, err = v.GetVersioned(ctx, key)
		return err
	})
	return value, found, err
}

// Revision returns the numeric revision of key.
func (s *Store) Revision(ctx context.Context, key string) (uint64, bool, error) {
	n, ok := s.innerFeatures.NumericVersion()
	if !ok {
		return 0, false, s.unsupported(iqkvs.OpGet)
	}
	var rev uint64
	var found bool
	err := s.run(ctx, iqkvs.OpGet, func() error {
		var err error
		rev, found, err = n.Revision(ctx, key)
		return err
	})
	return rev, found, err
}

// CompareAndSwap replaces the value under key if its version is unchanged.
func (s *Store) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version,
	replacement []byte, o iqkvs.WriteOptions,
) (bool, iqkvs.Version, error) {
	c, ok := s.innerFeatures.CompareAndSwapper()
	if !ok {
		return false, iqkvs.Version{}, s.unsupported(iqkvs.OpCompareAndSwap)
	}
	var swapped bool
	var version iqkvs.Version
	err := s.run(ctx, iqkvs.OpCompareAndSwap, func() error {
		var err error
		swapped, version, err = c.CompareAndSwap(ctx, key, expected, replacement, o)
		return err
	})
	return swapped, version, err
}

// CompareAndDelete removes key if its version is unchanged.
func (s *Store) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	c, ok := s.innerFeatures.CompareAndSwapper()
	if !ok {
		return false, s.unsupported(iqkvs.OpCompareAndDelete)
	}
	var deleted bool
	err := s.run(ctx, iqkvs.OpCompareAndDelete, func() error {
		var err error
		deleted, err = c.CompareAndDelete(ctx, key, expected)
		return err
	})
	return deleted, err
}

// CompareAndSwapValue replaces the value under key if it equals old.
func (s *Store) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte,
	o iqkvs.WriteOptions,
) (bool, error) {
	c, ok := s.innerFeatures.ValueCompareAndSwapper()
	if !ok {
		return false, s.unsupported(iqkvs.OpCompareAndSwap)
	}
	var swapped bool
	err := s.run(ctx, iqkvs.OpCompareAndSwap, func() error {
		var err error
		swapped, err = c.CompareAndSwapValue(ctx, key, old, replacement, o)
		return err
	})
	return swapped, err
}

// Increment adds delta to the value under key.
func (s *Store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	c, ok := s.innerFeatures.Counter()
	if !ok {
		return 0, s.unsupported(iqkvs.OpIncrement)
	}
	var value int64
	err := s.run(ctx, iqkvs.OpIncrement, func() error {
		var err error
		value, err = c.Increment(ctx, key, delta, ttl)
		return err
	})
	return value, err
}

// Swap stores value under key and returns the previous value.
func (s *Store) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	sw, ok := s.innerFeatures.Swapper()
	if !ok {
		return nil, false, s.unsupported(iqkvs.OpSwap)
	}
	var previous []byte
	var found bool
	err := s.run(ctx, iqkvs.OpSwap, func() error {
		var err error
		previous, found, err = sw.Swap(ctx, key, value, o)
		return err
	})
	return previous, found, err
}

// GetMany reads several keys.
//
// An empty batch may be answered locally and therefore cannot establish
// backend health. It must not serve as the recovery probe.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	br, ok := s.innerFeatures.BatchReader()
	if !ok {
		return dst, s.unsupported(iqkvs.OpGetMany)
	}
	// As for Append: each attempt starts from the slice the caller passed, so
	// a failed attempt's partial results are not in front of the next one's.
	given := len(dst)
	err := s.batch(ctx, iqkvs.OpGetMany, len(keys), func() error {
		var err error
		dst, err = br.GetMany(ctx, keys, dst[:given])
		return err
	})
	return dst, err
}

// SetMany writes several keys.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	bw, ok := s.innerFeatures.BatchWriter()
	if !ok {
		return s.unsupported(iqkvs.OpSetMany)
	}
	return s.batch(ctx, iqkvs.OpSetMany, len(items), func() error { return bw.SetMany(ctx, items) })
}

// DeleteMany removes several keys.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	bw, ok := s.innerFeatures.BatchWriter()
	if !ok {
		return s.unsupported(iqkvs.OpDeleteMany)
	}
	return s.batch(ctx, iqkvs.OpDeleteMany, len(keys), func() error { return bw.DeleteMany(ctx, keys) })
}

// AtomicSetMany writes several keys as one indivisible operation.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	ab, ok := s.innerFeatures.AtomicBatcher()
	if !ok {
		return s.unsupported(iqkvs.OpSetMany)
	}
	return s.batch(ctx, iqkvs.OpSetMany, len(items), func() error { return ab.AtomicSetMany(ctx, items) })
}

// AtomicDeleteMany removes several keys as one indivisible operation.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	ab, ok := s.innerFeatures.AtomicBatcher()
	if !ok {
		return s.unsupported(iqkvs.OpDeleteMany)
	}
	return s.batch(ctx, iqkvs.OpDeleteMany, len(keys), func() error { return ab.AtomicDeleteMany(ctx, keys) })
}

// Scan yields entries matching o.
//
// A Scan called while the breaker is open is refused, like the other calls
// [Open] refuses; the decision is made when Scan is called, so a sequence it
// returned before the breaker opened is not refused when it is ranged. A Scan
// is never the probe: a probe has to be one call with one answer, and a
// sequence has neither, so a scan called while the cooldown has just expired
// does not close the breaker, and a failure it yields before a probe has
// closed the breaker does not reopen it. The first failure it yields is judged
// as a failed call's is, when it is yielded and before the caller sees it: it
// is counted if the breaker is closed then, unless the context is nil or has
// ended by then or the failure is of a kind that does not count. That is what
// lets a backend that is failing every scan open the breaker at all. The
// failures after the first are not counted. The first used to be judged when
// the walk ended, so a caller who cancelled its context on seeing it kept it
// from being counted.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iqkvs.PairVisitor[iqkvs.ScanEntry, error] {
	sc, ok := iqkvs.ScannerOf(s.innerFeatures)
	if !ok {
		return iqkvs.ScanError(s.unsupported(iqkvs.OpScan))
	}
	if err := s.admit(ctx, iqkvs.OpScan); err != nil {
		return iqkvs.ScanError(err)
	}
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		var failure error

		advance, finish := sequtil.Pull2(sc.Scan(ctx, o))
		defer finish()
		for {
			entry, err, available := advance()
			if !available {
				break
			}

			if err != nil && failure == nil {
				failure = err
				s.observe(ctx, err)
			}
			if !yield(entry, err) {
				break
			}

		}
		finish(

		// Keys yields the keys matching o, on the terms [Store.Scan] states.
		)

	}
}

func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iqkvs.PairVisitor[string, error] {
	sc, ok := iqkvs.ScannerOf(s.innerFeatures)
	if !ok {
		return iqkvs.KeyScanError(s.unsupported(iqkvs.OpScan))
	}
	if err := s.admit(ctx, iqkvs.OpScan); err != nil {
		return iqkvs.KeyScanError(err)
	}
	return func(yield func(string, error) bool) {
		var failure error

		advance2, finish2 := sequtil.Pull2(sc.Keys(ctx, o))
		defer finish2()
		for {
			key, err, available2 := advance2()
			if !available2 {
				break
			}

			if err != nil && failure == nil {
				failure = err
				s.observe(ctx, err)
			}
			if !yield(key, err) {
				break
			}

		}
		finish2(

		// NewIterator returns a pull-style enumeration.
		//
		// Iterator construction may perform only local validation, so it cannot
		// establish backend health and must not serve as the recovery probe.
		// Once constructed, advancing the underlying iterator is outside this gate.

		)

	}
}

func (s *Store) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	is, ok := s.innerFeatures.IteratorScanner()
	if !ok {
		return nil, s.unsupported(iqkvs.OpScan)
	}
	if err := s.admit(ctx, iqkvs.OpScan); err != nil {
		return nil, err
	}
	it, err := is.NewIterator(ctx, o)
	s.observe(ctx, err)
	return it, err
}

// Watch yields events matching o.
//
// A Watch called while the breaker is open is refused, like the other calls
// [Open] refuses, and the decision is made when Watch is called. A watch it
// let through is not interrupted by the breaker opening afterwards, because a
// caller watching a backend that has gone quiet is watching for it coming
// back.
func (s *Store) Watch(ctx context.Context, o iqkvs.WatchOptions) iqkvs.PairVisitor[iqkvs.Event, error] {
	w, ok := s.innerFeatures.Watcher()
	if !ok {
		err := s.unsupported(iqkvs.OpWatch)
		return func(yield func(iqkvs.Event, error) bool) { yield(iqkvs.Event{}, err) }
	}
	if err := s.admit(ctx, iqkvs.OpWatch); err != nil {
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
	return s.run(ctx, iqkvs.OpDelete, func() error { return p.DeletePrefix(ctx, prefix) })
}

// LenPrefix counts the keys beginning with prefix.
func (s *Store) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	p, ok := s.innerFeatures.PrefixCounter()
	if !ok {
		return -1, s.unsupported(iqkvs.OpLen)
	}
	var n int64
	err := s.run(ctx, iqkvs.OpLen, func() error {
		var err error
		n, err = p.LenPrefix(ctx, prefix)
		return err
	})
	return n, err
}

// Len returns the number of entries.
func (s *Store) Len(ctx context.Context) (int64, error) {
	sz, ok := s.innerFeatures.Sizer()
	if !ok {
		return -1, s.unsupported(iqkvs.OpLen)
	}
	var n int64
	err := s.run(ctx, iqkvs.OpLen, func() error {
		var err error
		n, err = sz.Len(ctx)
		return err
	})
	return n, err
}

// Bytes returns the size of the stored data.
func (s *Store) Bytes(ctx context.Context) (int64, error) {
	sz, ok := s.innerFeatures.Sizer()
	if !ok {
		return -1, s.unsupported(iqkvs.OpBytes)
	}
	var n int64
	err := s.run(ctx, iqkvs.OpBytes, func() error {
		var err error
		n, err = sz.Bytes(ctx)
		return err
	})
	return n, err
}

// Clear removes everything in the store's scope.
func (s *Store) Clear(ctx context.Context) error {
	c, ok := s.innerFeatures.Clearer()
	if !ok {
		return s.unsupported(iqkvs.OpClear)
	}
	return s.run(ctx, iqkvs.OpClear, func() error { return c.Clear(ctx) })
}

// Flush forces buffered writes to the declared durability.
func (s *Store) Flush(ctx context.Context) error {
	f, ok := s.innerFeatures.Flusher()
	if !ok {
		return s.unsupported(iqkvs.OpFlush)
	}
	return s.run(ctx, iqkvs.OpFlush, func() error { return f.Flush(ctx) })
}

// Ping reports whether the backend responds.
func (s *Store) Ping(ctx context.Context) error {
	p, ok := s.innerFeatures.Pinger()
	if !ok {
		return nil
	}
	return s.run(ctx, iqkvs.OpPing, func() error { return p.Ping(ctx) })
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
func (s *Store) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error {
	tr, ok := s.innerFeatures.Transactor()
	if !ok {
		return s.unsupported(iqkvs.OpTxn)
	}
	return s.run(ctx, iqkvs.OpTxn, func() error { return tr.Txn(ctx, fn) })
}

// SaveImage writes the store's contents.
func (s *Store) SaveImage(ctx context.Context, w io.Writer) error {
	im, ok := s.innerFeatures.Imager()
	if !ok {
		return s.unsupported(iqkvs.OpSaveImage)
	}
	return s.run(ctx, iqkvs.OpSaveImage, func() error { return im.SaveImage(ctx, w) })
}

// LoadImage replaces the store's contents.
func (s *Store) LoadImage(ctx context.Context, r io.Reader) error {
	im, ok := s.innerFeatures.Imager()
	if !ok {
		return s.unsupported(iqkvs.OpLoadImage)
	}
	return s.run(ctx, iqkvs.OpLoadImage, func() error { return im.LoadImage(ctx, r) })
}
