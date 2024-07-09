package retry

import (
	"context"
	"io"
	"time"

	"github.com/iqhive/iqkvs"
)

// This file forwards every operation, retrying the ones the gate in rules.go
// permits and passing the rest through unchanged.
//
// Every optional interface the store underneath offers is implemented, because
// the rebuilt descriptor keeps its capabilities: retrying neither adds an
// operation nor takes one away, and a capability advertised with no method
// behind it is the dishonesty the descriptor exists to prevent.
//
// The shape repeats: take the interface from the inner store's feature set,
// refuse if it is not there, then call through [Store.run] with the operation
// the failure will be reported under. The repetition is deliberate. A generic
// helper would have to name the results, and the results differ in every
// method.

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
//
// It is not retried, whatever the gate says about a read: fn has run, and this
// wrapper cannot know what it did with what it was shown.
func (s *Store) View(ctx context.Context, key string, fn func([]byte) error) (bool, error) {
	v, ok := s.innerFeatures.Viewer()
	if !ok {
		return false, s.unsupported(iqkvs.OpGet)
	}
	return v.View(ctx, key, fn)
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
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	br, ok := s.innerFeatures.BatchReader()
	if !ok {
		return dst, s.unsupported(iqkvs.OpGetMany)
	}
	// As for Append: each attempt starts from the slice the caller passed, so
	// a failed attempt's partial results are not in front of the next one's.
	given := len(dst)
	err := s.run(ctx, iqkvs.OpGetMany, func() error {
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
	return s.run(ctx, iqkvs.OpSetMany, func() error { return bw.SetMany(ctx, items) })
}

// DeleteMany removes several keys.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	bw, ok := s.innerFeatures.BatchWriter()
	if !ok {
		return s.unsupported(iqkvs.OpDeleteMany)
	}
	return s.run(ctx, iqkvs.OpDeleteMany, func() error { return bw.DeleteMany(ctx, keys) })
}

// AtomicSetMany writes several keys as one indivisible operation.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	ab, ok := s.innerFeatures.AtomicBatcher()
	if !ok {
		return s.unsupported(iqkvs.OpSetMany)
	}
	return s.run(ctx, iqkvs.OpSetMany, func() error { return ab.AtomicSetMany(ctx, items) })
}

// AtomicDeleteMany removes several keys as one indivisible operation.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	ab, ok := s.innerFeatures.AtomicBatcher()
	if !ok {
		return s.unsupported(iqkvs.OpDeleteMany)
	}
	return s.run(ctx, iqkvs.OpDeleteMany, func() error { return ab.AtomicDeleteMany(ctx, keys) })
}

// Scan yields entries matching o.
//
// The sequence is forwarded rather than retried. A scan reports its failure
// partway through yielding, and a wrapper that started it again would hand the
// caller keys they had already seen without any way to tell.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iqkvs.PairVisitor[iqkvs.ScanEntry, error] {
	sc, ok := iqkvs.ScannerOf(s.innerFeatures)
	if !ok {
		return iqkvs.ScanError(s.unsupported(iqkvs.OpScan))
	}
	return sc.Scan(ctx, o)
}

// Keys yields the keys matching o, and is forwarded for the reason [Store.Scan] is.
func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iqkvs.PairVisitor[string, error] {
	sc, ok := iqkvs.ScannerOf(s.innerFeatures)
	if !ok {
		return iqkvs.KeyScanError(s.unsupported(iqkvs.OpScan))
	}
	return sc.Keys(ctx, o)
}

// NewIterator returns a pull-style enumeration.
//
// This one is retried, because it reports its failure before it has yielded
// anything: what is attempted again is opening the enumeration, never one that
// has begun.
func (s *Store) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	is, ok := s.innerFeatures.IteratorScanner()
	if !ok {
		return nil, s.unsupported(iqkvs.OpScan)
	}
	var it iqkvs.Iterator
	err := s.run(ctx, iqkvs.OpScan, func() error {
		var err error
		it, err = is.NewIterator(ctx, o)
		return err
	})
	return it, err
}

// Watch yields events matching o, and is forwarded rather than retried: a
// subscription established again has a gap in it that the caller cannot see.
func (s *Store) Watch(ctx context.Context, o iqkvs.WatchOptions) iqkvs.PairVisitor[iqkvs.Event, error] {
	w, ok := s.innerFeatures.Watcher()
	if !ok {
		err := s.unsupported(iqkvs.OpWatch)
		return func(yield func(iqkvs.Event, error) bool) { yield(iqkvs.Event{}, err) }
	}
	return w.Watch(ctx, o)
}

// DeletePrefix removes every key beginning with prefix.
//
// It is not retried although [Store.Delete] is, and the line between them is
// which keys the caller named. A retried Delete may remove a value somebody
// wrote to that one key in between, which is the caveat the documentation
// states and the caller can reason about. A retried prefix delete may remove
// values written under keys this caller has never heard of.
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

// Clear removes everything in the store's scope, and is not retried.
func (s *Store) Clear(ctx context.Context) error {
	c, ok := s.innerFeatures.Clearer()
	if !ok {
		return s.unsupported(iqkvs.OpClear)
	}
	return c.Clear(ctx)
}

// Flush forces buffered writes to the declared durability, and is not retried.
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

// Txn groups operations with the declared isolation, and is not retried: the
// caller's function has run, and nothing here can see what it did.
func (s *Store) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error {
	tr, ok := s.innerFeatures.Transactor()
	if !ok {
		return s.unsupported(iqkvs.OpTxn)
	}
	return tr.Txn(ctx, fn)
}

// SaveImage writes the store's contents, and is not retried: the bytes already
// written to the caller's writer are not taken back by a second attempt.
func (s *Store) SaveImage(ctx context.Context, w io.Writer) error {
	im, ok := s.innerFeatures.Imager()
	if !ok {
		return s.unsupported(iqkvs.OpSaveImage)
	}
	return im.SaveImage(ctx, w)
}

// LoadImage replaces the store's contents, and is not retried: the caller's
// reader cannot be rewound.
func (s *Store) LoadImage(ctx context.Context, r io.Reader) error {
	im, ok := s.innerFeatures.Imager()
	if !ok {
		return s.unsupported(iqkvs.OpLoadImage)
	}
	return im.LoadImage(ctx, r)
}
