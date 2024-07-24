package failover

import (
	"context"
	"io"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sequtil"
)

// This file forwards every operation to one of the two stores, and refuses the
// ones that have no meaning across a switch.
//
// Three shapes repeat. A read runs against the store that is current and
// against the other if that one stops answering. A write runs against the store
// that is current and against the other only where the error model permits,
// which [Store.write] decides. And an operation in [Dropped] refuses, with the
// reason in the package documentation rather than restated at each of them.
//
// The gate at the top of a forwarded method asks this wrapper's own feature
// set, which is the intersection of the two stores' less what is dropped, so a
// method a caller can reach is a method both stores have. The lookup inside the
// closure asks the store the call is actually going to, because the two are not
// the same object and a feature set belongs to one store.

// featuresOf returns the feature set of one of the two stores.
func (s *Store) featuresOf(store iqkvs.Store) iqkvs.FeatureSet {
	if store == s.primary {
		return s.primaryFeatures
	}
	return s.secondaryFeatures
}

// Get returns the value stored under key.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	var value []byte
	var found bool
	err := s.read(ctx, iqkvs.OpGet, func(store iqkvs.Store) error {
		var err error
		value, found, err = store.Get(ctx, key)
		return err
	})
	return value, found, err
}

// Set stores value under key.
func (s *Store) Set(ctx context.Context, key string, value []byte) error {
	return s.write(ctx, iqkvs.OpSet, func(store iqkvs.Store) error { return store.Set(ctx, key, value) })
}

// Delete removes key.
func (s *Store) Delete(ctx context.Context, key string) error {
	return s.write(ctx, iqkvs.OpDelete, func(store iqkvs.Store) error { return store.Delete(ctx, key) })
}

// GetString returns the value under key as a string.
func (s *Store) GetString(ctx context.Context, key string) (string, bool, error) {
	if _, ok := s.features.ImmutableReader(); !ok {
		return "", false, s.unsupported(iqkvs.OpGet)
	}
	var value string
	var found bool
	err := s.read(ctx, iqkvs.OpGet, func(store iqkvs.Store) error {
		r, ok := s.featuresOf(store).ImmutableReader()
		if !ok {
			return s.unsupported(iqkvs.OpGet)
		}
		var err error
		value, found, err = r.GetString(ctx, key)
		return err
	})
	return value, found, err
}

// Append appends the value under key to dst.
func (s *Store) Append(ctx context.Context, key string, dst []byte) ([]byte, bool, error) {
	if _, ok := s.features.AppendReader(); !ok {
		return dst, false, s.unsupported(iqkvs.OpGet)
	}
	// Each attempt starts from the slice the caller passed, so a store that
	// appended part of a value before failing does not leave that part in front
	// of the other store's answer.
	given := len(dst)
	var found bool
	err := s.read(ctx, iqkvs.OpGet, func(store iqkvs.Store) error {
		r, ok := s.featuresOf(store).AppendReader()
		if !ok {
			return s.unsupported(iqkvs.OpGet)
		}
		var err error
		dst, found, err = r.Append(ctx, key, dst[:given])
		return err
	})
	return dst, found, err
}

// View calls fn with the value under key.
//
// A failure after fn has run is not retried against the other store: fn has
// seen a value and this wrapper cannot know what it did with it.
func (s *Store) View(ctx context.Context, key string, fn func([]byte) error) (bool, error) {
	if _, ok := s.features.Viewer(); !ok {
		return false, s.unsupported(iqkvs.OpGet)
	}
	store, _ := s.current(ctx)
	v, ok := s.featuresOf(store).Viewer()
	if !ok {
		return false, s.unsupported(iqkvs.OpGet)
	}
	found, err := v.View(ctx, key, fn)
	if err != nil && s.unwell(ctx, err) {
		s.switched(store)
	}
	return found, err
}

// SetString stores a string under key.
func (s *Store) SetString(ctx context.Context, key, value string) error {
	if _, ok := s.features.StringWriter(); !ok {
		return s.unsupported(iqkvs.OpSet)
	}
	return s.write(ctx, iqkvs.OpSet, func(store iqkvs.Store) error {
		w, ok := s.featuresOf(store).StringWriter()
		if !ok {
			return s.unsupported(iqkvs.OpSet)
		}
		return w.SetString(ctx, key, value)
	})
}

// Exists reports whether key is present.
func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	if _, ok := s.features.Exister(); !ok {
		return false, s.unsupported(iqkvs.OpExists)
	}
	var found bool
	err := s.read(ctx, iqkvs.OpExists, func(store iqkvs.Store) error {
		e, ok := s.featuresOf(store).Exister()
		if !ok {
			return s.unsupported(iqkvs.OpExists)
		}
		var err error
		found, err = e.Exists(ctx, key)
		return err
	})
	return found, err
}

// SetTTL stores value under key with an expiry.
func (s *Store) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if _, ok := s.features.TTLWriter(); !ok {
		return s.unsupported(iqkvs.OpSet)
	}
	return s.write(ctx, iqkvs.OpSet, func(store iqkvs.Store) error {
		w, ok := s.featuresOf(store).TTLWriter()
		if !ok {
			return s.unsupported(iqkvs.OpSet)
		}
		return w.SetTTL(ctx, key, value, ttl)
	})
}

// Touch resets the expiry of key.
func (s *Store) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	if _, ok := s.features.Toucher(); !ok {
		return false, s.unsupported(iqkvs.OpTouch)
	}
	var found bool
	err := s.write(ctx, iqkvs.OpTouch, func(store iqkvs.Store) error {
		x, ok := s.featuresOf(store).Toucher()
		if !ok {
			return s.unsupported(iqkvs.OpTouch)
		}
		var err error
		found, err = x.Touch(ctx, key, ttl)
		return err
	})
	return found, err
}

// Persist removes the expiry of key.
func (s *Store) Persist(ctx context.Context, key string) (bool, error) {
	if _, ok := s.features.Persister(); !ok {
		return false, s.unsupported(iqkvs.OpPersist)
	}
	var found bool
	err := s.write(ctx, iqkvs.OpPersist, func(store iqkvs.Store) error {
		p, ok := s.featuresOf(store).Persister()
		if !ok {
			return s.unsupported(iqkvs.OpPersist)
		}
		var err error
		found, err = p.Persist(ctx, key)
		return err
	})
	return found, err
}

// GetAndTouch returns the value under key and resets its expiry.
func (s *Store) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	if _, ok := s.features.GetToucher(); !ok {
		return nil, false, s.unsupported(iqkvs.OpGetAndTouch)
	}
	var value []byte
	var found bool
	err := s.write(ctx, iqkvs.OpGetAndTouch, func(store iqkvs.Store) error {
		g, ok := s.featuresOf(store).GetToucher()
		if !ok {
			return s.unsupported(iqkvs.OpGetAndTouch)
		}
		var err error
		value, found, err = g.GetAndTouch(ctx, key, ttl)
		return err
	})
	return value, found, err
}

// Expiration reports when key expires.
func (s *Store) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	if _, ok := s.features.ExpirationReader(); !ok {
		return iqkvs.ExpirationInfo{}, s.unsupported(iqkvs.OpExpiration)
	}
	var info iqkvs.ExpirationInfo
	err := s.read(ctx, iqkvs.OpExpiration, func(store iqkvs.Store) error {
		e, ok := s.featuresOf(store).ExpirationReader()
		if !ok {
			return s.unsupported(iqkvs.OpExpiration)
		}
		var err error
		info, err = e.Expiration(ctx, key)
		return err
	})
	return info, err
}

// Increment adds delta to the value under key.
func (s *Store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	if _, ok := s.features.Counter(); !ok {
		return 0, s.unsupported(iqkvs.OpIncrement)
	}
	var value int64
	err := s.write(ctx, iqkvs.OpIncrement, func(store iqkvs.Store) error {
		c, ok := s.featuresOf(store).Counter()
		if !ok {
			return s.unsupported(iqkvs.OpIncrement)
		}
		var err error
		value, err = c.Increment(ctx, key, delta, ttl)
		return err
	})
	return value, err
}

// Swap stores value under key and returns the previous value.
func (s *Store) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	if _, ok := s.features.Swapper(); !ok {
		return nil, false, s.unsupported(iqkvs.OpSwap)
	}
	var previous []byte
	var found bool
	err := s.write(ctx, iqkvs.OpSwap, func(store iqkvs.Store) error {
		sw, ok := s.featuresOf(store).Swapper()
		if !ok {
			return s.unsupported(iqkvs.OpSwap)
		}
		var err error
		previous, found, err = sw.Swap(ctx, key, value, o)
		return err
	})
	return previous, found, err
}

// GetMany reads several keys.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	if _, ok := s.features.BatchReader(); !ok {
		return dst, s.unsupported(iqkvs.OpGetMany)
	}
	given := len(dst)
	err := s.read(ctx, iqkvs.OpGetMany, func(store iqkvs.Store) error {
		br, ok := s.featuresOf(store).BatchReader()
		if !ok {
			return s.unsupported(iqkvs.OpGetMany)
		}
		var err error
		dst, err = br.GetMany(ctx, keys, dst[:given])
		return err
	})
	return dst, err
}

// SetMany writes several keys.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if _, ok := s.features.BatchWriter(); !ok {
		return s.unsupported(iqkvs.OpSetMany)
	}
	return s.write(ctx, iqkvs.OpSetMany, func(store iqkvs.Store) error {
		bw, ok := s.featuresOf(store).BatchWriter()
		if !ok {
			return s.unsupported(iqkvs.OpSetMany)
		}
		return bw.SetMany(ctx, items)
	})
}

// DeleteMany removes several keys.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	if _, ok := s.features.BatchWriter(); !ok {
		return s.unsupported(iqkvs.OpDeleteMany)
	}
	return s.write(ctx, iqkvs.OpDeleteMany, func(store iqkvs.Store) error {
		bw, ok := s.featuresOf(store).BatchWriter()
		if !ok {
			return s.unsupported(iqkvs.OpDeleteMany)
		}
		return bw.DeleteMany(ctx, keys)
	})
}

// AtomicSetMany writes several keys as one indivisible operation.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if _, ok := s.features.AtomicBatcher(); !ok {
		return s.unsupported(iqkvs.OpSetMany)
	}
	return s.write(ctx, iqkvs.OpSetMany, func(store iqkvs.Store) error {
		ab, ok := s.featuresOf(store).AtomicBatcher()
		if !ok {
			return s.unsupported(iqkvs.OpSetMany)
		}
		return ab.AtomicSetMany(ctx, items)
	})
}

// AtomicDeleteMany removes several keys as one indivisible operation.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	if _, ok := s.features.AtomicBatcher(); !ok {
		return s.unsupported(iqkvs.OpDeleteMany)
	}
	return s.write(ctx, iqkvs.OpDeleteMany, func(store iqkvs.Store) error {
		ab, ok := s.featuresOf(store).AtomicBatcher()
		if !ok {
			return s.unsupported(iqkvs.OpDeleteMany)
		}
		return ab.AtomicDeleteMany(ctx, keys)
	})
}

// Scan yields entries matching o, from whichever store is current when it
// begins.
//
// An enumeration that fails partway is not started again against the other
// store: the caller has already seen part of one store's keys, and continuing
// with another's would hand them a sequence that is neither. A failure it
// yields does move this wrapper to the other store for the calls after it.
//
// Four things it may be asked for are judged by the pair's descriptor, not the
// current store's, before either store sees them: a range and a reverse walk
// are refused as unsupported unless the pair has ordered scans, a consistent
// scan unless it has consistent scans, and a cursor always, because the pair
// publishes no resumable enumeration. A nil context, a closed pair and a
// cancelled context are reported ahead of such a refusal. The package
// documentation says why, and in which order.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iqkvs.PairVisitor[iqkvs.ScanEntry, error] {
	if _, ok := iqkvs.ScannerOf(s.features); !ok {
		return iqkvs.ScanError(s.unsupported(iqkvs.OpScan))
	}
	if err := s.refuseScan(ctx, o); err != nil {
		return iqkvs.ScanError(err)
	}
	store, _ := s.current(ctx)
	sc, ok := iqkvs.ScannerOf(s.featuresOf(store))
	if !ok {
		return iqkvs.ScanError(s.unsupported(iqkvs.OpScan))
	}
	return func(yield func(iqkvs.ScanEntry, error) bool) {

		advance, finish := sequtil.Pull2(sc.Scan(ctx, o))
		defer finish()
		for {
			entry, err, available := advance()
			if !available {
				break
			}

			if err != nil && s.unwell(ctx, err) {
				s.switched(store)
			}
			if !yield(entry, err) {
				return
			}

		}
		finish(

		// Keys yields the keys matching o, on the terms [Store.Scan] states.
		)

	}
}

func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iqkvs.PairVisitor[string, error] {
	if _, ok := iqkvs.ScannerOf(s.features); !ok {
		return iqkvs.KeyScanError(s.unsupported(iqkvs.OpScan))
	}
	if err := s.refuseScan(ctx, o); err != nil {
		return iqkvs.KeyScanError(err)
	}
	store, _ := s.current(ctx)
	sc, ok := iqkvs.ScannerOf(s.featuresOf(store))
	if !ok {
		return iqkvs.KeyScanError(s.unsupported(iqkvs.OpScan))
	}
	return func(yield func(string, error) bool) {

		advance2, finish2 := sequtil.Pull2(sc.Keys(ctx, o))
		defer finish2()
		for {
			key, err, available2 := advance2()
			if !available2 {
				break
			}

			if err != nil && s.unwell(ctx, err) {
				s.switched(store)
			}
			if !yield(key, err) {
				return
			}

		}
		finish2(

		// NewIterator returns a pull-style enumeration.
		//
		// Opening one may fall back, because it reports its failure before it has
		// yielded anything; what it yields afterwards is one store's, as for [Store.Scan].
		)

	}
}

func (s *Store) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	if _, ok := s.features.IteratorScanner(); !ok {
		return nil, s.unsupported(iqkvs.OpScan)
	}
	if err := s.refuseScan(ctx, o); err != nil {
		return nil, err
	}
	var it iqkvs.Iterator
	err := s.read(ctx, iqkvs.OpScan, func(store iqkvs.Store) error {
		is, ok := s.featuresOf(store).IteratorScanner()
		if !ok {
			return s.unsupported(iqkvs.OpScan)
		}
		var err error
		it, err = is.NewIterator(ctx, o)
		return err
	})
	return it, err
}

// refuseScan refuses the four walks the pair's descriptor can withhold, where
// it withholds them, before the enumeration reaches either store: a range or
// a reverse walk where the pair has no order, a consistent scan where it has
// no consistent scans, and a cursor where it has no resumable enumeration,
// which is always (see Wrap).
//
// The descriptor is the two stores' intersection, so over an ordered store and
// an unordered one it publishes no order, and over two stores ordered
// differently it publishes none either, because [iqkvs.IntersectDescriptors]
// keeps no ordered scan from stores it cannot take to share an order; it is the
// pair a caller asked. These used to be passed to whichever store was current,
// so a range the pair has no order for was answered in the primary's order
// while the primary was current, and after a switch-over was refused, or
// answered in no order, by a secondary without an order, or answered in the
// order of a secondary with another: a caller could not tell from the
// descriptor, or from one answer, which it would get. A cursor went the same
// way, to whichever store was current, so one taken from the primary reached
// the secondary after a switch-over, which refused it or read it as a position
// in its own keys.
//
// What is refused here reaches no store, so the pair answers in the stores'
// place, and reports ahead of the refusal what a store, asked, might have
// reported first. The memory engines at their default report a nil context,
// then a closed store, then a cancelled context, before they validate options
// or judge a walk, and this does the same, in that order: a nil context is
// invalid whatever it asks, and a caller of a closed pair, or one who has
// given up, told unsupported or invalid would be told to change the request
// when what has to change is when it is made. A store that checks these in
// another order, or, as a memory engine built with CheckContext off does,
// never checks a cancelled context, would have answered differently, and
// which store would have been asked depends on which is current; the pair
// takes the engines' order whichever it is. The options are validated after
// the three and before the descriptor is read, so that a malformed request is
// the invalid argument [iqkvs.ScanOptions.Validate] reports, and not an
// unsupported one.
//
// After Close the pair answers every enumeration here, one it would otherwise
// pass on included, because Close closed both stores. Before it, an
// enumeration the pair offers is passed on without its context being looked
// at here, and the current store says for itself whether it is nil or done.
func (s *Store) refuseScan(ctx context.Context, o iqkvs.ScanOptions) error {
	closed := s.closed.Load()
	invalid := o.Validate()
	if !closed && invalid == nil && s.offers(o) {
		return nil
	}
	switch {
	case ctx == nil:
		return s.nilContext(iqkvs.OpScan)
	case closed:
		return s.closedErr(iqkvs.OpScan)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if invalid != nil {
		return invalid
	}
	return s.unsupported(iqkvs.OpScan)
}

// offers reports whether the pair's descriptor offers the walk o asks for: an
// ordered scan for a range or a reverse walk, a consistent scan for a
// consistent one, and a resumable enumeration, which it never publishes, for
// a cursor.
func (s *Store) offers(o iqkvs.ScanOptions) bool {
	ordered := s.desc.Capabilities.Has(iqkvs.CapOrderedScan) && s.desc.Scan.Ordered
	switch {
	case !ordered && (o.Start != "" || o.End != "" || o.Direction == iqkvs.Reverse):
		return false
	case o.Consistent && !s.desc.Capabilities.Has(iqkvs.CapConsistentScan):
		return false
	case o.Cursor != "" && !s.desc.Scan.Resumable:
		return false
	}
	return true
}

// DeletePrefix removes every key beginning with prefix.
func (s *Store) DeletePrefix(ctx context.Context, prefix string) error {
	if _, ok := s.features.PrefixDeleter(); !ok {
		return s.unsupported(iqkvs.OpDelete)
	}
	return s.write(ctx, iqkvs.OpDelete, func(store iqkvs.Store) error {
		p, ok := s.featuresOf(store).PrefixDeleter()
		if !ok {
			return s.unsupported(iqkvs.OpDelete)
		}
		return p.DeletePrefix(ctx, prefix)
	})
}

// Ping reports whether the store that is current responds.
func (s *Store) Ping(ctx context.Context) error {
	if _, ok := s.features.Pinger(); !ok {
		return nil
	}
	return s.read(ctx, iqkvs.OpPing, func(store iqkvs.Store) error {
		p, ok := s.featuresOf(store).Pinger()
		if !ok {
			return nil
		}
		return p.Ping(ctx)
	})
}

// Stats returns the counters of the store that is current.
//
// One store's, not both, and not a sum: the two are separate backends and
// adding their counters would report a store that does not exist. Which one
// answered is what [Store.OnSecondary] says.
func (s *Store) Stats() iqkvs.Stats {
	s.mu.Lock()
	store := s.primary
	if s.onBackup {
		store = s.secondary
	}
	s.mu.Unlock()

	st, ok := s.featuresOf(store).Statser()
	if !ok {
		return iqkvs.Stats{}
	}
	return st.Stats()
}

// The operations in [Dropped]. Each refuses, and the package documentation says
// why: none of them survives a switch with its meaning intact. They are
// implemented rather than absent because a Go method set is fixed, and a
// capability this pair does not advertise with a method that refuses is what
// every other wrapper in this repository does.

// Create refuses: a key's absence is a different fact in each store.
func (s *Store) Create(context.Context, string, []byte, iqkvs.WriteOptions) (bool, error) {
	return false, s.unsupported(iqkvs.OpCreate)
}

// Replace refuses, for the reason [Store.Create] does.
func (s *Store) Replace(context.Context, string, []byte, iqkvs.WriteOptions) (bool, error) {
	return false, s.unsupported(iqkvs.OpReplace)
}

// GetVersioned refuses: a version token belongs to one instance of a driver.
func (s *Store) GetVersioned(context.Context, string) (iqkvs.VersionedValue, bool, error) {
	return iqkvs.VersionedValue{}, false, s.unsupported(iqkvs.OpGet)
}

// Revision refuses, for the reason [Store.GetVersioned] does.
func (s *Store) Revision(context.Context, string) (uint64, bool, error) {
	return 0, false, s.unsupported(iqkvs.OpGet)
}

// CompareAndSwap refuses: the version it compares came from one store and would
// be attempted against another, which the error model already calls invalid.
func (s *Store) CompareAndSwap(context.Context, string, iqkvs.Version, []byte, iqkvs.WriteOptions,
) (bool, iqkvs.Version, error) {
	return false, iqkvs.Version{}, s.unsupported(iqkvs.OpCompareAndSwap)
}

// CompareAndDelete refuses, for the reason [Store.CompareAndSwap] does.
func (s *Store) CompareAndDelete(context.Context, string, iqkvs.Version) (bool, error) {
	return false, s.unsupported(iqkvs.OpCompareAndDelete)
}

// CompareAndSwapValue refuses: the value it compares against is one store's.
func (s *Store) CompareAndSwapValue(context.Context, string, []byte, []byte, iqkvs.WriteOptions) (bool, error) {
	return false, s.unsupported(iqkvs.OpCompareAndSwap)
}

// Watch refuses: a subscription continued against the other store has a gap in
// it the caller cannot see.
func (s *Store) Watch(context.Context, iqkvs.WatchOptions) iqkvs.PairVisitor[iqkvs.Event, error] {
	err := s.unsupported(iqkvs.OpWatch)
	return func(yield func(iqkvs.Event, error) bool) { yield(iqkvs.Event{}, err) }
}

// Len refuses: it is one store's question asked of two.
func (s *Store) Len(context.Context) (int64, error) { return -1, s.unsupported(iqkvs.OpLen) }

// Bytes refuses, for the reason [Store.Len] does.
func (s *Store) Bytes(context.Context) (int64, error) { return -1, s.unsupported(iqkvs.OpBytes) }

// LenPrefix refuses, for the reason [Store.Len] does.
func (s *Store) LenPrefix(context.Context, string) (int64, error) {
	return -1, s.unsupported(iqkvs.OpLen)
}

// Clear refuses: clearing one store leaves the other as it was, and the
// precedent for refusing rather than guessing is the namespace wrapper, which
// never flushes a shared backend.
func (s *Store) Clear(context.Context) error { return s.unsupported(iqkvs.OpClear) }

// Flush refuses: flushing one store says nothing about the other.
func (s *Store) Flush(context.Context) error { return s.unsupported(iqkvs.OpFlush) }

// Txn refuses: a transaction that failed over halfway is not a transaction.
func (s *Store) Txn(context.Context, func(iqkvs.Tx) error) error {
	return s.unsupported(iqkvs.OpTxn)
}

// SaveImage refuses: an image of one store is an image of neither pair.
func (s *Store) SaveImage(context.Context, io.Writer) error {
	return s.unsupported(iqkvs.OpSaveImage)
}

// LoadImage refuses, for the reason [Store.SaveImage] does.
func (s *Store) LoadImage(context.Context, io.Reader) error {
	return s.unsupported(iqkvs.OpLoadImage)
}
