package memory

import (
	"context"
	"slices"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// GetMany reads several keys in one call.
//
// The keys are hashed first, then looked up, rather than hashing and looking up
// one key at a time. On a large store most of the cost of a lookup is the cache
// miss, and issuing the hashes together lets the misses overlap instead of
// queueing behind one another. Go has no prefetch instruction and a prefetch
// issued once the address is known would be too late anyway, so batching is how
// the same effect is had portably.
func (s *store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	if err := s.check(ctx, iqkvs.OpGetMany); err != nil {
		return dst, err
	}

	s.batches.Add(1)
	s.batchKeys.Add(uint64(len(keys)))
	now := s.nowIfNeeded()

	// Phase one: hash every key. This is pure arithmetic and touches no memory
	// the store owns, so it runs at full speed.
	hashes := make([]uint64, len(keys))
	for i, k := range keys {
		hashes[i] = s.table.Hash(k)
	}

	// Phase two: the lookups, with every address already known.
	for i, k := range keys {
		r, ok := s.table.Get(hashes[i], k, now)
		result := iqkvs.GetResult{Key: k, Found: ok}
		if ok {
			result.Value = []byte(r.Val)
		}
		dst = append(dst, result)
	}

	if s.cfg.Stats == StatsExact {
		s.gets.Add(uint64(len(keys)))
	}
	return dst, nil
}

// SetMany stores several items.
func (s *store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	return s.writeMany(ctx, iqkvs.OpSetMany, items, false)
}

// AtomicSetMany stores every item or none.
func (s *store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	return s.writeMany(ctx, iqkvs.OpSetMany, items, true)
}

func (s *store) writeMany(ctx context.Context, op iqkvs.Operation, items []iqkvs.SetItem, atomic bool) error {
	if err := s.check(ctx, op); err != nil {
		return err
	}

	// Everything that can be rejected is rejected before anything is written,
	// so a batch that cannot complete has not half-completed.
	for _, it := range items {
		if it.TTL < 0 {
			return iqkvs.ValidateTTL(it.TTL)
		}
		if err := s.validate(op, it.Key, it.Value); err != nil {
			return err
		}
	}

	keys := make([]string, len(items))
	hashes := make([]uint64, len(items))
	values := make([]string, len(items))
	exps := make([]int64, len(items))
	for i, it := range items {
		keys[i] = it.Key
		hashes[i] = s.table.Hash(it.Key)
		values[i] = string(it.Value)
		exps[i] = s.expiryFor(it.TTL)
		if exps[i] != 0 {
			s.markExpiryInUse()
		}
	}

	results, err := s.table.UpdateMany(hashes, keys, s.nowIfNeeded(),
		func(i int, _ engine.Record, found bool) (engine.Record, engine.Action, error) {
			if err := s.admit(op, !found); err != nil {
				return engine.Record{}, engine.ActionNone, err
			}
			return engine.Record{Val: values[i], Exp: exps[i]}, engine.ActionSet, nil
		}, atomic)
	if err != nil {
		return err
	}

	s.batches.Add(1)
	s.batchKeys.Add(uint64(len(items)))
	for i, r := range results {
		s.notify(keys[i], r)
		s.recordSet(r)
	}
	return nil
}

// DeleteMany removes several keys.
func (s *store) DeleteMany(ctx context.Context, keys []string) error {
	return s.deleteMany(ctx, keys, false)
}

// AtomicDeleteMany removes every key or none.
func (s *store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	return s.deleteMany(ctx, keys, true)
}

func (s *store) deleteMany(ctx context.Context, keys []string, atomic bool) error {
	if err := s.check(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}

	hashes := make([]uint64, len(keys))
	for i, k := range keys {
		hashes[i] = s.table.Hash(k)
	}

	results, err := s.table.UpdateMany(hashes, keys, s.nowIfNeeded(),
		func(int, engine.Record, bool) (engine.Record, engine.Action, error) {
			return engine.Record{}, engine.ActionDelete, nil
		}, atomic)
	if err != nil {
		return err
	}

	s.batches.Add(1)
	s.batchKeys.Add(uint64(len(keys)))
	for i, r := range results {
		s.notify(keys[i], r)
		if r.PrevFound {
			s.deletes.Add(1)
		}
	}
	return nil
}

// Scan yields entries matching o.
func (s *store) Scan(ctx context.Context, o iqkvs.ScanOptions) iqkvs.PairVisitor[iqkvs.ScanEntry, error] {
	if err := s.check(ctx, iqkvs.OpScan); err != nil {
		return iqkvs.ScanError(err)
	}
	if err := o.Validate(); err != nil {
		return iqkvs.ScanError(err)
	}
	if o.Direction == iqkvs.Reverse && !s.table.Traits().Ordered {
		// Silently ignoring the request would give results that look right and
		// are not.
		return iqkvs.ScanError(s.err(iqkvs.OpScan, iqkvs.KindUnsupported, iqkvs.ErrUnsupported))
	}
	if o.Consistent && !s.table.Traits().Snapshot {
		return iqkvs.ScanError(s.err(iqkvs.OpScan, iqkvs.KindUnsupported, iqkvs.ErrUnsupported))
	}

	entries := s.collect(o)
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		for _, e := range entries {
			if !yield(e, nil) {
				return
			}
		}
	}
}

// Keys yields the keys matching o.
func (s *store) Keys(ctx context.Context, o iqkvs.ScanOptions) iqkvs.PairVisitor[string, error] {
	if err := s.check(ctx, iqkvs.OpScan); err != nil {
		return iqkvs.KeyScanError(err)
	}
	if err := o.Validate(); err != nil {
		return iqkvs.KeyScanError(err)
	}
	o.Values = false
	entries := s.collect(o)
	return func(yield func(string, error) bool) {
		for _, e := range entries {
			if !yield(e.Key, nil) {
				return
			}
		}
	}
}

// NewIterator returns an iterator over entries matching o.
func (s *store) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	if err := s.check(ctx, iqkvs.OpScan); err != nil {
		return nil, err
	}
	if err := o.Validate(); err != nil {
		return nil, err
	}
	return iqkvs.IterSeq(s.Scan(ctx, o)), nil
}

// collect materialises the matching entries.
//
// The whole result is built before anything is yielded, so that a slow consumer
// cannot hold a table's internals open while it works. For the copy-on-write
// table that would pin generations; for the striped one it would block writers.
func (s *store) collect(o iqkvs.ScanOptions) []iqkvs.ScanEntry {
	now := s.nowIfNeeded()

	limit := o.Limit
	if o.Unbounded {
		limit = 0
	}

	var out []iqkvs.ScanEntry
	s.table.Range(now, func(key string, r engine.Record) bool {
		if o.Prefix != "" && !hasPrefix(key, o.Prefix) {
			return true
		}
		if o.Start != "" && key < o.Start {
			return true
		}
		if o.End != "" && key >= o.End {
			return true
		}

		e := iqkvs.ScanEntry{Key: key, Version: s.version(r.Ver)}
		if o.Values {
			e.Value = []byte(r.Val)
		}
		if r.Exp != 0 {
			e.ExpiresAt = time.Unix(0, r.Exp)
		}
		out = append(out, e)

		// The limit is applied after ordering when the caller asked for an
		// order, since taking the first N of an unordered walk and then sorting
		// them is not the first N in order.
		return limit == 0 || o.Direction == iqkvs.Reverse || len(out) < limit || s.table.Traits().Ordered
	})

	if o.Direction == iqkvs.Reverse || s.table.Traits().Ordered {
		slices.SortFunc(out, func(a, b iqkvs.ScanEntry) int {
			switch {
			case a.Key < b.Key:
				return -1
			case a.Key > b.Key:
				return 1
			default:
				return 0
			}
		})
		if o.Direction == iqkvs.Reverse {
			slices.Reverse(out)
		}
	}
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out
}

// DeletePrefix removes every key beginning with prefix.
func (s *store) DeletePrefix(ctx context.Context, prefix string) error {
	if err := s.check(ctx, iqkvs.OpDelete); err != nil {
		return err
	}

	var keys []string
	s.table.Range(s.nowIfNeeded(), func(key string, _ engine.Record) bool {
		if hasPrefix(key, prefix) {
			keys = append(keys, key)
		}
		return true
	})
	if len(keys) == 0 {
		return nil
	}
	return s.deleteMany(ctx, keys, false)
}

// LenPrefix counts the keys beginning with prefix.
func (s *store) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	if err := s.check(ctx, iqkvs.OpLen); err != nil {
		return -1, err
	}
	var n int64
	s.table.Range(s.nowIfNeeded(), func(key string, _ engine.Record) bool {
		if hasPrefix(key, prefix) {
			n++
		}
		return true
	})
	return n, nil
}

// Watch yields events matching o.
func (s *store) Watch(ctx context.Context, o iqkvs.WatchOptions) iqkvs.PairVisitor[iqkvs.Event, error] {
	if err := s.check(ctx, iqkvs.OpWatch); err != nil {
		return func(yield func(iqkvs.Event, error) bool) { yield(iqkvs.Event{}, err) }
	}
	return s.hub.watch(ctx, o)
}

// Len returns the number of live entries.
func (s *store) Len(ctx context.Context) (int64, error) {
	if err := s.check(ctx, iqkvs.OpLen); err != nil {
		return -1, err
	}
	// Counted by walking rather than read from a counter, because a counter
	// would include entries that have expired but not yet been reclaimed, and
	// an expired entry is not there.
	var n int64
	s.table.Range(s.nowIfNeeded(), func(string, engine.Record) bool {
		n++
		return true
	})
	return n, nil
}

// Bytes returns the size of the keys and values held.
func (s *store) Bytes(ctx context.Context) (int64, error) {
	if err := s.check(ctx, iqkvs.OpBytes); err != nil {
		return -1, err
	}
	return s.table.Bytes(), nil
}

// Clear removes everything.
func (s *store) Clear(ctx context.Context) error {
	if err := s.check(ctx, iqkvs.OpClear); err != nil {
		return err
	}
	s.table.Clear()
	s.entries.Store(0)
	// No sequence of individual events describes wholesale replacement, so
	// subscribers are told to rebuild rather than given a deletion per key.
	s.hub.publish(iqkvs.Event{Type: iqkvs.EventReset, Time: time.Unix(0, s.clock.NowNanos())})
	return nil
}

// Flush is a no-op: an in-memory write is as durable as it will ever be by the
// time it returns.
func (s *store) Flush(ctx context.Context) error { return s.check(ctx, iqkvs.OpFlush) }

// Ping reports whether the store is usable.
func (s *store) Ping(ctx context.Context) error { return s.check(ctx, iqkvs.OpPing) }

// Stats returns the store's counters.
func (s *store) Stats() iqkvs.Stats {
	st := iqkvs.Stats{
		ReadAccounting: s.cfg.Stats == StatsExact,
		Sets:           s.sets.Load(),
		Deletes:        s.deletes.Load(),
		Batches:        s.batches.Load(),
		BatchKeys:      s.batchKeys.Load(),
		Expired:        s.expired.Load(),
		Rejected:       s.rejected.Load(),
		Entries:        s.table.Len(),
		SweepRuns:      s.sweepRuns.Load(),
		SweepReclaimed: s.sweepReclaimed.Load(),
	}
	if st.ReadAccounting {
		st.Gets = s.gets.Load()
		st.Hits = s.hits.Load()
		st.Misses = s.misses.Load()
		if writes := st.Sets + st.Deletes; writes > 0 {
			st.ObservedReadWriteRatio = float64(st.Gets) / float64(writes)
		}
	}

	watchers, delivered, dropped := s.hub.counts()
	st.Watchers = watchers
	st.EventsDelivered = delivered
	st.EventsDropped = dropped

	st.ValueBytes = s.table.Bytes()
	s.table.Stats(&st)
	return st
}

// Close releases the store.
func (s *store) Close() error {
	if s.closed.Swap(true) {
		return nil
	}
	s.stopSweeper()
	if s.coarse != nil {
		s.coarse.Stop()
	}
	s.hub.close()
	s.table.Close()
	return nil
}
