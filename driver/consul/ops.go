package consul

import (
	"bytes"
	"context"
	"fmt"
	"github.com/hashicorp/consul/api"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"iter"
	"slices"
	"strings"
	"time"
)

func (s *Store) get(ctx context.Context, op iqkvs.Operation, key string) (*api.KVPair, error) {
	pair, _, err := s.kv.Get(s.path(key), s.read(ctx))
	if err != nil {
		return nil, s.wrap(op, err, false)
	}
	return pair, nil
}

func value(pair *api.KVPair) []byte {
	if pair.Value == nil {
		return []byte{}
	}
	return pair.Value
}

func (s *Store) guard(ctx context.Context, op iqkvs.Operation, key string) error {
	if err := s.check(ctx, op); err != nil {
		return err
	}
	return s.validateKey(op, key)
}

func (s *Store) guardWrite(ctx context.Context, op iqkvs.Operation, key string, v []byte, o iqkvs.WriteOptions) error {
	if err := s.check(ctx, op); err != nil {
		return err
	}
	return s.validateWrite(op, key, v, o)
}

// Get returns the key's value.
func (s *Store) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if err := s.guard(ctx, iqkvs.OpGet, key); err != nil {
		return nil, false, err
	}
	pair, err := s.get(ctx, iqkvs.OpGet, key)
	if err != nil || pair == nil {
		return nil, false, err
	}
	return value(pair), true, nil
}

// Set stores value.
func (s *Store) Set(ctx context.Context, key string, v []byte) error {
	if err := s.guardWrite(ctx, iqkvs.OpSet, key, v, iqkvs.WriteOptions{}); err != nil {
		return err
	}
	if _, err := s.kv.Put(&api.KVPair{Key: s.path(key), Value: v}, write(ctx)); err != nil {
		return s.wrap(iqkvs.OpSet, err, true)
	}
	return nil
}

// Delete removes the key.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := s.guard(ctx, iqkvs.OpDelete, key); err != nil {
		return err
	}
	if _, err := s.kv.Delete(s.path(key), write(ctx)); err != nil {
		return s.wrap(iqkvs.OpDelete, err, true)
	}
	return nil
}

// cas is one check-and-set at index, zero meaning "absent", in a transaction
// that also reads the key back, so a successful write returns its new index.
func (s *Store) cas(ctx context.Context, op iqkvs.Operation, key string, v []byte, index uint64) (bool, uint64, error) {
	ok, resp, err := s.txn(api.KVTxnOps{
		{Verb: api.KVCAS, Key: s.path(key), Value: v, Index: index},
		{Verb: api.KVGet, Key: s.path(key)},
	}, s.read(ctx))
	if err != nil {
		return false, 0, s.wrap(op, err, true)
	}
	if !ok || resp == nil || len(resp.Results) < 2 {
		return false, 0, nil
	}
	return true, resp.Results[1].ModifyIndex, nil
}

// Create stores value only if the key is absent: a check-and-set at index
// zero, which the agent refuses for a key that exists.
func (s *Store) Create(ctx context.Context, key string, v []byte, o iqkvs.WriteOptions) (bool, error) {
	if err := s.guardWrite(ctx, iqkvs.OpCreate, key, v, o); err != nil {
		return false, err
	}
	ok, _, err := s.cas(ctx, iqkvs.OpCreate, key, v, 0)
	return ok, err
}

// loop reads the key and writes what decide returns, conditioned on the
// index read, until the agent accepts the write or decide says not to.
func (s *Store) loop(ctx context.Context, op iqkvs.Operation, key string,
	decide func(pair *api.KVPair) (v []byte, write bool, err error),
) (*api.KVPair, bool, error) {
	for range s.cfg.CASAttempts {
		pair, err := s.get(ctx, op, key)
		if err != nil {
			return nil, false, err
		}
		v, doWrite, err := decide(pair)
		if err != nil || !doWrite {
			return pair, false, err
		}
		var index uint64
		if pair != nil {
			index = pair.ModifyIndex
		}
		ok, _, err := s.cas(ctx, op, key, v, index)
		if err != nil {
			return nil, false, err
		}
		if ok {
			return pair, true, nil
		}
	}
	return nil, false, s.conflict(op)
}

// Replace stores value only if the key exists.
func (s *Store) Replace(ctx context.Context, key string, v []byte, o iqkvs.WriteOptions) (bool, error) {
	if err := s.guardWrite(ctx, iqkvs.OpReplace, key, v, o); err != nil {
		return false, err
	}
	_, ok, err := s.loop(ctx, iqkvs.OpReplace, key, func(pair *api.KVPair) ([]byte, bool, error) {
		return v, pair != nil, nil
	})
	return ok, err
}

// GetVersioned returns the value and its modify index as a version.
func (s *Store) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	if err := s.guard(ctx, iqkvs.OpGet, key); err != nil {
		return iqkvs.VersionedValue{}, false, err
	}
	pair, err := s.get(ctx, iqkvs.OpGet, key)
	if err != nil || pair == nil {
		return iqkvs.VersionedValue{}, false, err
	}
	return iqkvs.VersionedValue{Value: value(pair), Version: versionOf(pair.ModifyIndex)}, true, nil
}

// Revision returns the key's modify index.
func (s *Store) Revision(ctx context.Context, key string) (uint64, bool, error) {
	if err := s.guard(ctx, iqkvs.OpGet, key); err != nil {
		return 0, false, err
	}
	pair, err := s.get(ctx, iqkvs.OpGet, key)
	if err != nil || pair == nil {
		return 0, false, err
	}
	return pair.ModifyIndex, true, nil
}

// CompareAndSwap writes replacement only if the key is at expected, or, for
// the zero version, absent: one check-and-set, which the agent decides.
func (s *Store) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version, replacement []byte, o iqkvs.WriteOptions) (bool, iqkvs.Version, error) {
	if err := s.guardWrite(ctx, iqkvs.OpCompareAndSwap, key, replacement, o); err != nil {
		return false, iqkvs.Version{}, err
	}
	var index uint64
	if !expected.IsZero() {
		i, err := indexOf(iqkvs.OpCompareAndSwap, expected)
		if err != nil {
			return false, iqkvs.Version{}, err
		}
		if i == 0 {
			return false, iqkvs.Version{}, nil
		}
		index = i
	}
	ok, next, err := s.cas(ctx, iqkvs.OpCompareAndSwap, key, replacement, index)
	if err != nil || !ok {
		return false, iqkvs.Version{}, err
	}
	return true, versionOf(next), nil
}

// CompareAndDelete deletes the key only if it is at expected.
func (s *Store) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	if err := s.guard(ctx, iqkvs.OpCompareAndDelete, key); err != nil {
		return false, err
	}
	if expected.IsZero() {
		return false, nil
	}
	index, err := indexOf(iqkvs.OpCompareAndDelete, expected)
	if err != nil || index == 0 {
		return false, err
	}
	ok, _, err := s.kv.DeleteCAS(&api.KVPair{Key: s.path(key), ModifyIndex: index}, write(ctx))
	if err != nil {
		return false, s.wrap(iqkvs.OpCompareAndDelete, err, true)
	}
	return ok, nil
}

// CompareAndSwapValue writes replacement only if the key holds exactly old.
func (s *Store) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte, o iqkvs.WriteOptions) (bool, error) {
	if err := s.guardWrite(ctx, iqkvs.OpCompareAndSwap, key, replacement, o); err != nil {
		return false, err
	}
	_, ok, err := s.loop(ctx, iqkvs.OpCompareAndSwap, key, func(pair *api.KVPair) ([]byte, bool, error) {
		return replacement, pair != nil && bytes.Equal(value(pair), old), nil
	})
	return ok, err
}

// Swap writes value and returns the one it replaced.
func (s *Store) Swap(ctx context.Context, key string, v []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	if err := s.guardWrite(ctx, iqkvs.OpSwap, key, v, o); err != nil {
		return nil, false, err
	}
	prev, _, err := s.loop(ctx, iqkvs.OpSwap, key, func(*api.KVPair) ([]byte, bool, error) { return v, true, nil })
	if err != nil || prev == nil {
		return nil, false, err
	}
	return value(prev), true, nil
}

// Increment adds delta to a decimal counter.
func (s *Store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	if err := s.guard(ctx, iqkvs.OpIncrement, key); err != nil {
		return 0, err
	}
	if err := refuseTTL(iqkvs.OpIncrement, ttl); err != nil {
		return 0, err
	}
	var next int64
	_, _, err := s.loop(ctx, iqkvs.OpIncrement, key, func(pair *api.KVPair) ([]byte, bool, error) {
		var current int64
		if pair != nil {
			n, err := driverutil.ParseCounter(value(pair))
			if err != nil {
				return nil, false, driverutil.Wrap(iqkvs.OpIncrement, driverName, err,
					driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
			}
			current = n
		}
		n, err := driverutil.AddChecked(current, delta)
		if err != nil {
			return nil, false, driverutil.Wrap(iqkvs.OpIncrement, driverName, err,
				driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
		}
		next = n
		return driverutil.FormatCounter(n), true, nil
	})
	return next, err
}

// list reads every entry under the prefix in one request, which the agent
// answers from one index, so a scan is a snapshot of the store as it was at
// that index. The agent returns keys in byte order.
func (s *Store) list(ctx context.Context, o iqkvs.ScanOptions, values bool) ([]*api.KVPair, error) {
	if values {
		pairs, _, err := s.kv.List(s.path(o.Prefix), s.read(ctx))
		if err != nil {
			return nil, s.wrap(iqkvs.OpScan, err, false)
		}
		return pairs, nil
	}
	keys, _, err := s.kv.Keys(s.path(o.Prefix), "", s.read(ctx))
	if err != nil {
		return nil, s.wrap(iqkvs.OpScan, err, false)
	}
	pairs := make([]*api.KVPair, len(keys))
	for i, k := range keys {
		pairs[i] = &api.KVPair{Key: k}
	}
	return pairs, nil
}

// selected applies the range, the direction and the limit to a listing, and
// strips the store's prefix from each key.
func (s *Store) selected(pairs []*api.KVPair, o iqkvs.ScanOptions) []*api.KVPair {
	out := pairs[:0]
	for _, p := range pairs {
		key, ok := strings.CutPrefix(p.Key, s.cfg.Prefix)
		if !ok || (o.Start != "" && key < o.Start) || (o.End != "" && key >= o.End) {
			continue
		}
		p.Key = key
		out = append(out, p)
	}
	slices.SortFunc(out, func(a, b *api.KVPair) int { return strings.Compare(a.Key, b.Key) })
	if o.Direction == iqkvs.Reverse {
		slices.Reverse(out)
	}
	if !o.Unbounded && len(out) > o.Limit {
		out = out[:o.Limit]
	}
	return out
}

// Scan enumerates the store's entries in byte order, from one listing.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		if err := s.checkScan(ctx, o); err != nil {
			yield(iqkvs.ScanEntry{}, err)
			return
		}
		pairs, err := s.list(ctx, o, o.Values)
		if err != nil {
			yield(iqkvs.ScanEntry{}, err)
			return
		}
		for _, p := range s.selected(pairs, o) {
			entry := iqkvs.ScanEntry{Key: p.Key}
			if o.Values {
				entry.Value, entry.Version = value(p), versionOf(p.ModifyIndex)
			}
			if !yield(entry, nil) {
				return
			}
		}
	}
}

// Keys enumerates keys alone.
func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		if err := s.checkScan(ctx, o); err != nil {
			yield("", err)
			return
		}
		pairs, err := s.list(ctx, o, false)
		if err != nil {
			yield("", err)
			return
		}
		for _, p := range s.selected(pairs, o) {
			if !yield(p.Key, nil) {
				return
			}
		}
	}
}

func (s *Store) checkScan(ctx context.Context, o iqkvs.ScanOptions) error {
	if err := s.check(ctx, iqkvs.OpScan); err != nil {
		return err
	}
	if err := o.Validate(); err != nil {
		return err
	}
	if o.Cursor != "" {
		return fmt.Errorf("%w: consul: a scan is one listing and has no cursor", driverutil.Unsupported(iqkvs.OpScan, driverName))
	}
	return nil
}

// NewIterator returns a cursor-shaped enumeration over the same scan.
func (s *Store) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	if err := s.checkScan(ctx, o); err != nil {
		return nil, err
	}
	next, stop := iter.Pull2(s.Scan(ctx, o))
	return &iterator{next: next, stop: stop}, nil
}

type iterator struct {
	next  func() (iqkvs.ScanEntry, error, bool)
	stop  func()
	entry iqkvs.ScanEntry
	err   error
	done  bool
}

// Next advances to the next entry and reports whether there is one.
func (it *iterator) Next(context.Context) bool {
	if it.done {
		return false
	}
	entry, err, ok := it.next()
	if !ok || err != nil {
		it.err, it.done = err, true
		it.stop()
		return false
	}
	it.entry = entry
	return true
}

// Key returns the current entry's key.
func (it *iterator) Key() string { return it.entry.Key }

// Value returns the current entry's value.
func (it *iterator) Value() []byte { return it.entry.Value }

// Version returns the current entry's version.
func (it *iterator) Version() iqkvs.Version { return it.entry.Version }

// Err returns the error that ended the iteration, if one did.
func (it *iterator) Err() error { return it.err }

// Close releases the iterator.
func (it *iterator) Close() error {
	if !it.done {
		it.done = true
		it.stop()
	}
	return nil
}

// Len counts the store's keys, from one listing of them.
func (s *Store) Len(ctx context.Context) (int64, error) { return s.LenPrefix(ctx, "") }

// Bytes sums the lengths of the store's values, from one listing of them,
// which transfers every value.
func (s *Store) Bytes(ctx context.Context) (int64, error) {
	if err := s.check(ctx, iqkvs.OpBytes); err != nil {
		return 0, err
	}
	pairs, _, err := s.kv.List(s.cfg.Prefix, s.read(ctx))
	if err != nil {
		return 0, s.wrap(iqkvs.OpBytes, err, false)
	}
	var n int64
	for _, p := range pairs {
		n += int64(len(p.Value))
	}
	return n, nil
}

// LenPrefix counts the keys beginning with prefix.
func (s *Store) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	if err := s.check(ctx, iqkvs.OpLen); err != nil {
		return 0, err
	}
	keys, _, err := s.kv.Keys(s.path(prefix), "", s.read(ctx))
	if err != nil {
		return 0, s.wrap(iqkvs.OpLen, err, false)
	}
	return int64(len(keys)), nil
}

// DeletePrefix removes every key beginning with prefix, with one recursive
// delete, which the agent applies at one index.
func (s *Store) DeletePrefix(ctx context.Context, prefix string) error {
	if err := s.check(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	if s.cfg.Prefix == "" && prefix == "" {
		return errUnscopedClear(iqkvs.OpDelete)
	}
	if _, err := s.kv.DeleteTree(s.path(prefix), write(ctx)); err != nil {
		return s.wrap(iqkvs.OpDelete, err, true)
	}
	return nil
}

// Clear removes every key under the store's prefix. A store with no prefix
// refuses it: its scope is the agent's whole key-value store, and a Clear of
// that is not something one caller's store should be able to do.
func (s *Store) Clear(ctx context.Context) error {
	if err := s.check(ctx, iqkvs.OpClear); err != nil {
		return err
	}
	if s.cfg.Prefix == "" {
		return errUnscopedClear(iqkvs.OpClear)
	}
	if _, err := s.kv.DeleteTree(s.cfg.Prefix, write(ctx)); err != nil {
		return s.wrap(iqkvs.OpClear, err, true)
	}
	return nil
}

func errUnscopedClear(op iqkvs.Operation) error {
	return driverutil.Wrap(op, driverName,
		fmt.Errorf("%w: consul: the store has no prefix, so clearing it would clear every key the agent holds", iqkvs.ErrUnsupported),
		driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever})
}

// Watch subscribes to changes under a prefix with blocking queries: a listing
// that the agent holds until the prefix's index moves past the one last seen,
// compared with the listing before it.
//
// A comparison of two listings sees states, not writes. A key written twice
// between two answers is one event with the second value, and a key deleted
// and written again between them is a put. That is the best-effort tier: an
// event says the key changed and what it holds now. Consul keeps no history
// to resume from, so FromVersion is refused.
//
// Closing the store ends the watch: the blocking query in flight is
// interrupted rather than left for the agent to answer, and the watch reports
// [iqkvs.ErrClosed] and asks nothing more.
func (s *Store) Watch(ctx context.Context, o iqkvs.WatchOptions) iter.Seq2[iqkvs.Event, error] {
	if err := s.check(ctx, iqkvs.OpWatch); err != nil {
		return watchError(err)
	}
	for _, key := range o.Keys {
		if err := s.validateKey(iqkvs.OpWatch, key); err != nil {
			return watchError(err)
		}
	}
	if !o.FromVersion.IsZero() {
		return watchError(unsupportedWatch("Consul keeps no history, so a watch cannot resume from a version"))
	}
	return func(yield func(iqkvs.Event, error) bool) {
		closed := func() bool {
			if !s.isClosed() {
				return false
			}
			yield(iqkvs.Event{}, driverutil.Closed(iqkvs.OpWatch, driverName))
			return true
		}
		if closed() {
			return
		}
		// Every query the watch makes is on a context Close cancels, so that
		// Close interrupts a blocking query rather than waiting for the agent
		// to answer it, which it does only when the prefix changes or
		// WatchWait has passed.
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		go func() {
			select {
			case <-s.done:
				cancel()
			case <-ctx.Done():
			}
		}()
		// over reports whether the watch has ended, by Close or by the
		// caller's context, and reports ErrClosed if it was Close. The
		// context is read first: Close closes the store before it cancels the
		// context, so a context Close cancelled is never taken for the
		// caller's.
		over := func() bool {
			if ctx.Err() == nil && !s.isClosed() {
				return false
			}
			closed()
			return true
		}
		prefix := s.path(o.Prefix)
		pairs, meta, err := s.kv.List(prefix, s.read(ctx))
		if closed() {
			return
		}
		if err != nil {
			yield(iqkvs.Event{}, s.wrap(iqkvs.OpWatch, err, false))
			return
		}
		seen := index(pairs)
		last := meta.LastIndex
		for !over() {
			q := (&api.QueryOptions{WaitIndex: last, WaitTime: s.cfg.WatchWait, RequireConsistent: s.cfg.Consistent}).WithContext(ctx)
			pairs, meta, err = s.kv.List(prefix, q)
			if over() {
				return
			}
			if err != nil {
				yield(iqkvs.Event{}, s.wrap(iqkvs.OpWatch, err, false))
				return
			}
			// An index that went backwards is a restored or rebuilt
			// server; Consul's guidance is to start again from zero.
			switch {
			case meta.LastIndex < last:
				last = 0
			default:
				last = meta.LastIndex
			}
			now := index(pairs)
			for _, ev := range s.changes(seen, now, o, last) {
				if !yield(ev, nil) {
					return
				}
			}
			seen = now
		}
	}
}

func index(pairs []*api.KVPair) map[string]*api.KVPair {
	m := make(map[string]*api.KVPair, len(pairs))
	for _, p := range pairs {
		m[p.Key] = p
	}
	return m
}

// changes is what differs between two listings, as events in index order,
// with the deletions last because a deletion leaves no index to order it by.
func (s *Store) changes(before, after map[string]*api.KVPair, o iqkvs.WatchOptions, at uint64) []iqkvs.Event {
	var puts []*api.KVPair
	for k, p := range after {
		if old, ok := before[k]; !ok || old.ModifyIndex != p.ModifyIndex {
			puts = append(puts, p)
		}
	}
	slices.SortFunc(puts, func(a, b *api.KVPair) int { return int(a.ModifyIndex - b.ModifyIndex) }) //nolint:gosec // indexes are far below 2^63
	var events []iqkvs.Event
	wanted := func(full string) (string, bool) {
		key, ok := strings.CutPrefix(full, s.cfg.Prefix)
		return key, ok && (len(o.Keys) == 0 || slices.Contains(o.Keys, key))
	}
	now := time.Now()
	for _, p := range puts {
		if key, ok := wanted(p.Key); ok {
			ev := iqkvs.Event{Type: iqkvs.EventPut, Key: key, Version: versionOf(p.ModifyIndex), Time: now}
			if o.WithValues {
				ev.Value = value(p)
			}
			events = append(events, ev)
		}
	}
	var gone []string
	for k := range before {
		if _, ok := after[k]; !ok {
			gone = append(gone, k)
		}
	}
	slices.Sort(gone)
	for _, k := range gone {
		if key, ok := wanted(k); ok {
			events = append(events, iqkvs.Event{Type: iqkvs.EventDelete, Key: key, Version: versionOf(at), Time: now})
		}
	}
	return events
}

func watchError(err error) iter.Seq2[iqkvs.Event, error] {
	return func(yield func(iqkvs.Event, error) bool) { yield(iqkvs.Event{}, err) }
}

// GetMany reads with transactions of get-or-empty operations, sixty-four keys
// each, so each chunk is read at one index. A key that is absent comes back
// with index zero, which no key that exists has.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	if err := s.check(ctx, iqkvs.OpGetMany); err != nil {
		return dst, err
	}
	out := dst[:0]
	var valid []int
	for i, key := range keys {
		err := s.validateKey(iqkvs.OpGetMany, key)
		out = append(out, iqkvs.GetResult{Key: key, Err: err})
		if err == nil {
			valid = append(valid, i)
		}
	}
	for _, c := range driverutil.Chunk(len(valid), maxTxnOps) {
		ops := make(api.KVTxnOps, 0, c[1]-c[0])
		for _, i := range valid[c[0]:c[1]] {
			ops = append(ops, &api.KVTxnOp{Verb: api.KVGetOrEmpty, Key: s.path(keys[i])})
		}
		ok, resp, err := s.txn(ops, s.read(ctx))
		if err != nil {
			return out, s.wrap(iqkvs.OpGetMany, err, false)
		}
		if !ok || resp == nil || len(resp.Results) != len(ops) {
			return out, s.wrap(iqkvs.OpGetMany, errShortTxn, false)
		}
		for j, i := range valid[c[0]:c[1]] {
			if pair := resp.Results[j]; pair != nil && pair.ModifyIndex != 0 {
				out[i].Value, out[i].Found = value(pair), true
			}
		}
	}
	return out, nil
}

// SetMany writes with transactions of sixty-four sets. Each transaction is
// atomic and the batch as a whole is not.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := s.check(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}
	errs := make([]error, len(items))
	var ops api.KVTxnOps
	var pos []int
	for i, it := range items {
		if errs[i] = s.validateWrite(iqkvs.OpSetMany, it.Key, it.Value, iqkvs.WriteOptions{TTL: it.TTL}); errs[i] == nil {
			ops = append(ops, &api.KVTxnOp{Verb: api.KVSet, Key: s.path(it.Key), Value: it.Value})
			pos = append(pos, i)
		}
	}
	s.txnChunks(ctx, iqkvs.OpSetMany, ops, pos, errs)
	return driverutil.CollectBatchErrors(errs)
}

// DeleteMany removes keys with transactions of sixty-four deletes.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	if err := s.check(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}
	errs := make([]error, len(keys))
	var ops api.KVTxnOps
	var pos []int
	for i, key := range keys {
		if errs[i] = s.validateKey(iqkvs.OpDeleteMany, key); errs[i] == nil {
			ops = append(ops, &api.KVTxnOp{Verb: api.KVDelete, Key: s.path(key)})
			pos = append(pos, i)
		}
	}
	s.txnChunks(ctx, iqkvs.OpDeleteMany, ops, pos, errs)
	return driverutil.CollectBatchErrors(errs)
}

func (s *Store) txnChunks(ctx context.Context, op iqkvs.Operation, ops api.KVTxnOps, pos []int, errs []error) {
	for _, c := range driverutil.Chunk(len(ops), maxTxnOps) {
		ok, _, err := s.txn(ops[c[0]:c[1]], s.read(ctx))
		if err == nil && !ok {
			err = errShortTxn
		}
		if err != nil {
			wrapped := s.wrap(op, err, true)
			for i := c[0]; i < c[1]; i++ {
				errs[pos[i]] = wrapped
			}
		}
	}
}

// AtomicSetMany writes every item or none, in one transaction.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := s.check(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}
	ops := make(api.KVTxnOps, 0, len(items))
	for _, it := range items {
		if err := s.validateWrite(iqkvs.OpSetMany, it.Key, it.Value, iqkvs.WriteOptions{TTL: it.TTL}); err != nil {
			return err
		}
		ops = append(ops, &api.KVTxnOp{Verb: api.KVSet, Key: s.path(it.Key), Value: it.Value})
	}
	return s.atomic(ctx, iqkvs.OpSetMany, ops)
}

// AtomicDeleteMany removes every key or none, in one transaction.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	if err := s.check(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}
	ops := make(api.KVTxnOps, 0, len(keys))
	for _, key := range keys {
		if err := s.validateKey(iqkvs.OpDeleteMany, key); err != nil {
			return err
		}
		ops = append(ops, &api.KVTxnOp{Verb: api.KVDelete, Key: s.path(key)})
	}
	return s.atomic(ctx, iqkvs.OpDeleteMany, ops)
}

func (s *Store) atomic(ctx context.Context, op iqkvs.Operation, ops api.KVTxnOps) error {
	if len(ops) == 0 {
		return nil
	}
	if len(ops) > maxTxnOps {
		return driverutil.Invalid(op, driverName, errTooMany)
	}
	ok, _, err := s.txn(ops, s.read(ctx))
	if err == nil && !ok {
		err = errShortTxn
	}
	if err != nil {
		return s.wrap(op, err, true)
	}
	return nil
}
