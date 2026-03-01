package goredis

import (
	"context"
	"iter"
	"sort"
	"sync"

	"github.com/redis/go-redis/v9"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// Scan yields the entries matching o.
//
// A sequence cannot report an error before iteration begins, so an option this
// store cannot honour is yielded as the first and only element with a non-nil
// error. Refusing rather than ignoring is the whole point: a reverse
// enumeration that silently ran forwards would produce results that look right
// and are not.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		s.enumerate(ctx, o, func(key string, value []byte, found bool) bool {
			if o.Values && !found {
				// The key was in the keyspace when the cursor passed it and
				// its value was gone by the time the values were read, which
				// is one of the ways this backend's enumeration may miss a
				// key. Yielding the key with no value would read as an empty
				// value, which is a different thing and one a caller would act
				// on, so the entry is dropped instead.
				return true
			}
			entry := iqkvs.ScanEntry{Key: key}
			if o.Values {
				entry.Value = value
			}
			return yield(entry, nil)
		}, func(err error) {
			yield(iqkvs.ScanEntry{}, err)
		})
	}
}

// Keys yields only the keys matching o, so that a caller who does not need
// values does not pay for transferring them.
func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	o.Values = false
	return func(yield func(string, error) bool) {
		s.enumerate(ctx, o, func(key string, _ []byte, _ bool) bool {
			return yield(key, nil)
		}, func(err error) {
			yield("", err)
		})
	}
}

// pager yields one page of keys and the cursor to ask for the next, which is
// what one node's SCAN is from this driver's point of view.
//
// It is a function rather than the command itself so that the walk below can be
// driven by a scripted pager. Everything that makes an enumeration hard is in
// the walk, not in the command: the pages, the bound, the duplicate
// suppression and the early exit. A server whose SCAN answers everything in one
// page, which every in-process Redis does, exercises none of it.
type pager func(ctx context.Context, cursor uint64) (keys []string, next uint64, err error)

// enumerate walks the keyspace once, handing each entry to visit and each
// failure to fail.
//
// It is one walk shared by both sequence shapes because the interesting parts
// are the same: the options this store refuses, the per-node cursors, the
// duplicate suppression and the bound. Writing it twice is how one of the two
// comes to enumerate without a limit.
func (s *Store) enumerate(
	ctx context.Context, o iqkvs.ScanOptions,
	visit func(key string, value []byte, found bool) bool,
	fail func(error),
) {
	if err := s.scanOptions(ctx, o); err != nil {
		fail(err)
		return
	}

	sources, err := s.pagers(ctx, matchPattern(o.Prefix), s.scanCount(o))
	if err != nil {
		fail(err)
		return
	}
	s.walk(ctx, o, sources, visit, fail)
}

// scanCount is the COUNT one SCAN asks for.
//
// Redis reads COUNT as a hint about how much work one call may do rather than
// as a page size, so it decides the number of round trips and not the answer. A
// low value turns an enumeration into many calls and a high one can occupy the
// server for the whole of one, which is why the caller can set it and why there
// is a default rather than nothing.
func (s *Store) scanCount(o iqkvs.ScanOptions) int64 {
	if o.BatchSize > 0 {
		return int64(o.BatchSize)
	}
	return int64(s.cfg.ScanBatchSize)
}

// pagers returns one page source per server holding a copy of the keyspace.
//
// MATCH and COUNT are both applied by the server, which is what the scan
// descriptor's ServerSide means: a prefix scan does not transfer the keys it
// discards.
func (s *Store) pagers(ctx context.Context, pattern string, count int64) ([]pager, error) {
	nodes, err := s.primaries(ctx, iqkvs.OpScan)
	if err != nil {
		return nil, err
	}
	out := make([]pager, 0, len(nodes))
	for _, node := range nodes {
		out = append(out, func(ctx context.Context, cursor uint64) ([]string, uint64, error) {
			keys, next, err := node.Scan(ctx, cursor, pattern, count).Result()
			if err != nil {
				return nil, 0, s.wrap(ctx, iqkvs.OpScan, err, false, true)
			}
			return keys, next, nil
		})
	}
	return out, nil
}

// primaries returns the servers whose keyspaces together hold this store's keys
// exactly once, in a stable order.
//
// Outside a cluster there is one, and it is this store's client: go-redis
// connects a plain client to one address, and a failover client to whichever
// address the sentinels named, so there is no second copy of the keyspace for
// this driver to enumerate twice. That is where this differs from the other
// Redis driver, whose library holds a connection per server it has discovered
// and which therefore has to ask each of them which role it is playing. The
// difference is in how the set is found rather than in what the set is.
//
// Inside a cluster the client library knows the topology and reports the
// masters, which is the same set and is why no ROLE is issued here either. A
// replica holds a copy of its primary's keys, so a per-server command issued to
// all of them would count every key once per copy, enumerate it once per copy,
// and, for the one command here that writes, be refused by the replicas with
// READONLY. None of those is what the caller asked for, and the count is a
// number that looks entirely plausible while being the truth multiplied by the
// replication factor.
//
// The order is the addresses sorted rather than the topology's, so that two
// runs of one enumeration visit the servers in the same order and a test
// comparing them is comparing the store rather than the runtime.
func (s *Store) primaries(ctx context.Context, op iqkvs.Operation) ([]redis.Cmdable, error) {
	cluster, isCluster := s.client.(*redis.ClusterClient)
	if !isCluster {
		return []redis.Cmdable{s.client}, nil
	}

	// ForEachMaster calls its function once per master and does so
	// concurrently, so the collection is guarded. What is collected is a
	// handle rather than a result, because the enumeration below holds a
	// cursor per node across many calls and a callback cannot.
	var (
		mu    sync.Mutex
		found []*redis.Client
	)
	err := cluster.ForEachMaster(ctx, func(_ context.Context, node *redis.Client) error {
		mu.Lock()
		defer mu.Unlock()
		found = append(found, node)
		return nil
	})
	if err != nil {
		return nil, s.wrap(ctx, op, err, false, true)
	}
	sort.Slice(found, func(i, j int) bool {
		return found[i].Options().Addr < found[j].Options().Addr
	})
	out := make([]redis.Cmdable, 0, len(found))
	for _, node := range found {
		out = append(out, node)
	}
	return out, nil
}

// walk drives the page sources to exhaustion, or to the caller's bound.
func (s *Store) walk(
	ctx context.Context, o iqkvs.ScanOptions, sources []pager,
	visit func(key string, value []byte, found bool) bool,
	fail func(error),
) {
	var seen map[string]struct{}
	if o.Dedup {
		// The cost is a key's worth of memory per distinct key yielded, which
		// the descriptor's MayDuplicate makes a caller's choice rather than
		// this driver's.
		seen = make(map[string]struct{})
	}
	yielded := 0

	for _, next := range sources {
		cursor := uint64(0)
		for {
			if err := ctx.Err(); err != nil {
				fail(driverutil.Wrap(iqkvs.OpScan, driverName, err, driverutil.Classify(err, false, false)))
				return
			}

			keys, cursor2, err := next(ctx, cursor)
			if err != nil {
				fail(err)
				return
			}
			cursor = cursor2

			if seen != nil {
				keys = suppressSeen(keys, seen)
			}
			if len(keys) > 0 {
				if !s.yieldPage(ctx, o, keys, &yielded, visit, fail) {
					return
				}
			}
			if !o.Unbounded && yielded >= o.Limit {
				return
			}
			if cursor == 0 {
				break
			}
		}
	}
}

// yieldPage hands one page of keys to the consumer, reading their values first
// when the caller asked for them.
//
// It reports false when the enumeration should stop, which is either the
// consumer breaking out or the bound being reached.
func (s *Store) yieldPage(
	ctx context.Context, o iqkvs.ScanOptions, keys []string, yielded *int,
	visit func(key string, value []byte, found bool) bool,
	fail func(error),
) bool {
	if !o.Unbounded && len(keys) > o.Limit-*yielded {
		keys = keys[:o.Limit-*yielded]
	}

	var (
		values []string
		found  []bool
	)
	if o.Values {
		var errs []error
		var err error
		values, found, errs, err = s.mget(ctx, iqkvs.OpScan, keys)
		if err != nil {
			fail(err)
			return false
		}
		if batchErr := driverutil.CollectBatchErrors(errs); batchErr != nil {
			fail(driverutil.Wrap(iqkvs.OpScan, driverName, batchErr,
				driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff}))
			return false
		}
	}

	for i, key := range keys {
		var (
			value []byte
			ok    bool
		)
		if o.Values && found[i] {
			value, ok = []byte(values[i]), true
		}
		if !visit(key, value, ok) {
			return false
		}
		*yielded++
	}
	return true
}

// suppressSeen removes the keys this enumeration has already yielded.
func suppressSeen(keys []string, seen map[string]struct{}) []string {
	out := keys[:0]
	for _, key := range keys {
		if _, already := seen[key]; already {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, key)
	}
	return out
}

// scanOptions refuses the enumerations this store cannot perform.
//
// Each refusal is a capability this driver does not claim, and refusing by name
// is the explicit-capability rule from the other end: a store that quietly ignored Reverse
// would answer a question that was never asked.
func (s *Store) scanOptions(ctx context.Context, o iqkvs.ScanOptions) error {
	if err := s.guard(ctx, iqkvs.OpScan); err != nil {
		return err
	}
	if err := o.Validate(); err != nil {
		return err
	}
	switch {
	case o.Direction == iqkvs.Reverse:
		return unsupportedScan(errNoOrderedScan)
	case o.Start != "" || o.End != "":
		return unsupportedScan(errNoRangeScan)
	case o.Consistent:
		return unsupportedScan(errNoConsistentScan)
	case o.Cursor != "":
		return unsupportedScan(errNoResumableScan)
	}
	if o.Prefix != "" {
		// An empty prefix means the whole scope rather than the empty key, so
		// only a prefix somebody wrote is held to the key rules.
		return s.validateKey(iqkvs.OpScan, o.Prefix)
	}
	return nil
}

// Len returns the number of entries, which is DBSIZE summed over the primaries.
//
// It is an estimate rather than an exact count, which is why the descriptor
// does not claim an exact length: DBSIZE counts the keys the server still holds,
// including ones whose expiry has passed and which it has not yet reclaimed.
func (s *Store) Len(ctx context.Context) (int64, error) {
	if err := s.guard(ctx, iqkvs.OpLen); err != nil {
		return 0, err
	}
	nodes, err := s.primaries(ctx, iqkvs.OpLen)
	if err != nil {
		return 0, err
	}
	var total int64
	for _, node := range nodes {
		n, err := node.DBSize(ctx).Result()
		if err != nil {
			return 0, s.wrap(ctx, iqkvs.OpLen, err, false, true)
		}
		total += n
	}
	return total, nil
}

// Bytes returns the documented unknown.
//
// Redis can report how much memory the server is using and not how much this
// store's scope is using, and reporting the server's figure would be reporting
// somebody else's number. Minus one says so; the descriptor reports the
// capability as unknown so that a caller who must have a byte count is refused
// rather than given one that is always the same.
func (s *Store) Bytes(ctx context.Context) (int64, error) {
	if err := s.guard(ctx, iqkvs.OpBytes); err != nil {
		return -1, err
	}
	return -1, nil
}

// DeletePrefix removes every key beginning with prefix.
//
// It is the scoped removal this driver has, and the reason it has no Clear.
// This store's scope is the database it selected, which it shares with whatever
// else the operator put there, so a Clear would remove keys this store never
// wrote; the portable contract for one is that it removes what the store is
// responsible for. A prefix is a scope that exists, it is what the namespace
// wrapper clears itself by, and emptying the whole database is [Store.FlushDB],
// which is named after the command and refused unless Config.AllowFlush permits
// it.
//
// An empty prefix is refused for the same reason: it matches every key, so it
// is the database rather than a scope within it.
//
// The keys are removed in batches as they are found rather than collected
// first, because collecting first turns removing a large prefix into holding
// all of it in memory.
func (s *Store) DeletePrefix(ctx context.Context, prefix string) error {
	if err := s.guard(ctx, iqkvs.OpDelete); err != nil {
		return err
	}
	if prefix == "" {
		return driverutil.Invalid(iqkvs.OpDelete, driverName, errUnscopedDelete)
	}

	batch := make([]string, 0, s.cfg.MaxKeysPerRequest)
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		err := s.DeleteMany(ctx, batch)
		batch = batch[:0]
		return err
	}

	for key, err := range s.Keys(ctx, iqkvs.ScanOptions{Prefix: prefix, Unbounded: true}) {
		if err != nil {
			return err
		}
		batch = append(batch, key)
		if len(batch) < cap(batch) {
			continue
		}
		if err := flush(); err != nil {
			return err
		}
	}
	return flush()
}

// FlushDB empties the whole database in one command.
//
// It is named after the command it issues rather than after the portable
// operation, because what it empties is the database and not a scope within it:
// every key it holds goes, including the ones this store did not write. That is
// why this driver has no Clear, and why this is refused unless the
// configuration says otherwise in a line a reviewer can see.
//
// Its errors name the clear operation, because that is the portable name for
// removing everything in a scope and this removes everything in the widest one
// there is. What this driver does not have is the Clear method, not the idea.
func (s *Store) FlushDB(ctx context.Context) error {
	if err := s.guard(ctx, iqkvs.OpClear); err != nil {
		return err
	}
	if !s.cfg.AllowFlush {
		return driverutil.Invalid(iqkvs.OpClear, driverName, errFlushNotAllowed)
	}
	// The primaries, because a replica refuses a write with READONLY and
	// empties itself when its primary tells it to.
	nodes, err := s.primaries(ctx, iqkvs.OpClear)
	if err != nil {
		return err
	}
	for _, node := range nodes {
		if err := node.FlushDB(ctx).Err(); err != nil {
			return s.wrap(ctx, iqkvs.OpClear, err, true, true)
		}
	}
	return nil
}

// NewIterator returns a cursor-shaped enumeration over the entries matching o.
//
// Both shapes ship because both have real users, and this one can do what a
// sequence cannot: refuse an invalid option before the enumeration starts,
// rather than yielding the refusal as the first element. The enumeration behind
// it is the same one Scan runs, so the two cannot disagree about what this
// backend enumerates.
//
// The iterator holds a goroutine driving the sequence, so it must be closed
// even when the enumeration ran to completion.
func (s *Store) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	if err := s.scanOptions(ctx, o); err != nil {
		return nil, err
	}
	return iqkvs.IterSeq(s.Scan(ctx, o)), nil
}
