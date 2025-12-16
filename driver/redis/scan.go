package redis

import (
	"context"
	"iter"
	"sort"
	"strings"

	"github.com/redis/rueidis"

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

// scanCommand builds one node's SCAN.
//
// MATCH and COUNT are both applied by the server, which is what the scan
// descriptor's ServerSide means: a prefix scan does not transfer the keys it
// discards.
func (s *Store) scanCommand(node rueidis.Client, pattern string, cursor uint64, count int64) rueidis.Completed {
	return node.B().Scan().Cursor(cursor).Match(pattern).Count(count).Build()
}

// pagers returns one page source per server holding a copy of the keyspace.
//
// A cluster is enumerated server by server, because a cursor belongs to the
// server that issued it, and the servers are the primaries rather than every
// connection the client library holds: a replica answers SCAN with its master's
// keys, so a source per replica would yield every key again.
func (s *Store) pagers(ctx context.Context, pattern string, count int64) ([]pager, error) {
	nodes, err := s.primaries(ctx, iqkvs.OpScan)
	if err != nil {
		return nil, err
	}
	out := make([]pager, 0, len(nodes))
	for _, node := range nodes {
		out = append(out, func(ctx context.Context, cursor uint64) ([]string, uint64, error) {
			page, err := node.Do(ctx, s.scanCommand(node, pattern, cursor, count)).AsScanEntry()
			if err != nil {
				return nil, 0, s.wrap(iqkvs.OpScan, err, false, true)
			}
			return page.Elements, page.Cursor, nil
		})
	}
	return out, nil
}

// primaries returns the servers whose keyspaces together hold this store's keys
// exactly once, in a stable order.
//
// The client library's node set is every connection it holds, which on a
// cluster, and on a replicated deployment read through replicas, is the
// primaries and their replicas together. A replica holds a copy of its
// primary's keys, so a per-server command issued to all of them counts every
// key once per copy, enumerates it once per copy, and, for the one command here
// that writes, is refused by the replicas with READONLY. None of those is what
// the caller asked for, and the count is a number that looks entirely plausible
// while being the truth multiplied by the replication factor.
//
// Which connection is which is not something the client library reports: it
// deliberately keeps no role on a connection, because one server can hold both
// roles at once. So the servers are asked. A deployment the library gives one
// connection to is one server whatever role it is playing, its keys are held
// nowhere else this store can see, and nothing is asked at all.
//
// A server that will not say which it is fails the operation rather than being
// guessed at. Counting it would over-count and dropping it would under-count,
// and a number that is wrong while looking right is the failure this driver is
// written to avoid.
//
// The order is the addresses sorted rather than the map's, so that two runs of
// one enumeration visit the servers in the same order and a test comparing them
// is comparing the store rather than the runtime.
func (s *Store) primaries(ctx context.Context, op iqkvs.Operation) ([]rueidis.Client, error) {
	held := s.client.Nodes()
	addresses := make([]string, 0, len(held))
	for address := range held {
		addresses = append(addresses, address)
	}
	sort.Strings(addresses)

	all := make([]rueidis.Client, 0, len(addresses))
	for _, address := range addresses {
		if client := held[address]; client != nil {
			all = append(all, client)
		}
	}
	if len(all) < 2 {
		return all, nil
	}

	out := make([]rueidis.Client, 0, len(all))
	for _, client := range all {
		replica, err := isReplica(ctx, client)
		if err != nil {
			return nil, s.wrap(op, err, false, true)
		}
		if !replica {
			out = append(out, client)
		}
	}
	return out, nil
}

// isReplica asks one server which role it is playing.
//
// ROLE is read-only, it is answered by every server in this driver's version
// window, and the role is its first element. A reply whose shape is not the
// documented one is read as a primary, because dropping a server whose keys
// nobody else holds loses them from every enumeration.
func isReplica(ctx context.Context, client rueidis.Client) (bool, error) {
	reply, err := client.Do(ctx, client.B().Role().Build()).ToArray()
	if err != nil {
		return false, err
	}
	if len(reply) == 0 {
		return false, nil
	}
	role, err := reply[0].ToString()
	if err != nil {
		return false, err
	}
	// Both spellings are accepted: "slave" is what the command answers and what
	// the protocol documents, and "replica" is the word every other part of the
	// server has moved to.
	return strings.EqualFold(role, "slave") || strings.EqualFold(role, "replica"), nil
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
// The primaries rather than every server the client library is connected to,
// because a replica answers DBSIZE with a copy of its primary's keyspace and
// adding that in would multiply the answer by the replication factor.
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
		n, err := node.Do(ctx, node.B().Dbsize().Build()).AsInt64()
		if err != nil {
			return 0, s.wrap(iqkvs.OpLen, err, false, true)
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
		if err := node.Do(ctx, node.B().Flushdb().Build()).Error(); err != nil {
			return s.wrap(iqkvs.OpClear, err, true, true)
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
