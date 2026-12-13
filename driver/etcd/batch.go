package etcd

import (
	"bytes"
	"context"
	"slices"
	"sync"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// GetMany reads several keys, returning one result per key in the order asked.
//
// It is criterion 42 and the two forms differ by more than speed.
// [BatchReadTransaction], the default, reads every key at one revision: the
// first chunk fixes the revision and every chunk after it names the same one,
// so a batch of any size is a single observation of the keyspace.
// [BatchReadConcurrent] issues one request per key with a bounded number in
// flight, and a batch can then contain two keys read at two different moments.
// The descriptor says which form is in force through the support level it gives
// the batch capability, and the package documentation says which is the
// default.
//
// Results are aligned with the input including repeated keys, and a key that
// appears twice gets its own copy of the value rather than a slice shared with
// its twin, because the returned bytes belong to the caller.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	if err := s.guard(ctx, iqkvs.OpGetMany); err != nil {
		return dst, err
	}
	out := resultsFor(keys, dst)
	// Only this batch's share, so that the positions below and the ones a
	// BatchError names are the caller's keys' and not offset by what dst held.
	results := out[len(dst):]
	if len(keys) == 0 {
		return out, nil
	}

	switch s.cfg.BatchReads {
	case BatchReadConcurrent:
		s.getManyConcurrent(ctx, keys, results)
	default:
		if err := s.getManyTransaction(ctx, keys, results); err != nil {
			return out, err
		}
	}
	return out, driverutil.CollectBatchErrors(errorsOf(results))
}

// getManyTransaction reads the batch as transactions of ranges, every chunk
// after the first pinned to the revision the first returned.
//
// The chunking is the transaction limit's, because a transaction is what each
// chunk is, and the pinning is what makes the several chunks one answer. A
// cluster that compacted past the pinned revision between two chunks ends the
// call with [ErrCompacted] rather than answering the rest at a different
// moment.
func (s *Store) getManyTransaction(ctx context.Context, keys []string, results []iqkvs.GetResult) error {
	unique, positions := uniqueKeys(keys)
	revision := int64(0)

	for _, span := range driverutil.Chunk(len(unique), s.cfg.maxTxnOps()) {
		chunk := unique[span[0]:span[1]]
		ops := make([]clientv3.Op, 0, len(chunk))
		for _, key := range chunk {
			if err := s.validateKey(iqkvs.OpGetMany, key); err != nil {
				markPositions(results, positions[key], err)
				continue
			}
			options := s.readOptions()
			if revision > 0 {
				options = append(options, clientv3.WithRev(revision))
			}
			ops = append(ops, clientv3.OpGet(s.native(key), options...))
		}
		if len(ops) == 0 {
			continue
		}

		resp, err := s.client.Txn(ctx).Then(ops...).Commit()
		if err != nil {
			return s.wrap(iqkvs.OpGetMany, err, false, true)
		}
		if revision == 0 {
			revision = resp.Header.Revision
		}
		for _, op := range resp.Responses {
			fillFromRange(s, op.GetResponseRange().GetKvs(), results, positions)
		}
	}
	return nil
}

// getManyConcurrent reads the batch as one request per key, with a bounded
// number in flight.
//
// Bounded because an unbounded fan-out turns a caller's batch of a hundred
// thousand keys into a hundred thousand goroutines and requests, which is a
// different failure from a slow batch.
func (s *Store) getManyConcurrent(ctx context.Context, keys []string, results []iqkvs.GetResult) {
	unique, positions := uniqueKeys(keys)

	var (
		mu      sync.Mutex
		wg      sync.WaitGroup
		tickets = newSemaphore(s.cfg.BatchConcurrency)
	)
	for _, key := range unique {
		if err := s.validateKey(iqkvs.OpGetMany, key); err != nil {
			markPositions(results, positions[key], err)
			continue
		}
		wg.Add(1)
		tickets.acquire()
		go func() {
			defer wg.Done()
			defer tickets.release()

			resp, err := s.client.Get(ctx, s.native(key), s.readOptions()...)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				markPositions(results, positions[key], s.wrap(iqkvs.OpGetMany, err, false, true))
				return
			}
			fillFromRange(s, resp.Kvs, results, positions)
		}()
	}
	wg.Wait()
}

// SetMany writes several items.
//
// It is divisible: a batch larger than Config.MaxKeysPerRequest, or larger than
// the published Limits.MaxBatchBytes, is split into several transactions and
// the split is documented rather than hidden, so a caller who needs the whole
// batch to be indivisible uses [Store.AtomicSetMany]. A key that appears twice
// starts a new chunk, because etcd refuses a transaction that writes one key
// twice, and the effect is then that the last write of a repeated key is the
// one that stands.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := s.guard(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}
	if len(items) == 0 {
		return nil
	}
	for i := range items {
		if err := s.validate(iqkvs.OpSetMany, items[i].Key, items[i].Value); err != nil {
			return err
		}
		if items[i].TTL < 0 {
			return invalid(iqkvs.OpSetMany, iqkvs.ErrInvalidTTL, "a negative expiry is not a request for anything")
		}
	}

	for _, span := range s.writeChunks(len(items),
		func(i int) string { return items[i].Key },
		func(i int) int64 { return int64(len(items[i].Key) + len(items[i].Value)) }) {
		ops, attached, err := s.putOps(ctx, iqkvs.OpSetMany, items[span[0]:span[1]])
		if err != nil {
			return err
		}
		if _, err := s.client.Txn(ctx).Then(ops...).Commit(); err != nil {
			return s.wrap(iqkvs.OpSetMany, err, true, true)
		}
		if err := s.leases.settle(ctx, iqkvs.OpSetMany, attached...); err != nil {
			return err
		}
	}
	return nil
}

// DeleteMany removes several keys, splitting the batch the same way
// [Store.SetMany] does, by count, by bytes and at a repeated key.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	if err := s.guard(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}
	if len(keys) == 0 {
		return nil
	}
	for _, key := range keys {
		if err := s.validateKey(iqkvs.OpDeleteMany, key); err != nil {
			return err
		}
	}

	for _, span := range s.writeChunks(len(keys),
		func(i int) string { return keys[i] },
		func(i int) int64 { return int64(len(keys[i])) }) {
		chunk := keys[span[0]:span[1]]
		ops := make([]clientv3.Op, len(chunk))
		for i, key := range chunk {
			ops[i] = clientv3.OpDelete(s.native(key))
		}
		if _, err := s.client.Txn(ctx).Then(ops...).Commit(); err != nil {
			return s.wrap(iqkvs.OpDeleteMany, err, true, true)
		}
	}
	return nil
}

// AtomicSetMany writes several items indivisibly.
//
// It is one transaction whatever the batch's size, and a batch beyond the
// cluster's operation limit is refused rather than split: two transactions that
// are each indivisible are not one transaction that is, so splitting would
// destroy the property the caller asked for. The limit is Config.MaxTxnOps,
// which the client API cannot read, so a store that did not have it stated
// publishes the default and marks its limits as depending on a configuration
// nobody read.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := s.guard(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}
	if len(items) == 0 {
		return nil
	}
	// The items are validated before the batch is, so that an oversized value
	// is reported as an oversized value rather than as a batch that is too
	// large, which is the same fact stated less usefully.
	for i := range items {
		if err := s.validate(iqkvs.OpSetMany, items[i].Key, items[i].Value); err != nil {
			return err
		}
		if items[i].TTL < 0 {
			return invalid(iqkvs.OpSetMany, iqkvs.ErrInvalidTTL, "a negative expiry is not a request for anything")
		}
	}
	if err := s.checkAtomicBatch(iqkvs.OpSetMany, len(items), atomicBytes(items),
		func(i int) string { return items[i].Key }); err != nil {
		return err
	}

	ops, attached, err := s.putOps(ctx, iqkvs.OpSetMany, items)
	if err != nil {
		return err
	}
	if _, err := s.client.Txn(ctx).Then(ops...).Commit(); err != nil {
		return s.wrap(iqkvs.OpSetMany, err, true, true)
	}
	return s.leases.settle(ctx, iqkvs.OpSetMany, attached...)
}

// AtomicDeleteMany removes several keys indivisibly, under the same limit as
// [Store.AtomicSetMany] and for the same reason.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	if err := s.guard(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}
	if len(keys) == 0 {
		return nil
	}
	for _, key := range keys {
		if err := s.validateKey(iqkvs.OpDeleteMany, key); err != nil {
			return err
		}
	}
	if err := s.checkAtomicBatch(iqkvs.OpDeleteMany, len(keys), keyBytes(keys),
		func(i int) string { return keys[i] }); err != nil {
		return err
	}

	ops := make([]clientv3.Op, len(keys))
	for i, key := range keys {
		ops[i] = clientv3.OpDelete(s.native(key))
	}
	if _, err := s.client.Txn(ctx).Then(ops...).Commit(); err != nil {
		return s.wrap(iqkvs.OpDeleteMany, err, true, true)
	}
	return nil
}

// checkAtomicBatch refuses an indivisible batch the cluster would refuse, and
// one it would accept wrongly.
//
// The size checks are the published limits applied before anything is sent. The
// duplicate check is the one that cannot be worked around: etcd refuses a
// transaction that writes the same key twice, and an indivisible batch cannot
// be split to avoid it, so the caller is told which position is the repeat.
func (s *Store) checkAtomicBatch(op iqkvs.Operation, count int, size int64, keyAt func(int) string) error {
	if count > s.cfg.maxTxnOps() {
		return invalid(op, iqkvs.ErrBatchTooLarge,
			"an indivisible batch is one transaction and this one has more operations than the cluster's limit allows; the divisible call splits, this one cannot")
	}
	if size > s.cfg.maxRequestBytes()-requestOverheadBytes {
		return invalid(op, iqkvs.ErrBatchTooLarge,
			"an indivisible batch is one request and this one is larger than the cluster's request limit")
	}

	seen := make(map[string]struct{}, count)
	for i := range count {
		key := keyAt(i)
		if _, repeated := seen[key]; repeated {
			return invalid(op, iqkvs.ErrInvalidArgument,
				"the batch names one key more than once, which etcd refuses in a single transaction; an indivisible batch cannot be split to avoid it")
		}
		seen[key] = struct{}{}
	}
	return nil
}

// writeChunks splits a divisible batch so that no chunk carries more operations
// than the cluster's limit, more bytes than its request limit, or one key
// twice.
//
// The third rule is etcd's: a transaction that writes a key twice is refused.
// Starting a new chunk at the repeat keeps the caller's order, so the last
// write of a repeated key is the one that stands, which is what a caller
// writing the same key twice in one batch means.
//
// The second rule is the published Limits.MaxBatchBytes, and splitting on it is
// what makes the number mean the same thing on both halves of the batch
// interface. The indivisible forms refuse a batch beyond it by name, because
// one transaction is one request; a divisible form can honour the same batch by
// sending it as several, and one that chunked by count alone handed the client
// library a request it refuses as a transport failure, so a caller got a
// capacity error with a backoff on it for a batch that would never have fitted
// however long they waited.
//
// An item too large to share a chunk with anything goes in a chunk of its own
// and is sent. It is the same request a single Set of that item would make, so
// the caller gets whatever answer that would have got rather than a refusal
// this driver invented for a batch.
func (s *Store) writeChunks(total int, keyAt func(int) string, sizeAt func(int) int64) [][2]int {
	limit := s.cfg.MaxKeysPerRequest
	if limit <= 0 || limit > s.cfg.maxTxnOps() {
		limit = s.cfg.maxTxnOps()
	}
	budget := s.cfg.maxRequestBytes() - requestOverheadBytes

	var (
		chunks [][2]int
		start  int
		bytes  int64
		seen   = map[string]struct{}{}
	)
	for i := range total {
		key := keyAt(i)
		_, repeated := seen[key]
		size := sizeAt(i)
		if i > start && (repeated || i-start >= limit || bytes+size > budget) {
			chunks = append(chunks, [2]int{start, i})
			start = i
			bytes = 0
			seen = map[string]struct{}{}
		}
		seen[key] = struct{}{}
		bytes += size
	}
	if start < total {
		chunks = append(chunks, [2]int{start, total})
	}
	return chunks
}

// putOps turns items into the write operations one transaction carries,
// attaching whatever lease each item's expiry calls for, and returns the
// attachments for the caller to settle once the transaction is accepted.
//
// The leases are granted before the transaction is built, because a grant is
// itself a request and a transaction cannot contain one. Under a pooled
// strategy a batch whose items share an expiry shares one lease, which is the
// case criterion 41's speed half is about. Under the dedicated one each item is a
// grant of its own, one after another, so the first item's lease has been
// running for every grant after it by the time the batch is accepted. That is
// the interval [leaseSeam.settle] is there for, and a long batch reaches it on
// a cluster of ordinary speed: a hundred and twenty eight items granted at ten
// milliseconds each put more than a second, the default margin, between the
// first grant and the commit.
func (s *Store) putOps(ctx context.Context, op iqkvs.Operation, items []iqkvs.SetItem) ([]clientv3.Op, []attachment, error) {
	ops := make([]clientv3.Op, len(items))
	attached := make([]attachment, len(items))
	for i := range items {
		var err error
		attached[i], err = s.leases.attach(ctx, op, items[i].TTL)
		if err != nil {
			return nil, nil, err
		}
		ops[i] = clientv3.OpPut(s.native(items[i].Key), string(items[i].Value), putOptions(attached[i].lease, false)...)
	}
	return ops, attached, nil
}

// resultsFor appends an empty result per key to the caller's slice, reusing
// its array when that has room.
func resultsFor(keys []string, dst []iqkvs.GetResult) []iqkvs.GetResult {
	dst = slices.Grow(dst, len(keys))
	for _, key := range keys {
		dst = append(dst, iqkvs.GetResult{Key: key})
	}
	return dst
}

// uniqueKeys returns each distinct key once and where each of them belongs in
// the results.
//
// Distinct because a transaction that read one key twice would carry it twice
// on the wire for no gain, and because the concurrent form would issue two
// requests for it. The positions are what keeps the answer aligned with a
// caller's input that repeated a key.
func uniqueKeys(keys []string) ([]string, map[string][]int) {
	positions := make(map[string][]int, len(keys))
	unique := make([]string, 0, len(keys))
	for i, key := range keys {
		if _, seen := positions[key]; !seen {
			unique = append(unique, key)
		}
		positions[key] = append(positions[key], i)
	}
	return unique, positions
}

// fillFromRange writes one range response's entries into every result position
// that asked for them.
func fillFromRange(s *Store, kvs []*mvccpb.KeyValue, results []iqkvs.GetResult, positions map[string][]int) {
	for _, kv := range kvs {
		key, inScope := s.portable(string(kv.Key))
		if !inScope {
			continue
		}
		for n, index := range positions[key] {
			value := kv.Value
			if n > 0 {
				// The second and later positions get their own copy, because
				// the returned bytes belong to the caller and a caller who
				// modified one would otherwise modify the other.
				value = bytes.Clone(kv.Value)
			}
			results[index].Value = value
			results[index].Found = true
		}
	}
}

// markPositions records one error against every position a key occupies.
func markPositions(results []iqkvs.GetResult, positions []int, err error) {
	for _, index := range positions {
		results[index].Err = err
		results[index].Found = false
		results[index].Value = nil
	}
}

// errorsOf collects the per-item errors, which is what turns them into one
// BatchError naming the positions that failed.
func errorsOf(results []iqkvs.GetResult) []error {
	errs := make([]error, len(results))
	for i := range results {
		errs[i] = results[i].Err
	}
	return errs
}

// atomicBytes is roughly how large a batch of writes will be on the wire, for
// the limit check that happens before anything is sent.
func atomicBytes(items []iqkvs.SetItem) int64 {
	var total int64
	for i := range items {
		total += int64(len(items[i].Key) + len(items[i].Value))
	}
	return total
}

// keyBytes is the same for a batch of deletions.
func keyBytes(keys []string) int64 {
	var total int64
	for _, key := range keys {
		total += int64(len(key))
	}
	return total
}
