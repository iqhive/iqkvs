package redis

import (
	"context"
	"fmt"

	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/rediswire"
)

// GetMany reads several keys in one operation.
//
// The results come back in the order the keys were given, duplicates included,
// so that a caller can match them to the input by position. A per-key failure
// is in that key's result rather than in the returned error, which covers the
// batch as a whole.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	if err := s.guard(ctx, iqkvs.OpGetMany); err != nil {
		return dst, err
	}
	for _, key := range keys {
		// A key the published limits refuse is a mistake in the call rather
		// than the failure of one item, and nothing is sent for any of them.
		if err := s.validateKey(iqkvs.OpGetMany, key); err != nil {
			return dst, err
		}
	}
	if len(keys) == 0 {
		return dst, nil
	}

	values, found, errs, err := s.mget(ctx, iqkvs.OpGetMany, keys)
	if err != nil {
		return dst, err
	}
	for i, key := range keys {
		result := iqkvs.GetResult{Key: key, Found: found[i], Err: errs[i]}
		if found[i] {
			result.Value = []byte(values[i])
		}
		dst = append(dst, result)
	}
	return dst, driverutil.CollectBatchErrors(errs)
}

// mget reads a list of keys with MGET, returning one answer per position.
//
// In a cluster the keys are grouped by slot first, because MGET is one command
// and one command reaches one node; the groups are then sent together, so a
// batch spanning twenty nodes costs one round trip's worth of waiting rather
// than twenty. Outside a cluster the grouping is only the split into requests.
//
// The returned error is a failure of the whole call. A failure of one request,
// or of one key within it, is in the per-position errors instead.
func (s *Store) mget(ctx context.Context, op iqkvs.Operation, keys []string) (
	values []string, found []bool, errs []error, err error,
) {
	groups := s.groupBySlot(keys)
	commands := make([]rueidis.Completed, 0, len(groups))
	for _, group := range groups {
		grouped := make([]string, len(group))
		for i, at := range group {
			grouped[i] = keys[at]
		}
		commands = append(commands, s.client.B().Mget().Key(grouped...).Build())
	}

	replies := s.client.DoMulti(ctx, commands...)
	if len(replies) != len(groups) {
		return nil, nil, nil, s.misaligned(op)
	}

	values = make([]string, len(keys))
	found = make([]bool, len(keys))
	errs = make([]error, len(keys))
	for i, group := range groups {
		messages, replyErr := replies[i].ToArray()
		if replyErr != nil {
			// The whole request failed, so every key in it failed. Marking
			// them one at a time is what lets a caller see which half of a
			// cluster answered.
			wrapped := s.wrap(op, replyErr, false, true)
			for _, at := range group {
				errs[at] = wrapped
			}
			continue
		}
		if len(messages) != len(group) {
			// A reply that has lost or reordered an item would attribute one
			// key's value to another, which is a correctness problem rather
			// than a formatting one.
			wrapped := s.misaligned(op)
			for _, at := range group {
				errs[at] = wrapped
			}
			continue
		}
		for j, at := range group {
			value, itemErr := messages[j].ToString()
			switch {
			case isMiss(itemErr):
			case itemErr != nil:
				errs[at] = s.wrap(op, itemErr, false, true)
			default:
				values[at], found[at] = value, true
			}
		}
	}
	return values, found, errs, nil
}

// SetMany writes several keys.
//
// It is not indivisible: [Store.AtomicSetMany] is, and it has rules this does
// not. A batch with no expiries that is already within one scope is one MSET; a
// batch with expiries, or one spanning slots, is the individual writes sent
// together, which costs the same round trip and applies them one at a time.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := s.guard(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}
	if err := s.validateItems(iqkvs.OpSetMany, items); err != nil {
		return err
	}
	if len(items) == 0 {
		return nil
	}

	if commands, ok := s.msetCommands(items); ok {
		replies := s.client.DoMulti(ctx, commands...)
		if len(replies) != len(commands) {
			return s.misaligned(iqkvs.OpSetMany)
		}
		errs := make([]error, len(items))
		for i, reply := range replies {
			if err := reply.Error(); err != nil {
				// One MSET covers a whole chunk, and a chunk that failed
				// failed for every item in it.
				wrapped := s.wrap(iqkvs.OpSetMany, err, true, true)
				for _, at := range s.chunkRange(len(items), i) {
					errs[at] = wrapped
				}
			}
		}
		return driverutil.CollectBatchErrors(errs)
	}

	commands := make([]rueidis.Completed, len(items))
	for i, item := range items {
		// The expiry cannot be refused here, because validateItems has already
		// refused every batch carrying one that would be.
		millis, _ := expiryFor(iqkvs.OpSetMany, item.TTL, false)
		commands[i] = s.setCommand(item.Key, item.Value, setOptions{expiryMillis: millis})
	}
	replies := s.client.DoMulti(ctx, commands...)
	if len(replies) != len(commands) {
		return s.misaligned(iqkvs.OpSetMany)
	}
	errs := make([]error, len(items))
	for i, reply := range replies {
		if err := reply.Error(); err != nil {
			errs[i] = s.wrap(iqkvs.OpSetMany, err, true, true)
		}
	}
	return driverutil.CollectBatchErrors(errs)
}

// DeleteMany removes several keys.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	if err := s.guard(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}
	for _, key := range keys {
		if err := s.validateKey(iqkvs.OpDeleteMany, key); err != nil {
			return err
		}
	}
	if len(keys) == 0 {
		return nil
	}

	groups := s.groupBySlot(keys)
	commands := make([]rueidis.Completed, 0, len(groups))
	for _, group := range groups {
		grouped := make([]string, len(group))
		for i, at := range group {
			grouped[i] = keys[at]
		}
		commands = append(commands, s.deleteCommand(grouped...))
	}

	replies := s.client.DoMulti(ctx, commands...)
	if len(replies) != len(commands) {
		return s.misaligned(iqkvs.OpDeleteMany)
	}
	errs := make([]error, len(keys))
	for i, reply := range replies {
		if err := reply.Error(); err != nil {
			wrapped := s.wrap(iqkvs.OpDeleteMany, err, true, true)
			for _, at := range groups[i] {
				errs[at] = wrapped
			}
		}
	}
	return driverutil.CollectBatchErrors(errs)
}

// AtomicSetMany stores every item or none.
//
// The scope within which that holds is the deployment's, which is why a batch
// spanning two hash slots is refused by name rather than split: two batches
// that are each indivisible are not one batch that is. A batch with no expiries
// is one MSET, which Redis applies as a single command; a batch carrying one
// anywhere in it is a transaction, because there is no single command that sets
// several values and their expiries.
//
// An expiry is per item, so a batch may carry one on some items and not on
// others, and the items without one are written without an expiry rather than
// with an expiry of nothing.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if err := s.guard(ctx, iqkvs.OpSetMany); err != nil {
		return err
	}
	if err := s.validateItems(iqkvs.OpSetMany, items); err != nil {
		return err
	}
	if len(items) == 0 {
		return nil
	}
	keys := make([]string, len(items))
	expiring := false
	for i, item := range items {
		keys[i] = item.Key
		expiring = expiring || item.TTL > 0
	}
	if err := s.requireOneScope(iqkvs.OpSetMany, keys); err != nil {
		return err
	}

	if !expiring {
		pairs := s.client.B().Mset().KeyValue()
		for _, item := range items {
			pairs = pairs.KeyValue(item.Key, rueidis.BinaryString(item.Value))
		}
		err := s.client.Do(ctx, pairs.Build()).Error()
		return s.wrap(iqkvs.OpSetMany, err, true, true)
	}
	return s.transaction(ctx, iqkvs.OpSetMany, keys[0], func(c rueidis.DedicatedClient) []rueidis.Completed {
		commands := make([]rueidis.Completed, len(items))
		for i, item := range items {
			// The expiry cannot be refused here, because validateItems has
			// already refused every batch carrying one that would be. Zero
			// means the item has none, and setCommandOn then writes it without
			// PX: PX takes a positive number of milliseconds, so a batch that
			// sent PX 0 for the items that carry no expiry would be refused
			// whole by the server and write nothing at all.
			millis, _ := expiryFor(iqkvs.OpSetMany, item.TTL, false)
			commands[i] = setCommandOn(c.B(), item.Key, item.Value, setOptions{expiryMillis: millis})
		}
		return commands
	})
}

// AtomicDeleteMany removes every key or none.
//
// One UNLINK over keys in one scope is a single command, so the indivisibility
// is the server's rather than anything this driver arranges.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	if err := s.guard(ctx, iqkvs.OpDeleteMany); err != nil {
		return err
	}
	for _, key := range keys {
		if err := s.validateKey(iqkvs.OpDeleteMany, key); err != nil {
			return err
		}
	}
	if len(keys) == 0 {
		return nil
	}
	if err := s.requireOneScope(iqkvs.OpDeleteMany, keys); err != nil {
		return err
	}
	err := s.client.Do(ctx, s.deleteCommand(keys...)).Error()
	return s.wrap(iqkvs.OpDeleteMany, err, true, true)
}

// transaction runs commands between MULTI and EXEC on a connection nobody else
// is using.
//
// It is the only place this driver holds a connection to itself, and it is here
// because there is no single command that writes several values with their
// expiries. The connection comes from the pool the configuration sizes, and the
// slot is set on MULTI so that a cluster sends the whole transaction to the node
// that owns the keys, which the caller has already been held to being one of.
func (s *Store) transaction(
	ctx context.Context, op iqkvs.Operation, slotKey string,
	build func(rueidis.DedicatedClient) []rueidis.Completed,
) error {
	var failure error
	err := s.client.Dedicated(func(c rueidis.DedicatedClient) error {
		commands := build(c)
		batch := make([]rueidis.Completed, 0, len(commands)+2)
		batch = append(batch, c.B().Multi().Build().SetSlot(slotKey))
		batch = append(batch, commands...)
		batch = append(batch, c.B().Exec().Build().SetSlot(slotKey))

		replies := c.DoMulti(ctx, batch...)
		if len(replies) != len(batch) {
			failure = s.misaligned(op)
			return nil
		}
		// Everything before EXEC is the queuing. A command the server would
		// not even queue discards the whole transaction, so nothing was
		// applied, which is what the caller needs to know.
		if failure = s.queueFailure(op, replies[:len(replies)-1]); failure != nil {
			return nil
		}
		// EXEC's reply is read by itself, because its own error, its absence
		// and its contents each mean something different.
		failure = s.executed(op, len(commands), replies[len(replies)-1])
		return nil
	})
	if err != nil {
		return s.wrap(op, err, true, true)
	}
	return failure
}

// queueFailure reports the first command before EXEC that the server did not
// answer with QUEUED.
//
// It may be the server's refusal, which means nothing ran. It may equally be the
// connection's failure, because the client library answers every command of a
// batch with that, MULTI included, when the reply it lost was EXEC's. The batch
// was sent whole, so the server may have run it.
func (s *Store) queueFailure(op iqkvs.Operation, queued []rueidis.RedisResult) error {
	for _, reply := range queued {
		if err := reply.Error(); err != nil {
			_, refused := rueidis.IsRedisErr(err)
			return s.wrap(op, err, true, !refused)
		}
	}
	return nil
}

// executed reads what happened inside the transaction, rather than what
// happened to it.
//
// EXEC answers with one reply per queued command, and a command that was queued
// successfully can still fail when it runs: the server rejects a write at its
// memory limit, and it re-checks the access control list, so a rule changed
// between MULTI and EXEC refuses one command of the batch and not the call. In
// both cases EXEC itself succeeds, so a driver that read only EXEC's own reply
// reports that every item was stored while some of them were not. That is the
// exact failure this driver refuses to implement Txn over, and an indivisible
// batch has the same exposure.
//
// There is nothing to undo. Redis applied what it applied, so what is owed to
// the caller is the truth: an error saying the promise did not hold, carrying
// the server's own refusal and marked as a write that took effect, which is
// what stops anything above from treating it as a write that certainly did not.
func (s *Store) executed(op iqkvs.Operation, commands int, exec rueidis.RedisResult) error {
	results, err := s.execReplies(op, commands, exec)
	if err != nil {
		return err
	}
	for i := range results {
		// A null element is a command that answered "no" rather than one that
		// failed, which is what a conditional write inside a transaction would
		// answer. Nothing built here is conditional, so this is not a failure
		// of the batch.
		if itemErr := results[i].Error(); itemErr != nil && !isMiss(itemErr) {
			return s.partlyApplied(op, itemErr)
		}
	}
	return nil
}

// partlyApplied reports a command that failed while the transaction it was in
// ran.
//
// The transaction promised all of it or none and the server applied the rest,
// so the write took effect whatever else is true of it.
func (s *Store) partlyApplied(op iqkvs.Operation, err error) error {
	class := classify(err, true, true)
	class.Ambiguous = true
	return driverutil.Wrap(op, driverName,
		fmt.Errorf("%w: %w", errTransactionPartlyApplied, s.cfg.scrub(err)), class)
}

// execReplies is what each command of a transaction the server ran answered. An
// error is a transaction it did not run, or one nobody can say that of.
func (s *Store) execReplies(
	op iqkvs.Operation, commands int, exec rueidis.RedisResult,
) ([]rueidis.RedisMessage, error) {
	results, err := exec.ToArray()
	switch {
	case isMiss(err):
		// A null EXEC is a transaction the server discarded, which happens
		// where a watched key changed. Nothing here watches, so this is a
		// server doing something this driver did not ask for; nothing was
		// applied either way.
		return nil, driverutil.Wrap(op, driverName, errTransactionDiscarded,
			driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryImmediate})
	case err != nil:
		return nil, s.wrap(op, err, true, true)
	case len(results) != commands:
		// A reply with a different number of items from the number of queued
		// commands cannot be attributed to them. The server ran EXEC, so the
		// commands ran; which of them took effect is what nothing here can
		// say, and that is what ambiguous means.
		return nil, driverutil.Wrap(op, driverName, errMisalignedReply,
			driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever, Ambiguous: true})
	}
	return results, nil
}

// groupBySlot returns the positions of the keys, grouped so that every group
// can be one command and no group is larger than one request carries.
//
// The arithmetic is [rediswire.GroupBySlot], because the grouping is what a
// batch looks like on the wire: how many requests it becomes, which node each
// of them reaches, and therefore how many round trips the caller pays for. Both
// Redis drivers read one copy of it so that the same call is the same
// conversation with the server whichever client library is underneath.
func (s *Store) groupBySlot(keys []string) [][]int {
	return rediswire.GroupBySlot(keys, s.cfg.Cluster, s.cfg.MaxKeysPerRequest)
}

// msetCommands builds the MSET form of a batch, and reports false when the
// batch cannot take it.
//
// MSET carries no expiry and reaches one node, so a batch with an expiry or one
// that spans slots is written a key at a time instead. Both forms are sent
// together, so the difference is in what the server applies at once rather than
// in how long the caller waits.
func (s *Store) msetCommands(items []iqkvs.SetItem) ([]rueidis.Completed, bool) {
	keys := make([]string, len(items))
	for i, item := range items {
		if item.TTL > 0 {
			return nil, false
		}
		keys[i] = item.Key
	}
	if s.cfg.Cluster && !sameSlot(keys) {
		return nil, false
	}

	chunks := driverutil.Chunk(len(items), s.cfg.MaxKeysPerRequest)
	commands := make([]rueidis.Completed, 0, len(chunks))
	for _, chunk := range chunks {
		pairs := s.client.B().Mset().KeyValue()
		for at := chunk[0]; at < chunk[1]; at++ {
			pairs = pairs.KeyValue(items[at].Key, rueidis.BinaryString(items[at].Value))
		}
		commands = append(commands, pairs.Build())
	}
	return commands, true
}

// chunkRange returns the positions one chunk of a batch covers, so that a
// failure of the request can be attributed to every item that was in it.
func (s *Store) chunkRange(total, chunk int) []int {
	chunks := driverutil.Chunk(total, s.cfg.MaxKeysPerRequest)
	if chunk < 0 || chunk >= len(chunks) {
		return nil
	}
	out := make([]int, 0, chunks[chunk][1]-chunks[chunk][0])
	for at := chunks[chunk][0]; at < chunks[chunk][1]; at++ {
		out = append(out, at)
	}
	return out
}

// misaligned reports a pipeline that answered a different number of commands
// from the number it was given.
//
// It cannot happen against a client library that keeps its contract, and it is
// checked because the alternative to checking is a driver that reads past the
// end of a reply slice and panics inside somebody's request handler.
func (s *Store) misaligned(op iqkvs.Operation) error {
	return driverutil.Wrap(op, driverName, errMisalignedReply,
		driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever})
}

// validateItems applies the published limits to a whole batch before anything
// is sent.
func (s *Store) validateItems(op iqkvs.Operation, items []iqkvs.SetItem) error {
	for _, item := range items {
		if err := s.validateWrite(op, item.Key, item.Value); err != nil {
			return err
		}
		if _, err := expiryFor(op, item.TTL, false); err != nil {
			return err
		}
	}
	return nil
}
