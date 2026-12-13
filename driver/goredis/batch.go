package goredis

import (
	"context"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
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
	pipe := s.client.Pipeline()
	commands := make([]*redis.SliceCmd, 0, len(groups))
	for _, group := range groups {
		grouped := make([]string, len(group))
		for i, at := range group {
			grouped[i] = keys[at]
		}
		commands = append(commands, pipe.MGet(ctx, grouped...))
	}

	// The pipeline's own error is the first of its commands' errors, so it is
	// read off the commands below instead: a failure of the whole pipeline is
	// set on every command in it and a failure of one is set on that one, and
	// both then reach the caller per key, which is what a batch owes.
	replies, _ := pipe.Exec(ctx)
	if len(replies) != len(groups) {
		return nil, nil, nil, s.misaligned(op)
	}

	values = make([]string, len(keys))
	found = make([]bool, len(keys))
	errs = make([]error, len(keys))
	for i, group := range groups {
		messages, replyErr := commands[i].Result()
		if replyErr != nil {
			// The whole request failed, so every key in it failed. Marking
			// them one at a time is what lets a caller see which half of a
			// cluster answered.
			wrapped := s.wrap(ctx, op, replyErr, false, true)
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
			value, ok := mgetValue(messages[j])
			if !ok {
				// The element is the protocol's null, which is a miss, or it
				// is a shape MGET does not produce. Both are reported as the
				// key not being there rather than as a failure: MGET has no
				// per-key error, so anything that is not a value is the
				// absence of one.
				continue
			}
			values[at], found[at] = value, true
		}
	}
	return values, found, errs, nil
}

// mgetValue reads one element of an MGET reply.
//
// The client library hands back the decoded reply rather than a typed result
// per key, so an element is a string for a key that is there and nil for one
// that is not. A driver that asserted the string type would panic on the miss,
// which is the ordinary case.
func mgetValue(element any) (string, bool) {
	switch v := element.(type) {
	case string:
		return v, true
	case []byte:
		return string(v), true
	default:
		return "", false
	}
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

	if chunks, ok := s.msetChunks(items); ok {
		pipe := s.client.Pipeline()
		commands := make([]*redis.Cmd, 0, len(chunks))
		for _, chunk := range chunks {
			args := make([]any, 0, 1+2*(chunk[1]-chunk[0]))
			args = append(args, "MSET")
			for at := chunk[0]; at < chunk[1]; at++ {
				args = append(args, items[at].Key, items[at].Value)
			}
			commands = append(commands, s.queueWrite(ctx, pipe, args...))
		}
		replies, _ := pipe.Exec(ctx)
		if len(replies) != len(commands) {
			return s.misaligned(iqkvs.OpSetMany)
		}
		errs := make([]error, len(items))
		for i, cmd := range commands {
			if err := cmd.Err(); err != nil {
				// One MSET covers a whole chunk, and a chunk that failed
				// failed for every item in it.
				wrapped := s.wrap(ctx, iqkvs.OpSetMany, err, true, true)
				for at := chunks[i][0]; at < chunks[i][1]; at++ {
					errs[at] = wrapped
				}
			}
		}
		return driverutil.CollectBatchErrors(errs)
	}

	pipe := s.client.Pipeline()
	commands := make([]*redis.Cmd, len(items))
	for i, item := range items {
		// The expiry cannot be refused here, because validateItems has already
		// refused every batch carrying one that would be.
		millis, _ := expiryFor(iqkvs.OpSetMany, item.TTL, false)
		commands[i] = s.queueWrite(ctx, pipe, setArgs(item.Key, item.Value, setOptions{expiryMillis: millis})...)
	}
	replies, _ := pipe.Exec(ctx)
	if len(replies) != len(commands) {
		return s.misaligned(iqkvs.OpSetMany)
	}
	errs := make([]error, len(items))
	for i, cmd := range commands {
		if err := cmd.Err(); err != nil {
			errs[i] = s.wrap(ctx, iqkvs.OpSetMany, err, true, true)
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
	pipe := s.client.Pipeline()
	commands := make([]*redis.Cmd, 0, len(groups))
	for _, group := range groups {
		grouped := make([]string, len(group))
		for i, at := range group {
			grouped[i] = keys[at]
		}
		commands = append(commands, s.queueWrite(ctx, pipe, s.deleteArgs(grouped...)...))
	}

	replies, _ := pipe.Exec(ctx)
	if len(replies) != len(commands) {
		return s.misaligned(iqkvs.OpDeleteMany)
	}
	errs := make([]error, len(keys))
	for i, cmd := range commands {
		if err := cmd.Err(); err != nil {
			wrapped := s.wrap(ctx, iqkvs.OpDeleteMany, err, true, true)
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
		args := make([]any, 0, 1+2*len(items))
		args = append(args, "MSET")
		for _, item := range items {
			args = append(args, item.Key, item.Value)
		}
		err := s.write(ctx, args...).Err()
		return s.wrap(ctx, iqkvs.OpSetMany, err, true, true)
	}
	return s.transaction(ctx, iqkvs.OpSetMany, func(pipe redis.Pipeliner) []*redis.Cmd {
		commands := make([]*redis.Cmd, len(items))
		for i, item := range items {
			// The expiry cannot be refused here, because validateItems has
			// already refused every batch carrying one that would be. Zero
			// means the item has none, and setArgs then writes it without PX:
			// PX takes a positive number of milliseconds, so a batch that sent
			// PX 0 for the items that carry no expiry would be refused whole
			// by the server and write nothing at all.
			millis, _ := expiryFor(iqkvs.OpSetMany, item.TTL, false)
			commands[i] = s.queueWrite(ctx, pipe, setArgs(item.Key, item.Value, setOptions{expiryMillis: millis})...)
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
	err := s.write(ctx, s.deleteArgs(keys...)...).Err()
	return s.wrap(ctx, iqkvs.OpDeleteMany, err, true, true)
}

// transaction runs commands between MULTI and EXEC.
//
// It is here because there is no single command that writes several values with
// their expiries. The client library's transactional pipeline holds one
// connection for the batch and routes the whole of it to the node that owns the
// keys, which the caller has already been held to being one of.
//
// What the caller is owed afterwards is not "did the pipeline succeed" but
// which of three things happened, because they mean different things to a
// caller who promised their user that every item would be stored or none:
//
//   - the server refused to queue a command, so it discarded the transaction
//     and nothing was applied;
//   - the server discarded the transaction for its own reasons, so nothing was
//     applied;
//   - the server ran the transaction and a command inside it failed, so some
//     items were stored and some were not, and Redis has no rollback.
//
// Only the third is a promise that did not hold, and only the third must be
// reported as a write that took effect. A driver that read the pipeline's own
// error would report all three the same way.
func (s *Store) transaction(
	ctx context.Context, op iqkvs.Operation,
	build func(redis.Pipeliner) []*redis.Cmd,
) error {
	commands, err := s.commit(ctx, op, build)
	if err != nil {
		return err
	}
	for _, cmd := range commands {
		// A null element is a command that answered "no" rather than one that
		// failed, which is what a conditional write inside a transaction would
		// answer. Nothing built here is conditional, so this is not a failure
		// of the batch.
		if itemErr := cmd.Err(); itemErr != nil && !isMiss(itemErr) {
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

// commit runs commands between MULTI and EXEC and returns them once the server
// has run the transaction. An error is a transaction the server did not run, or
// one nobody can say that of; what each command answered is the caller's to
// read.
func (s *Store) commit(
	ctx context.Context, op iqkvs.Operation,
	build func(redis.Pipeliner) []*redis.Cmd,
) ([]*redis.Cmd, error) {
	pipe := s.client.TxPipeline()
	commands := build(pipe)
	replies, err := pipe.Exec(ctx)

	switch {
	case errors.Is(err, redis.TxFailedErr):
		// EXEC answered with the protocol's null, which is a transaction the
		// server discarded. Nothing here watches a key, so this is a server
		// doing something this driver did not ask for; nothing was applied
		// either way.
		return nil, driverutil.Wrap(op, driverName, errTransactionDiscarded,
			driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryImmediate})
	case redis.HasErrorPrefix(err, "EXECABORT"):
		// A command was refused at queueing time, or EXEC itself was, so the
		// server abandoned the whole transaction. Nothing was applied, which
		// is the one thing the caller needs to know.
		//
		// A command the server would not queue is reported as the refusal it
		// is, whatever it is, as the other Redis driver reports it and as a
		// single write meeting it is: a batch refused for the memory limit is
		// full, one refused for its credentials is invalid, and one refused
		// for a condition that clears is as retryable as the write, with a
		// breaker or a failover looking at the same backend in trouble. EXEC
		// refused itself for a condition that clears is reported the same way,
		// and for anything else as the discarded transaction it is.
		if refusal := refusedWhenQueued(commands); refusal != nil {
			return nil, s.wrap(ctx, op, refusal, true, false)
		}
		if refusedUntilItClears(err.Error()) {
			return nil, s.wrap(ctx, op, err, true, false)
		}
		return nil, driverutil.Wrap(op, driverName,
			fmt.Errorf("%w: %w", errTransactionDiscarded, s.cfg.scrub(err)),
			driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryImmediate})
	case err != nil && !errors.As(err, new(redis.Error)):
		// The pipeline never completed, which is a transport failure. Whether
		// the server ran the transaction is exactly what nothing here can say.
		return nil, s.wrap(ctx, op, err, true, true)
	}
	if len(replies) != len(commands) {
		// A reply with a different number of items from the number of queued
		// commands cannot be attributed to them. The server ran EXEC, so the
		// commands ran; which of them took effect is what nothing here can
		// say, and that is what ambiguous means.
		return nil, driverutil.Wrap(op, driverName, errMisalignedReply,
			driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever, Ambiguous: true})
	}

	return commands, nil
}

// refusedWhenQueued returns the server's refusal of the first command of a
// discarded transaction that it would not queue, or nil where it queued them
// all and refused EXEC itself.
//
// go-redis answers a discarded transaction with EXEC's reply, which says only
// that there were earlier errors when a command was refused as it was queued;
// that command's own refusal is recorded on the command, and every other
// command carries EXEC's reply. The server ran none of them, so a command's
// own error here can only be the refusal to queue it.
func refusedWhenQueued(commands []*redis.Cmd) error {
	for _, cmd := range commands {
		if err := cmd.Err(); err != nil && !redis.HasErrorPrefix(err, "EXECABORT") {
			return err
		}
	}
	return nil
}

// msetChunks returns the chunks a batch can be written as MSET in, and reports
// false when the batch cannot take that form.
//
// MSET carries no expiry and reaches one node, so a batch with an expiry or one
// that spans slots is written a key at a time instead. Both forms are sent
// together, so the difference is in what the server applies at once rather than
// in how long the caller waits.
func (s *Store) msetChunks(items []iqkvs.SetItem) ([][2]int, bool) {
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
	return driverutil.Chunk(len(items), s.cfg.MaxKeysPerRequest), true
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
