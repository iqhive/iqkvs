package redis

import (
	"context"
	"math/rand/v2"
	"strconv"

	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// casAttempts is how many times a watched transaction is retried before the
// caller is told that the key is too busy.
//
// It is bounded rather than a loop until the context dies, for the reason
// section 7 gives about an emulated counter: a caller who asked for one
// compare-and-swap is owed an answer, and a strategy that spins until a
// deadline turns somebody else's write rate into this call's latency. Running
// out is a conflict, which is a class a caller can act on.
const casAttempts = 5

// firstVersionBound is the most a new life of a key starts counting from in this
// mode. It stays short of 1e14 for the reason the programs' clock does: an
// earlier release renders a larger version wrongly.
const firstVersionBound = 1 << 46

// firstVersion is where a new life of a key starts counting in this mode.
//
// A key that was removed and created again must not hand out the versions it had
// before, or a caller still holding one swaps against a value it never read. The
// programs start from the server's clock, which they can read inside the write.
// A transaction cannot use a reply in a command it has already queued, so here
// the start is a random one: two lives would have to begin within a few writes
// of each other out of seventy million million.
func firstVersion() int64 {
	return rand.Int64N(firstVersionBound) + 1
}

// watchCAS is candidate (d): WATCH, MULTI and EXEC.
//
// It needs no scripting and runs on every server, which is the whole of its
// case. What it costs is in every method here: a connection nobody else may use
// for the length of an attempt, a read and a write as separate round trips, and
// a retry when somebody changed the key in between.
type watchCAS struct {
	base  *Store
	rep   casRepresentation
	stats *casCounters
}

// newWatchCAS builds candidate (d).
func newWatchCAS(s *Store, versioning bool) *watchCAS {
	rep := repPlain
	if versioning {
		// The version has nowhere else to live: this candidate has no program
		// to put it inside the value with, so it is the key beside it.
		rep = repSidecar
	}
	return &watchCAS{base: s, rep: rep, stats: &casCounters{}}
}

func (w *watchCAS) mode() CASMode          { return CASTransaction }
func (w *watchCAS) versioned() bool        { return w.rep != repPlain }
func (w *watchCAS) reserves() bool         { return w.rep == repSidecar }
func (w *watchCAS) counters() *casCounters { return w.stats }

// support is emulated-strong: the comparison and the write are several commands
// with a watch holding them together, which keeps the indivisibility and is not
// one command.
func (w *watchCAS) support() iqkvs.SupportLevel { return iqkvs.EmulatedStrong }

// native names the commands a swap becomes.
func (w *watchCAS) native() string {
	return "WATCH, the read, MULTI, SET and EXEC on one connection, retried a bounded number of times"
}

// valueOverhead is nothing: this candidate stores the caller's bytes as they
// are.
func (w *watchCAS) valueOverhead(int) int { return 0 }

// decode is the identity: nothing is wrapped around a value here.
func (w *watchCAS) decode(stored []byte) ([]byte, error) { return stored, nil }

// reserved reports a key this candidate keeps for itself.
func (w *watchCAS) reserved(key string) bool { return w.rep == repSidecar && isCompanionKey(key) }

// companions returns the version keys kept beside these keys.
func (w *watchCAS) companions(keys []string) []string {
	if w.rep != repSidecar {
		return nil
	}
	out := make([]string, len(keys))
	for i, key := range keys {
		out[i] = companionKey(key)
	}
	return out
}

// keysFor is the key and, where there is one, its version key.
func (w *watchCAS) keysFor(key string) []string {
	if w.rep == repSidecar {
		return []string{key, companionKey(key)}
	}
	return []string{key}
}

// load reads a key and the version it is at.
func (w *watchCAS) load(ctx context.Context, key string) ([]byte, int64, bool, error) {
	return casLoad(ctx, w.base, w.rep, w.stats, key)
}

// store writes one key, moving the version on with it.
//
// An unconditional write needs no watch: MULTI holds the value and the version
// together, and INCR inside it is the server's own arithmetic, so nobody can
// interleave. A conditional one does, because the condition is read before the
// write and the key can change in between, which is the window WATCH closes.
func (w *watchCAS) store(ctx context.Context, req casWrite) (casWritten, error) {
	if w.rep == repPlain {
		return plainStore(ctx, w.base, w.stats, req)
	}
	for attempt := range casAttempts {
		if attempt > 0 {
			w.stats.retries.Add(1)
		}
		written, again, err := w.attemptStore(ctx, req)
		if err != nil || !again {
			return written, err
		}
	}
	return casWritten{}, w.exhausted(req.op)
}

// attemptStore is one pass at a write, reporting whether it was discarded and
// should be attempted again.
func (w *watchCAS) attemptStore(ctx context.Context, req casWrite) (casWritten, bool, error) {
	var (
		written casWritten
		again   bool
		failure error
	)
	err := w.base.client.Dedicated(func(d rueidis.DedicatedClient) error {
		keys := w.keysFor(req.key)
		watched := req.cond != casAny || req.wantPrevious
		if watched {
			// The condition and the previous value are both read before the
			// write, so the key is watched across the pair: EXEC then does
			// nothing at all if anybody changed it, which is the difference
			// between a conditional write and a read followed by a write.
			w.stats.trip()
			replies := d.DoMulti(ctx,
				d.B().Watch().Key(keys...).Build(),
				d.B().Get().Key(req.key).Build())
			if len(replies) != 2 {
				failure = w.base.misaligned(req.op)
				return nil
			}
			if err := replies[0].Error(); err != nil {
				failure = w.base.wrap(req.op, err, false, true)
				return nil
			}
			previous, err := replies[1].ToString()
			switch {
			case isMiss(err):
				if req.cond == casPresent {
					failure = w.unwatch(ctx, d, req.op)
					return nil
				}
			case err != nil:
				failure = w.base.wrap(req.op, err, false, true)
				return nil
			default:
				if req.cond == casAbsent {
					failure = w.unwatch(ctx, d, req.op)
					return nil
				}
				if req.wantPrevious {
					written.previous, written.hadPrevious = []byte(previous), true
				}
			}
		}

		w.stats.trip()
		queued := w.writeCommands(d, req)
		commands := make([]rueidis.Completed, 0, len(queued)+2)
		commands = append(commands, d.B().Multi().Build().SetSlot(req.key))
		commands = append(commands, queued...)
		commands = append(commands, d.B().Exec().Build().SetSlot(req.key))
		replies := d.DoMulti(ctx, commands...)
		if len(replies) != len(commands) {
			failure = w.base.misaligned(req.op)
			return nil
		}
		version, discarded, err := w.executed(req.op, replies)
		switch {
		case err != nil:
			failure = err
		case discarded:
			// Somebody changed a watched key between the read and EXEC, so
			// nothing was applied and the whole attempt is made again.
			again = true
			written = casWritten{}
		default:
			written.applied = true
			written.version = version
			w.stats.stored(len(req.value), w.overheadFor(req.key, version))
		}
		return nil
	})
	if err != nil {
		return casWritten{}, false, w.base.wrap(req.op, err, true, true)
	}
	return written, again, failure
}

// writeCommands are the commands one write queues inside MULTI.
//
// The value and its version are written with the same expiry in the same
// transaction, which is what keeps a version key from outliving the value it
// describes or dying before it. A key with no version is given somewhere to
// count from first, because INCR would count a new life from one.
func (w *watchCAS) writeCommands(d rueidis.DedicatedClient, req casWrite) []rueidis.Completed {
	version := companionKey(req.key)
	value := rueidis.BinaryString(req.value)
	seed := d.B().Set().Key(version).Value(strconv.FormatInt(firstVersion(), 10)).Nx().Build()
	switch {
	case req.expiry > 0:
		px := strconv.FormatInt(req.expiry, 10)
		return []rueidis.Completed{
			d.B().Arbitrary("SET").Keys(req.key).Args(value, "PX", px).Build(),
			seed,
			d.B().Incr().Key(version).Build(),
			d.B().Pexpire().Key(version).Milliseconds(req.expiry).Build(),
		}
	case req.keepExpiry:
		return []rueidis.Completed{
			d.B().Arbitrary("SET").Keys(req.key).Args(value, "KEEPTTL").Build(),
			seed,
			d.B().Incr().Key(version).Build(),
		}
	default:
		return []rueidis.Completed{
			d.B().Arbitrary("SET").Keys(req.key).Args(value).Build(),
			seed,
			d.B().Incr().Key(version).Build(),
			d.B().Persist().Key(version).Build(),
		}
	}
}

// executed reads what EXEC answered.
//
// A null reply is the transaction the server discarded because a watched key
// changed, which is the ordinary outcome of losing a race rather than a
// failure. The version is the reply to the INCR inside it, which is the third
// queued command in every shape above.
func (w *watchCAS) executed(op iqkvs.Operation, replies []rueidis.RedisResult) (int64, bool, error) {
	if err := w.base.queueFailure(op, replies[:len(replies)-1]); err != nil {
		return 0, false, err
	}
	items, err := replies[len(replies)-1].ToArray()
	switch {
	case isMiss(err):
		return 0, true, nil
	case err != nil:
		return 0, false, w.base.wrap(op, err, true, true)
	case len(items) < 3:
		return 0, false, driverutil.Wrap(op, driverName, errMisalignedReply,
			driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever, Ambiguous: true})
	}
	for _, item := range items {
		if err := item.Error(); err != nil && !isMiss(err) {
			// A command that failed when it ran leaves the ones before it
			// applied, because Redis has no rollback. The batch promised the
			// value and its version together, so this is reported as a write
			// that took effect and did not keep its promise.
			class := classify(err, true, true)
			class.Ambiguous = true
			return 0, false, driverutil.Wrap(op, driverName, errTransactionPartlyApplied, class)
		}
	}
	version, err := items[2].AsInt64()
	if err != nil {
		return 0, false, w.base.wrap(op, err, true, true)
	}
	return version, false, nil
}

// storeMany writes a batch, one transaction per group of keys one node owns.
//
// This candidate cannot span hash slots, so a batch that does becomes one
// transaction per slot: several round trips where a program would be one. That
// is the cost the plan names, made visible rather than hidden behind a batch
// interface that looks the same as the others.
func (w *watchCAS) storeMany(ctx context.Context, op iqkvs.Operation, items []iqkvs.SetItem, atomic bool) error {
	if w.rep == repPlain {
		return plainStoreMany(ctx, w.base, w.stats, items, atomic)
	}
	keys := make([]string, len(items))
	for i, item := range items {
		keys[i] = item.Key
	}
	groups := w.base.groupBySlot(keys)
	if atomic {
		positions := make([]int, len(items))
		for i := range items {
			positions[i] = i
		}
		groups = [][]int{positions}
	}

	errs := make([]error, len(items))
	for _, group := range groups {
		if err := w.storeGroup(ctx, op, items, group); err != nil {
			for _, at := range group {
				errs[at] = err
			}
		}
	}
	return driverutil.CollectBatchErrors(errs)
}

// storeGroup writes one group of items in one transaction.
func (w *watchCAS) storeGroup(ctx context.Context, op iqkvs.Operation, items []iqkvs.SetItem, group []int) error {
	var failure error
	err := w.base.client.Dedicated(func(d rueidis.DedicatedClient) error {
		slotKey := items[group[0]].Key
		commands := make([]rueidis.Completed, 0, len(group)*4+2)
		commands = append(commands, d.B().Multi().Build().SetSlot(slotKey))
		for _, at := range group {
			millis, _ := expiryFor(op, items[at].TTL, false)
			commands = append(commands, w.writeCommands(d, casWrite{
				op:     op,
				key:    items[at].Key,
				value:  items[at].Value,
				expiry: millis,
			})...)
		}
		commands = append(commands, d.B().Exec().Build().SetSlot(slotKey))

		w.stats.trip()
		replies := d.DoMulti(ctx, commands...)
		if len(replies) != len(commands) {
			failure = w.base.misaligned(op)
			return nil
		}
		switch _, discarded, execErr := w.executed(op, replies); {
		case execErr != nil:
			failure = execErr
		default:
			switch {
			case discarded:
				// Nothing here watches, so a discarded transaction is the server
				// doing something this driver did not ask for.
				failure = driverutil.Wrap(op, driverName, errTransactionDiscarded,
					driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryImmediate})
			default:
				for _, at := range group {
					w.stats.stored(len(items[at].Value), w.overheadFor(items[at].Key, firstVersionBound))
				}
			}
		}
		return nil
	})
	if err != nil {
		return w.base.wrap(op, err, true, true)
	}
	return failure
}

// swap replaces a value when the condition on its current state holds.
func (w *watchCAS) swap(ctx context.Context, r casSwap) (bool, int64, error) {
	for attempt := range casAttempts {
		if attempt > 0 {
			w.stats.retries.Add(1)
		}
		applied, version, again, err := w.attemptSwap(ctx, r)
		if err != nil || !again {
			return applied, version, err
		}
	}
	return false, 0, w.exhausted(r.op)
}

// attemptSwap is one pass at a compare-and-swap.
func (w *watchCAS) attemptSwap(ctx context.Context, r casSwap) (bool, int64, bool, error) {
	var (
		applied bool
		version int64
		again   bool
		failure error
	)
	err := w.base.client.Dedicated(func(d rueidis.DedicatedClient) error {
		keys := w.keysFor(r.key)
		w.stats.trip()
		reads := []rueidis.Completed{
			d.B().Watch().Key(keys...).Build(),
			d.B().Get().Key(r.key).Build(),
		}
		if w.rep == repSidecar {
			reads = append(reads, d.B().Get().Key(companionKey(r.key)).Build())
		}
		replies := d.DoMulti(ctx, reads...)
		if len(replies) != len(reads) {
			failure = w.base.misaligned(r.op)
			return nil
		}
		if err := replies[0].Error(); err != nil {
			failure = w.base.wrap(r.op, err, false, true)
			return nil
		}

		current, err := replies[1].ToString()
		present := true
		switch {
		case isMiss(err):
			present = false
		case err != nil:
			failure = w.base.wrap(r.op, err, false, true)
			return nil
		}
		held := int64(0)
		if present && w.rep == repSidecar {
			held = versionForeign
			switch raw, err := replies[2].ToString(); {
			case err != nil:
				if !isMiss(err) {
					failure = w.base.wrap(r.op, err, false, true)
					return nil
				}
			default:
				if parsed, parseErr := strconv.ParseInt(raw, 10, 64); parseErr == nil && parsed > 0 {
					held = parsed
				}
			}
		}
		if !w.matches(r, present, current, held) {
			failure = w.unwatch(ctx, d, r.op)
			return nil
		}
		next := held + 1
		if held < 1 {
			next = firstVersion()
		}

		w.stats.trip()
		queued := w.swapCommands(d, r, next)
		commands := make([]rueidis.Completed, 0, len(queued)+2)
		commands = append(commands, d.B().Multi().Build().SetSlot(r.key))
		commands = append(commands, queued...)
		commands = append(commands, d.B().Exec().Build().SetSlot(r.key))
		replies = d.DoMulti(ctx, commands...)
		if len(replies) != len(commands) {
			failure = w.base.misaligned(r.op)
			return nil
		}
		if err := w.executedSwap(r.op, replies); err != nil {
			failure = err
			return nil
		}
		if w.discarded(replies[len(replies)-1]) {
			again = true
			return nil
		}
		applied, version = true, next
		w.stats.stored(len(r.value), w.overheadFor(r.key, next))
		return nil
	})
	if err != nil {
		return false, 0, false, w.base.wrap(r.op, err, true, true)
	}
	return applied, version, again, failure
}

// matches reports whether the key is in the state the caller expects.
//
// A foreign version, which is a value with no version key beside it, matches
// nothing: this driver did not write it and cannot say what state it is in.
func (w *watchCAS) matches(r casSwap, present bool, current string, held int64) bool {
	if r.byValue {
		return present && current == string(r.expectedValue)
	}
	if !present {
		return r.expectedVersion == 0
	}
	return held > 0 && held == r.expectedVersion
}

// swapCommands are the commands one swap queues inside MULTI.
func (w *watchCAS) swapCommands(d rueidis.DedicatedClient, r casSwap, next int64) []rueidis.Completed {
	value := rueidis.BinaryString(r.value)
	var commands []rueidis.Completed
	switch {
	case r.expiry > 0:
		px := strconv.FormatInt(r.expiry, 10)
		commands = append(commands, d.B().Arbitrary("SET").Keys(r.key).Args(value, "PX", px).Build())
	case r.keepExpiry:
		commands = append(commands, d.B().Arbitrary("SET").Keys(r.key).Args(value, "KEEPTTL").Build())
	default:
		commands = append(commands, d.B().Arbitrary("SET").Keys(r.key).Args(value).Build())
	}
	if w.rep != repSidecar {
		return commands
	}
	version := companionKey(r.key)
	commands = append(commands, d.B().Arbitrary("SET").Keys(version).Args(strconv.FormatInt(next, 10)).Build())
	switch {
	case r.expiry > 0:
		commands = append(commands, d.B().Pexpire().Key(version).Milliseconds(r.expiry).Build())
	case !r.keepExpiry:
		commands = append(commands, d.B().Persist().Key(version).Build())
	}
	return commands
}

// drop removes a key when its version is still the expected one.
func (w *watchCAS) drop(ctx context.Context, key string, expected int64) (bool, error) {
	for attempt := range casAttempts {
		if attempt > 0 {
			w.stats.retries.Add(1)
		}
		dropped, again, err := w.attemptDrop(ctx, key, expected)
		if err != nil || !again {
			return dropped, err
		}
	}
	return false, w.exhausted(iqkvs.OpCompareAndDelete)
}

// attemptDrop is one pass at a conditional delete.
func (w *watchCAS) attemptDrop(ctx context.Context, key string, expected int64) (bool, bool, error) {
	op := iqkvs.OpCompareAndDelete
	var (
		dropped bool
		again   bool
		failure error
	)
	err := w.base.client.Dedicated(func(d rueidis.DedicatedClient) error {
		keys := w.keysFor(key)
		w.stats.trip()
		replies := d.DoMulti(ctx,
			d.B().Watch().Key(keys...).Build(),
			d.B().Exists().Key(key).Build(),
			d.B().Get().Key(companionKey(key)).Build())
		if len(replies) != 3 {
			failure = w.base.misaligned(op)
			return nil
		}
		if err := replies[0].Error(); err != nil {
			failure = w.base.wrap(op, err, false, true)
			return nil
		}
		present, err := replies[1].AsInt64()
		if err != nil {
			failure = w.base.wrap(op, err, false, true)
			return nil
		}
		held := int64(versionForeign)
		if raw, err := replies[2].ToString(); err == nil {
			if parsed, parseErr := strconv.ParseInt(raw, 10, 64); parseErr == nil && parsed > 0 {
				held = parsed
			}
		}
		if present == 0 || held != expected || expected < 1 {
			failure = w.unwatch(ctx, d, op)
			return nil
		}

		w.stats.trip()
		commands := []rueidis.Completed{
			d.B().Multi().Build().SetSlot(key),
			d.B().Unlink().Key(keys...).Build(),
			d.B().Exec().Build().SetSlot(key),
		}
		replies = d.DoMulti(ctx, commands...)
		if len(replies) != len(commands) {
			failure = w.base.misaligned(op)
			return nil
		}
		if err := w.executedSwap(op, replies); err != nil {
			failure = err
			return nil
		}
		if w.discarded(replies[len(replies)-1]) {
			again = true
			return nil
		}
		dropped = true
		return nil
	})
	if err != nil {
		return false, false, w.base.wrap(op, err, true, true)
	}
	return dropped, again, failure
}

// executedSwap reports a transaction that failed rather than one that was
// discarded, which the caller tells apart with [watchCAS.discarded].
func (w *watchCAS) executedSwap(op iqkvs.Operation, replies []rueidis.RedisResult) error {
	if err := w.base.queueFailure(op, replies[:len(replies)-1]); err != nil {
		return err
	}
	items, err := replies[len(replies)-1].ToArray()
	switch {
	case isMiss(err):
		return nil
	case err != nil:
		return w.base.wrap(op, err, true, true)
	}
	for _, item := range items {
		if err := item.Error(); err != nil && !isMiss(err) {
			class := classify(err, true, true)
			class.Ambiguous = true
			return driverutil.Wrap(op, driverName, errTransactionPartlyApplied, class)
		}
	}
	return nil
}

// discarded reports the null EXEC that says a watched key changed.
func (w *watchCAS) discarded(exec rueidis.RedisResult) bool {
	_, err := exec.ToArray()
	return isMiss(err)
}

// unwatch releases the watch on a connection this attempt is not going to write
// on.
//
// Leaving it would hold the watch until the connection is given back, and the
// library gives it back to a pool where the next borrower would inherit it.
func (w *watchCAS) unwatch(ctx context.Context, d rueidis.DedicatedClient, op iqkvs.Operation) error {
	w.stats.trip()
	if err := d.Do(ctx, d.B().Unwatch().Build()).Error(); err != nil {
		return w.base.wrap(op, err, false, true)
	}
	return nil
}

// exhausted is the refusal when every attempt was discarded.
func (w *watchCAS) exhausted(op iqkvs.Operation) error {
	return driverutil.Wrap(op, driverName, errAttemptsExhausted,
		driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryImmediate})
}

// overheadFor is what one write costs beyond the caller's bytes, which here is
// the version key and its contents.
func (w *watchCAS) overheadFor(key string, version int64) int {
	if w.rep != repSidecar {
		return 0
	}
	return len(companionKey(key)) + len(strconv.FormatInt(version, 10))
}
