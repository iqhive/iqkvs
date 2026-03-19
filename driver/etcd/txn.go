package etcd

import (
	"bytes"
	"context"
	"math/rand/v2"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/iqhive/iqkvs"
)

// Txn runs fn within a transaction.
//
// It is the largest thing this mapping's two words hide. etcd's own transaction
// is a single request carrying comparisons and operations, decided by the
// cluster in one step, and its operations cannot read what its own operations
// wrote; the portable [iqkvs.Tx] must let fn read its own writes, so the two
// are not the same shape and one cannot be the other.
//
// What this is instead is an optimistic commit. fn runs against a handle that
// records what it read and what it means to write: a read is answered from the
// transaction's own writes when there is one and from the cluster otherwise,
// and the cluster's answer is remembered with the modification revision it came
// at. The commit is then one etcd transaction whose comparisons are exactly
// those revisions and whose operations are the writes, so it applies only if
// every key the closure read is still as the closure saw it. That is
// serialisability rather than snapshot isolation, and the descriptor declares
// it.
//
// fn may run more than once, so it must have no effect outside the handle it is
// given. A conflict is retried a bounded and jittered number of times, because
// an unbounded optimistic retry under contention is an infinite loop that looks
// like a hang; [Store.TxnWithOptions] is how a caller says how many.
//
// Cancelling ctx before the commit aborts and returns the context's error;
// after the commit it returns success, because the work is done.
func (s *Store) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error {
	return s.TxnWithOptions(ctx, iqkvs.TxnOptions{MaxAttempts: s.cfg.CASAttempts}, fn)
}

// TxnWithOptions runs a transaction with the retry bound the caller names.
//
// It exists because [iqkvs.Transactor] has no place to put [iqkvs.TxnOptions]
// and the options type exists: the portable signature takes a function and
// nothing else, so a caller who wants to say how many attempts their contention
// deserves has to say it here or in the store's configuration.
func (s *Store) TxnWithOptions(ctx context.Context, o iqkvs.TxnOptions, fn func(iqkvs.Tx) error) error {
	if err := s.guard(ctx, iqkvs.OpTxn); err != nil {
		return err
	}
	if fn == nil {
		return invalid(iqkvs.OpTxn, iqkvs.ErrInvalidArgument, "a transaction needs a function to run")
	}
	if insideTxn(ctx) {
		return invalid(iqkvs.OpTxn, iqkvs.ErrInvalidArgument,
			"a transaction cannot be started inside another; this one is an optimistic commit and a nested one would have no commit of its own")
	}

	attempts := o.MaxAttempts
	if attempts <= 0 {
		attempts = iqkvs.DefaultTxnMaxAttempts
	}
	inner := context.WithValue(ctx, txnMarker{}, true)

	for attempt := range attempts {
		tx := &transaction{store: s, ctx: inner}
		if err := fn(tx); err != nil {
			return err
		}
		if tx.err != nil {
			return tx.err
		}
		if err := ctx.Err(); err != nil {
			// Cancelled before the commit, so nothing was applied and the
			// caller's own error is the answer.
			return s.wrap(iqkvs.OpTxn, err, false, false)
		}

		committed, err := tx.commit(ctx)
		if err != nil {
			return err
		}
		if committed {
			return nil
		}
		if err := backoff(ctx, attempt); err != nil {
			return s.wrap(iqkvs.OpTxn, err, false, false)
		}
	}
	return conflict(iqkvs.OpTxn, "a key the transaction read was changed by somebody else on every attempt it was allowed")
}

// txnMarker is the context key that marks a context as belonging to a running
// transaction.
//
// It is an empty struct type of this package's own, which is the rule for a
// context key: a string or an integer could collide with another package's.
//
// It is a named exception to the house rule that a context carries only trace
// identifiers and telemetry, kept by the maintainer's decision: nothing but the
// context can tell a nested call to Txn from a concurrent one, and without the
// marker a nested transaction would no longer be refused.
type txnMarker struct{}

// insideTxn reports whether a context came from a running transaction.
//
// It is how nesting is refused, and its limit is worth stating plainly: the
// portable [iqkvs.Tx] carries no context, so a closure that calls Txn again
// with the context it captured from outside is a nested transaction this cannot
// see. What it does catch is the nesting that goes through the transaction's
// own context, which is what [transaction.Context] hands out and what a caller
// of this driver who wants the check uses.
func insideTxn(ctx context.Context) bool {
	marked, _ := ctx.Value(txnMarker{}).(bool)
	return marked
}

// backoff waits a short jittered interval between attempts.
//
// Jittered because a set of processes contending on one key would otherwise
// retry in step and contend again at the same moment, which turns a transient
// conflict into a stable one.
func backoff(ctx context.Context, attempt int) error {
	base := time.Millisecond << min(attempt, 6)
	wait := base/2 + rand.N(base/2+1)
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// transaction is the handle fn is given.
//
// It is confined to the goroutine that received it, which the portable
// interface requires and which nothing here defends against: its maps have no
// lock, so a handle shared between goroutines is a data race the race detector
// reports rather than a silently wrong commit.
type transaction struct {
	store *Store
	ctx   context.Context //nolint:containedctx // the transaction's context governs it and Tx takes none

	// reads is what the closure has read, by cluster key, with the revision it
	// was read at. It is the compare list the commit is built from.
	reads map[string]txRead
	// writes is what the closure means to write, by cluster key.
	writes map[string]txWrite
	// order is the order the writes were asked for, so that a commit applies
	// them in the order the closure wrote them rather than in a map's order.
	order []string
	// err is the first failure a handle method could not return, kept so that
	// the commit does not run after one.
	err error
}

// txRead is one key as the closure saw it.
type txRead struct {
	revision int64
	value    []byte
	found    bool
}

// txWrite is one change the closure means to make.
type txWrite struct {
	value    []byte
	ttl      time.Duration
	preserve bool
	deleted  bool
}

// Context returns the transaction's context.
//
// It is this driver's own surface rather than the portable model's. A caller
// who needs a context inside the closure, to pass to something else or to make
// a nested transaction refuse rather than deadlock, uses this one, and every
// call made under it is bounded by the transaction's own deadline.
func (t *transaction) Context() context.Context { return t.ctx }

// Get returns the value under key, including anything this transaction has
// already written to it.
func (t *transaction) Get(key string) ([]byte, bool, error) {
	if t.err != nil {
		return nil, false, t.err
	}
	native := t.store.native(key)
	if write, written := t.writes[native]; written {
		if write.deleted {
			return nil, false, nil
		}
		return bytes.Clone(write.value), true, nil
	}
	if err := t.observe(key); err != nil {
		return nil, false, err
	}
	read := t.reads[native]
	return bytes.Clone(read.value), read.found, nil
}

// observe reads a key from the cluster into the transaction's read set, without
// consulting what the closure has already written.
//
// A key that was absent is remembered as absent, and the commit then compares
// on its version being zero. Without that a transaction which acted on a key's
// absence would commit after somebody else had created it.
//
// It is separate from [transaction.Get] because a write that keeps an existing
// expiry needs the cluster's own answer rather than the transaction's: what it
// has to know is whether the key is there to have an expiry kept.
func (t *transaction) observe(key string) error {
	native := t.store.native(key)
	if _, seen := t.reads[native]; seen {
		return nil
	}
	kv, revision, err := t.store.lookup(t.ctx, iqkvs.OpTxn, key)
	if err != nil {
		t.err = err
		return err
	}
	if t.reads == nil {
		t.reads = map[string]txRead{}
	}
	if kv == nil {
		t.reads[native] = txRead{revision: revision}
		return nil
	}
	t.reads[native] = txRead{revision: kv.ModRevision, value: kv.Value, found: true}
	return nil
}

// Set stores value under key within the transaction.
func (t *transaction) Set(key string, value []byte, o iqkvs.WriteOptions) error {
	if t.err != nil {
		return t.err
	}
	if err := t.store.validate(iqkvs.OpTxn, key, value); err != nil {
		t.err = err
		return err
	}
	if o.TTL < 0 {
		err := invalid(iqkvs.OpTxn, iqkvs.ErrInvalidTTL, "a negative expiry is not a request for anything")
		t.err = err
		return err
	}
	preserve := o.PreserveTTL && o.TTL <= 0
	if preserve {
		// Keeping an existing expiry is a request the cluster refuses against a
		// key that does not exist, and one etcd transaction has no branch per
		// operation, so which of the two cases this is has to be settled before
		// the commit is built. Reading the key settles it and puts the answer
		// in the compare list, so the commit applies only while the answer
		// still holds. The non-transactional write pays for the same
		// distinction with the two branches of its own transaction; here the
		// read the optimistic commit already depends on does it.
		if err := t.observe(key); err != nil {
			return err
		}
	}
	t.record(t.store.native(key), txWrite{value: bytes.Clone(value), ttl: o.TTL, preserve: preserve})
	return nil
}

// Delete removes key within the transaction.
func (t *transaction) Delete(key string) error {
	if t.err != nil {
		return t.err
	}
	if err := t.store.validateKey(iqkvs.OpTxn, key); err != nil {
		t.err = err
		return err
	}
	t.record(t.store.native(key), txWrite{deleted: true})
	return nil
}

// record keeps one write, replacing an earlier one for the same key so that the
// commit carries each key once.
//
// etcd refuses a transaction that writes one key twice, so a closure that wrote
// the same key twice must arrive at the cluster as one operation, and the one
// that stands is the last, which is what the closure's own second write means.
func (t *transaction) record(native string, write txWrite) {
	if t.writes == nil {
		t.writes = map[string]txWrite{}
	}
	if _, seen := t.writes[native]; !seen {
		t.order = append(t.order, native)
	}
	t.writes[native] = write
}

// commit applies the transaction, and reports whether the comparisons held.
//
// A commit that did not hold is not a failure: some key the closure read has
// changed, and the answer is to run the closure again against what is there
// now.
func (t *transaction) commit(ctx context.Context) (bool, error) {
	if len(t.writes) == 0 && len(t.reads) == 0 {
		return true, nil
	}

	cmps := make([]clientv3.Cmp, 0, len(t.reads))
	for native, read := range t.reads {
		if read.found {
			cmps = append(cmps, clientv3.Compare(clientv3.ModRevision(native), "=", read.revision))
			continue
		}
		cmps = append(cmps, clientv3.Compare(clientv3.Version(native), "=", 0))
	}

	ops := make([]clientv3.Op, 0, len(t.order))
	var attached []attachment
	for _, native := range t.order {
		write := t.writes[native]
		if write.deleted {
			ops = append(ops, clientv3.OpDelete(native))
			continue
		}
		held, err := t.store.leases.attach(ctx, iqkvs.OpTxn, write.ttl)
		if err != nil {
			return false, err
		}
		if held.lease != clientv3.NoLease {
			attached = append(attached, held)
		}
		// A key the read set says was absent is written with no expiry, which
		// is what the portable contract says a preserving write against an
		// absent key is, and what the cluster would refuse if it were asked to
		// keep a lease the key has not got.
		keepExisting := write.preserve && t.reads[native].found
		ops = append(ops, clientv3.OpPut(native, string(write.value), putOptions(held.lease, keepExisting)...))
	}

	if len(cmps)+len(ops) > t.store.cfg.maxTxnOps() {
		return false, invalid(iqkvs.OpTxn, iqkvs.ErrBatchTooLarge,
			"the transaction's comparisons and operations together exceed the cluster's transaction limit, which this driver cannot read and Config.MaxTxnOps states")
	}

	resp, err := t.store.client.Txn(ctx).If(cmps...).Then(ops...).Commit()
	if err != nil {
		// The commit reached the cluster, so a failure here may have been
		// applied anyway, which the classification says through Ambiguous. The
		// context's own cancellation before anything was sent is caught by the
		// check in TxnWithOptions, where nothing is ambiguous.
		return false, t.store.wrap(iqkvs.OpTxn, err, true, true)
	}
	if !resp.Succeeded {
		return false, nil
	}
	return true, t.store.leases.settle(ctx, iqkvs.OpTxn, attached...)
}
