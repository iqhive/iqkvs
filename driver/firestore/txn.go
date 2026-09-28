package firestore

import (
	"bytes"
	"context"
	"errors"
	"time"

	pb "cloud.google.com/go/firestore/apiv1/firestorepb"
	"google.golang.org/grpc/codes"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// rollbackBound bounds the best-effort rollback of a transaction whose
// function failed, which runs whatever the caller's context says.
const rollbackBound = 5 * time.Second

// Txn runs fn within a Firestore read-write transaction, which is
// serializable.
//
// fn's reads are transactional reads, which Firestore locks; its writes are
// buffered here, which is how fn reads what it wrote, and sent as one commit
// with the transaction when fn returns. Firestore aborts a transaction that
// conflicts with another, and fn is then run again, up to TxnAttempts times
// with a jittered pause, as a fresh transaction that keeps the first one's
// place in Firestore's lock queue. fn may therefore run more than once and must
// have no effect outside the handle it is given.
//
// A commit that fails with Unavailable, a deadline, Internal, Unknown or
// Canceled may have been applied, so it is reported as ambiguous and fn is not
// run again. Every request carries no retry and every connection this driver
// dials has gRPC's own retries off, so an Aborted commit was not applied; a
// lent client whose connection re-sends requests is the lender's to configure,
// and with one a committed transaction can be answered Aborted and run again.
//
// Keep fn short: a server can expire an idle or long-lived transaction.
// Aborted commits may retry within TxnAttempts; ambiguous outcomes must
// not replay fn. Write count and serialized request size are bounded
// before a commit is sent.
func (s *Store) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error {
	if err := s.check(ctx, iqkvs.OpTxn); err != nil {
		return err
	}
	if fn == nil {
		return driverutil.Invalid(iqkvs.OpTxn, driverName, invalid("a transaction needs a function to run"))
	}
	if insideTxn(ctx) {
		return driverutil.Invalid(iqkvs.OpTxn, driverName,
			invalid("a transaction cannot be started inside another"))
	}
	inner := context.WithValue(ctx, txnMarker{}, true)
	var previous []byte
	for attempt := range s.cfg.TxnAttempts {
		if attempt > 0 {
			if err := backoff(ctx, attempt-1, txnBackoff); err != nil {
				return driverutil.Wrap(iqkvs.OpTxn, driverName, err, driverutil.Classify(err, false, false))
			}
		}
		id, err := s.begin(inner, previous)
		if err != nil {
			if aborted(err) {
				continue
			}
			return s.wrap(iqkvs.OpTxn, err, false)
		}
		previous = id
		tx := &transaction{store: s, ctx: inner, id: id}
		ferr := fn(tx)
		switch {
		case tx.err != nil && ctx.Err() != nil:
			// A read failed because the caller's context ended while it was
			// in flight: nothing was committed, and the context's error is
			// the answer, whatever fn made of the read's.
			s.rollback(ctx, id)
			return driverutil.Wrap(iqkvs.OpTxn, driverName, ctx.Err(), driverutil.Classify(ctx.Err(), false, false))
		case tx.err != nil && aborted(tx.err):
			s.rollback(ctx, id)
			continue
		case ferr != nil:
			s.rollback(ctx, id)
			return ferr
		case tx.err != nil:
			s.rollback(ctx, id)
			return tx.err
		}
		if err := ctx.Err(); err != nil {
			// Cancelled before the commit, so nothing was applied.
			s.rollback(ctx, id)
			return driverutil.Wrap(iqkvs.OpTxn, driverName, err, driverutil.Classify(err, false, false))
		}
		writes, payload := tx.writes()
		if err := s.fits(iqkvs.OpTxn, writes, payload, id); err != nil {
			s.rollback(ctx, id)
			return err
		}
		if _, err := s.commit(inner, writes, id); err != nil {
			if code, _ := grpcCode(err); code == codes.Aborted {
				continue
			}
			return s.wrap(iqkvs.OpTxn, err, true)
		}
		return nil
	}
	return driverutil.Wrap(iqkvs.OpTxn, driverName,
		wrapSentinel(iqkvs.ErrConflict, "Firestore aborted the transaction on every attempt it was allowed"),
		driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryBackoff})
}

// begin starts a read-write transaction, retrying previous's place in the lock
// queue when there is one.
func (s *Store) begin(ctx context.Context, previous []byte) ([]byte, error) {
	resp, err := s.client.BeginTransaction(s.outgoing(ctx), &pb.BeginTransactionRequest{
		Database: s.database,
		Options: &pb.TransactionOptions{Mode: &pb.TransactionOptions_ReadWrite_{
			ReadWrite: &pb.TransactionOptions_ReadWrite{RetryTransaction: previous},
		}},
	}, noRetry)
	if err != nil {
		return nil, err
	}
	return resp.GetTransaction(), nil
}

// rollback abandons a transaction, best effort, so that its locks are
// released now rather than when Firestore expires it.
func (s *Store) rollback(ctx context.Context, id []byte) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackBound)
	defer cancel()
	_ = s.client.Rollback(s.outgoing(ctx), &pb.RollbackRequest{Database: s.database, Transaction: id}, noRetry)
}

// aborted reports an error Firestore's abort of the transaction caused.
func aborted(err error) bool {
	var op *iqkvs.OpError
	if errors.As(err, &op) {
		err = op.Err
	}
	code, ok := grpcCode(err)
	return ok && code == codes.Aborted
}

// txnMarker is the context key that marks a context as belonging to a running
// transaction.
//
// It is a named exception to the house rule that a context carries only trace
// identifiers and telemetry, kept by the maintainer's decision: nothing but the
// context can tell a nested call to Txn from a concurrent one, and without the
// marker a nested transaction would no longer be refused.
type txnMarker struct{}

// insideTxn reports whether a context came from a running transaction. The
// portable Tx carries no context, so this catches the nesting that goes through
// the transaction's own context, which [transaction.Context] hands out.
func insideTxn(ctx context.Context) bool {
	marked, _ := ctx.Value(txnMarker{}).(bool)
	return marked
}

// transaction is the handle fn is given. It is confined to the goroutine that
// received it: its maps have no lock, so a handle shared between goroutines is
// a data race the race detector reports.
type transaction struct {
	store *Store
	ctx   context.Context //nolint:containedctx // the transaction's context governs it and Tx takes none
	id    []byte
	// read holds what the transaction has read, by key.
	read map[string]stored
	// buffered holds what fn means to write, by key, and order the order the
	// keys were first written in.
	buffered map[string]txWrite
	order    []string
	// err is the first failure a handle method returned, kept so that the
	// commit does not run after one.
	err error
}

// txWrite is one change fn means to make.
type txWrite struct {
	deleted bool
	value   []byte
	// expiry is the expiry the write leaves, zero for persistent.
	expiry time.Time
	// keep says the write changes only the value and keeps the live
	// expiry the document has.
	keep bool
}

// Context returns the transaction's context. A caller who needs one inside fn
// uses this, and a transaction started under it is refused as nested.
func (t *transaction) Context() context.Context { return t.ctx }

// Get returns the value under key, including anything this transaction has
// already written to it.
func (t *transaction) Get(key string) ([]byte, bool, error) {
	if t.err != nil {
		return nil, false, t.err
	}
	if err := t.store.validateKey(iqkvs.OpTxn, key); err != nil {
		return nil, false, err
	}
	if w, ok := t.buffered[key]; ok {
		if w.deleted {
			return nil, false, nil
		}
		return bytes.Clone(w.value), true, nil
	}
	d, err := t.observe(key)
	if err != nil {
		return nil, false, err
	}
	if !d.live(t.store.now()) {
		return nil, false, nil
	}
	return bytes.Clone(d.value), true, nil
}

// observe reads a key transactionally, once, which puts it in the
// transaction's read set.
func (t *transaction) observe(key string) (stored, error) {
	if d, ok := t.read[key]; ok {
		return d, nil
	}
	d, err := t.store.readAt(t.ctx, iqkvs.OpTxn, key, maskAll, readAt{txn: t.id})
	if err != nil {
		t.err = err
		return stored{}, err
	}
	if t.read == nil {
		t.read = map[string]stored{}
	}
	t.read[key] = d
	return d, nil
}

// Set stores value under key within the transaction.
func (t *transaction) Set(key string, value []byte, o iqkvs.WriteOptions) error {
	if t.err != nil {
		return t.err
	}
	if err := t.store.validateWrite(iqkvs.OpTxn, key, value, o.TTL); err != nil {
		return err
	}
	w := txWrite{value: bytes.Clone(value)}
	switch {
	case o.TTL > 0:
		w.expiry = expiryAfter(t.store.now(), o.TTL)
	case o.PreserveTTL:
		// Keeping an expiry needs to know whether there is a live one to
		// keep, from this transaction's own writes or from a transactional
		// read, which puts the key in the read set.
		switch prev, ok := t.buffered[key]; {
		case ok:
			if !prev.deleted {
				w.expiry, w.keep = prev.expiry, prev.keep
			}
		default:
			d, err := t.observe(key)
			if err != nil {
				return err
			}
			if d.live(t.store.now()) && !d.expiry.IsZero() {
				w.expiry, w.keep = d.expiry, true
			}
		}
	}
	return t.buffer(key, w)
}

// Delete removes key within the transaction.
func (t *transaction) Delete(key string) error {
	if t.err != nil {
		return t.err
	}
	if err := t.store.validateKey(iqkvs.OpTxn, key); err != nil {
		return err
	}
	return t.buffer(key, txWrite{deleted: true})
}

// buffer records a write, refusing one that would take the transaction past
// the number of writes a commit holds.
func (t *transaction) buffer(key string, w txWrite) error {
	if _, ok := t.buffered[key]; !ok {
		if len(t.order) >= maxBatchOps {
			return tooLarge(iqkvs.OpTxn, "a transaction commits at most 500 writes")
		}
		t.order = append(t.order, key)
	}
	if t.buffered == nil {
		t.buffered = map[string]txWrite{}
	}
	t.buffered[key] = w
	return nil
}

// writes is the commit's writes, in the order fn first wrote each key, and
// their key and value bytes.
func (t *transaction) writes() ([]*pb.Write, int) {
	out := make([]*pb.Write, 0, len(t.order))
	payload := 0
	for _, key := range t.order {
		w := t.buffered[key]
		payload += len(key) + len(w.value)
		switch {
		case w.deleted:
			out = append(out, t.store.deleteWrite(key, preNone, nil))
		case w.keep:
			out = append(out, t.store.maskedWrite(key, map[string]*pb.Value{fieldValue: bytesValue(w.value)},
				[]string{fieldValue}, preNone, nil))
		default:
			out = append(out, t.store.replaceWrite(key, w.value, w.expiry, preNone, nil))
		}
	}
	return out, payload
}
