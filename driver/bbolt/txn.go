package bbolt

import (
	"context"
	"time"

	bolt "go.etcd.io/bbolt"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// Txn runs fn inside bbolt's read-write transaction.
//
// bbolt has one writer at a time, so the transaction is serializable by
// construction and never conflicts: fn runs once, and there is nothing to
// retry. A function that returns an error rolls everything back, and a context
// cancelled before the commit does too.
//
// fn must reach the store only through the Tx it is given. bbolt's writer lock
// is not reentrant, so a call to this store's own methods from inside fn waits
// for the transaction fn is part of, and never returns. That is bbolt's rule
// and is stated here because nothing can detect it: a goroutine has no identity
// a lock could be taken against.
func (s *Store) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error {
	if err := s.checkWrite(ctx, iqkvs.OpTxn); err != nil {
		return err
	}
	return s.update(iqkvs.OpTxn, func(b *bolt.Bucket) error {
		tx := &txn{s: s, b: b, now: s.now()}
		if err := fn(tx); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return driverutil.Wrap(iqkvs.OpTxn, driverName, err, driverutil.Classify(err, true, false))
		}
		return nil
	})
}

// txn is the handle inside a transaction. Its reads see its own writes because
// they are reads of the same bbolt transaction.
type txn struct {
	s   *Store
	b   *bolt.Bucket
	now time.Time
}

// Get reads a key inside the transaction.
func (t *txn) Get(key string) ([]byte, bool, error) {
	if err := t.s.validateKey(iqkvs.OpTxn, key); err != nil {
		return nil, false, err
	}
	rec, found, err := t.s.load(t.b, []byte(key), t.now)
	if err != nil || !found {
		return nil, false, t.s.classify(iqkvs.OpTxn, err)
	}
	return clone(rec.Value), true, nil
}

// Set writes a key inside the transaction.
func (t *txn) Set(key string, value []byte, o iqkvs.WriteOptions) error {
	if err := t.s.validateWrite(iqkvs.OpTxn, key, value, o.TTL); err != nil {
		return err
	}
	return t.s.put(t.b, key, value, o, t.now)
}

// Delete removes a key inside the transaction.
func (t *txn) Delete(key string) error {
	if err := t.s.validateKey(iqkvs.OpTxn, key); err != nil {
		return err
	}
	return t.b.Delete([]byte(key))
}
