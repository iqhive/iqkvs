package postgres

import (
	"context"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// txnSpec is PostgreSQL's transactions.
//
// Txn begins SERIALIZABLE and reads in its snapshot. Its flush locks every
// key it writes with SELECT ... FOR UPDATE, which fails with a serialization
// failure on a row changed or deleted since the snapshot, so a transaction
// never writes over a change it did not see; a key the transaction only read
// is not locked. PostgreSQL promises serializability only among
// SERIALIZABLE transactions, and every other operation of this store is an
// autocommit statement at READ COMMITTED, so the descriptor publishes
// SnapshotRead: reads see one snapshot, and a concurrent write to a key that
// was only read is not detected.
//
// An atomic batch is one READ COMMITTED transaction; its delete locks the
// rows first (AtomicLock).
func txnSpec() sqlkv.TxnSpec {
	return sqlkv.TxnSpec{
		Begin:      sqlkv.TxSerializable,
		Reads:      sqlkv.ReadsPlain,
		FlushLock:  sqlkv.FlushLockSelectForUpdate,
		Isolation:  iqkvs.SnapshotRead,
		Atomic:     sqlkv.TxReadWrite,
		AtomicLock: true,
	}
}

// Txn runs fn in a transaction: SERIALIZABLE, fn's reads in its snapshot and
// its writes buffered, then locked, applied in key order and committed. fn
// runs again only when the attempt failed with a serialization failure
// (40001) or a deadlock (40P01), or a key it read live lapsed before the
// commit, bounded by Config.TxnAttempts with a jittered pause. The isolation
// is SnapshotRead; see the descriptor.
func (s *Store) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error { return s.core.Txn(ctx, fn) }

// TxnWithOptions runs fn in a transaction as Txn does, bounded by
// o.MaxAttempts.
func (s *Store) TxnWithOptions(ctx context.Context, o iqkvs.TxnOptions, fn func(iqkvs.Tx) error) error {
	return s.core.TxnWithOptions(ctx, o, fn)
}

// AtomicSetMany writes every item or none, in one READ COMMITTED
// transaction whose upserts hold their rows to COMMIT. An invalid item, or a
// batch beyond Config.MaxBatchOps or MaxBatchBytes, refuses the whole batch
// before anything is sent.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	return s.core.AtomicSetMany(ctx, items)
}

// AtomicDeleteMany removes every key or none: one transaction that locks
// the keys' rows in key order and then deletes them.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	return s.core.AtomicDeleteMany(ctx, keys)
}
