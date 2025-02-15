package mysql

import (
	"context"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// txnSpec is MySQL's and MariaDB's transactions.
//
// Txn begins REPEATABLE READ and reads every key with SELECT ... FOR UPDATE,
// which holds the row, or the gap where an absent key would be, until the
// transaction ends; its writes are buffered and applied in key order at the
// end, once the keys it only writes are locked the same way, every write
// judged by one reading of the server's clock taken after the last lock.
// Every key it reads or writes is therefore locked from its first use to
// COMMIT, which is two-phase locking, and the descriptor publishes
// Serializable: the anomaly suite (item 6) tries to refute it on both
// servers. A lock wait that times out (1205) is not retried, and the
// transaction is rolled back whole rather than left with the statement
// undone.
//
// An atomic delete is one REPEATABLE READ transaction, so that its DELETEs
// lock the gaps of absent keys and no key of the batch is inserted between
// two of its statements.
func txnSpec() sqlkv.TxnSpec {
	return sqlkv.TxnSpec{
		Begin:     sqlkv.TxRepeatableRead,
		Reads:     sqlkv.ReadsLocking,
		FlushLock: sqlkv.FlushLockNone,
		Isolation: iqkvs.Serializable,
		Atomic:    sqlkv.TxRepeatableRead,
	}
}

// txnStatements are the transactions' statements: Txn's locking read, and
// the clock its flush holds its reads to and a consistent scan judges every
// page by.
//
// The clock reads the meta table's row, not nothing: InnoDB takes a
// REPEATABLE READ snapshot at the first consistent read of a table, not at
// START TRANSACTION, so a clock that read no table left the snapshot to the
// walk's first page, a round trip later, and a write committed in between
// was visible to a walk that judged liveness at the earlier clock. Reading
// the clock from an InnoDB table takes the snapshot in the same statement.
// The store's role already has SELECT on the meta table, and its row always
// exists.
func txnStatements(flavour) []sqlkv.Statement {
	return []sqlkv.Statement{
		{ID: sqlkv.StmtTxnGetLocking, SQL: `SELECT v, exp FROM {t} WHERE k = @k AND ` + sqlLive + ` FOR UPDATE`},
		{ID: sqlkv.StmtClock, SQL: `SELECT ` + sqlStartNow + ` FROM {meta} WHERE id = 1`},
	}
}

// Txn runs fn in a transaction: REPEATABLE READ, fn's reads locking what
// they read and its writes buffered, then applied in key order and
// committed. fn runs again only when the attempt failed with a deadlock
// (1213), MariaDB's record-changed error (1020), or a key it read live lapsed
// before the commit, bounded by Config.TxnAttempts with a jittered pause. fn
// must reach the store only through its Tx: a write through the store to a
// key the transaction has read waits for the transaction's lock.
func (s *Store) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error { return s.core.Txn(ctx, fn) }

// TxnWithOptions runs fn in a transaction as Txn does, bounded by
// o.MaxAttempts.
func (s *Store) TxnWithOptions(ctx context.Context, o iqkvs.TxnOptions, fn func(iqkvs.Tx) error) error {
	return s.core.TxnWithOptions(ctx, o, fn)
}

// AtomicSetMany writes every item or none: SetMany's statements, in one
// statement or one transaction. An invalid item, or a batch beyond
// Config.MaxBatchOps or MaxBatchBytes, refuses the whole batch before
// anything is sent.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	return s.core.AtomicSetMany(ctx, items)
}

// AtomicDeleteMany removes every key or none, in one REPEATABLE READ
// transaction.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	return s.core.AtomicDeleteMany(ctx, keys)
}
