package sqlite

import (
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// batchStatements is the batches-txn group's text: GetMany's IN list, one
// statement per row bucket, so a batch of up to the largest bucket is one
// step through the primary key rather than a statement per key. The writes
// stay point statements in one transaction.
func batchStatements() []sqlkv.Statement {
	return []sqlkv.Statement{
		{ID: sqlkv.StmtGetManyRows, SQL: `SELECT k, v FROM {t} WHERE k IN ({rows}@k{/rows}) AND (exp IS NULL OR exp > @now)`},
	}
}

// rowBuckets are the row counts GetMany's IN list is rendered at; a list is
// padded with its last key to the next count.
func rowBuckets() []int { return []int{1, 2, 4, 8, 16, 32, 64, 128} }

// batchStrategies sets the batches-txn group's strategies on the spec. A
// Txn and an atomic batch are BEGIN IMMEDIATE on the one writer, which holds
// the database's write lock from before the first read to COMMIT: every
// transaction runs alone, so Txn is serializable, its reads need no lock of
// their own and its flush none.
func batchStrategies(sp *sqlkv.Spec) {
	sp.Txn = sqlkv.TxnSpec{
		Begin:     sqlkv.TxImmediate,
		Reads:     sqlkv.ReadsPlain,
		FlushLock: sqlkv.FlushLockNone,
		Isolation: iqkvs.Serializable,
		Atomic:    sqlkv.TxImmediate,
	}
}
