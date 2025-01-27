package fakedb

import (
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// txnSpec returns the batches-txn group's strategies for an engine: SQLite's
// Txn and atomic batches are BEGIN IMMEDIATE on the writer; PostgreSQL's Txn
// is SERIALIZABLE with its writes locked at the flush, and its atomic delete
// locks its rows first at READ COMMITTED; MySQL's Txn and atomic batches are
// REPEATABLE READ with every read a locking one.
func txnSpec(e sqlkv.Engine) sqlkv.TxnSpec {
	switch e {
	case sqlkv.EngineSQLite:
		return sqlkv.TxnSpec{
			Begin: sqlkv.TxImmediate, Reads: sqlkv.ReadsPlain, FlushLock: sqlkv.FlushLockNone,
			Isolation: iqkvs.Serializable, Atomic: sqlkv.TxImmediate,
		}
	case sqlkv.EnginePostgres:
		return sqlkv.TxnSpec{
			Begin: sqlkv.TxSerializable, Reads: sqlkv.ReadsPlain, FlushLock: sqlkv.FlushLockSelectForUpdate,
			Isolation: iqkvs.SnapshotRead, Atomic: sqlkv.TxReadWrite, AtomicLock: true,
		}
	case sqlkv.EngineMySQL:
		return sqlkv.TxnSpec{
			Begin: sqlkv.TxRepeatableRead, Reads: sqlkv.ReadsLocking, FlushLock: sqlkv.FlushLockNone,
			Isolation: iqkvs.Serializable, Atomic: sqlkv.TxRepeatableRead,
		}
	default:
		return sqlkv.TxnSpec{}
	}
}
