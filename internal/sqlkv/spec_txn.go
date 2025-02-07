package sqlkv

import "github.com/iqhive/iqkvs"

// TxnSpec is the transaction group's strategies: Txn's, the atomic batches'
// and the consistent scan's.
type TxnSpec struct {
	// Begin is the transaction mode Txn begins in. The zero value withdraws
	// Txn.
	Begin TxMode
	// Reads is how a Txn reads a key it has not written.
	Reads TxnReads
	// FlushLock is how the flush locks the keys it writes and learns the
	// clock it holds the transaction's reads to.
	FlushLock FlushLockStrategy
	// Isolation is what the descriptor publishes for Txn: what the three
	// strategies above give, together, against every other operation.
	Isolation iqkvs.TxnIsolation
	// Atomic is the mode an atomic delete runs in (an atomic write is
	// SetMany's own unit; atomic.go says why). The zero value withdraws
	// AtomicSetMany and AtomicDeleteMany.
	Atomic TxMode
	// AtomicLock says an atomic delete first locks the rows it deletes with
	// StmtTxnLock (PostgreSQL, whose DELETE under READ COMMITTED would
	// otherwise skip a row inserted after its snapshot while deleting one
	// updated after it).
	AtomicLock bool
}

// TxnReads is how a Txn reads.
type TxnReads uint8

// The read strategies.
const (
	// ReadsPlain reads with StmtGetVersioned, inside the transaction's own
	// snapshot or lock (SQLite's BEGIN IMMEDIATE, PostgreSQL's
	// SERIALIZABLE).
	ReadsPlain TxnReads = iota + 1
	// ReadsLocking reads with StmtTxnGetLocking, which holds the row, or
	// the gap where it would be, until the transaction ends (MySQL).
	ReadsLocking
)

// FlushLockStrategy is how a Txn's flush locks its keys before writing.
type FlushLockStrategy uint8

// The flush lock strategies.
const (
	// FlushLockNone takes no lock beyond the transaction's own: SQLite's
	// single writer already serialises every write, and MySQL's locking
	// reads already hold every key read. The clock comes from the store's
	// own instant, or StmtClock under ClockServerOffset.
	FlushLockNone FlushLockStrategy = iota + 1
	// FlushLockSelectForUpdate begins the flush with StmtTxnLock over every
	// key written, which fails with a serialization failure on a row
	// changed since the snapshot and returns the post-lock clock
	// (PostgreSQL).
	FlushLockSelectForUpdate
)
