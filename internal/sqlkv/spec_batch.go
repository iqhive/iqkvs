package sqlkv

// BatchSpec is the batch group's strategies.
type BatchSpec struct {
	// Read is how GetMany runs.
	Read BatchStrategy
	// Write is how SetMany, DeleteMany and the atomic set run.
	Write BatchStrategy
	// AtomicDelete is how AtomicDeleteMany runs.
	AtomicDelete AtomicDeleteStrategy
}

// BatchStrategy is how a batch reaches the engine.
type BatchStrategy uint8

// The batch strategies. The zero value withdraws the batch.
const (
	// BatchPointsInTxn runs point statements inside one transaction
	// (SQLite).
	BatchPointsInTxn BatchStrategy = iota + 1
	// BatchArrayStatement runs one statement over array parameters
	// (PostgreSQL).
	BatchArrayStatement
)

// AtomicDeleteStrategy is how AtomicDeleteMany runs.
type AtomicDeleteStrategy uint8

// The atomic delete strategies. The zero value withdraws AtomicDeleteMany.
const (
	// AtomicDeletePointsInTxn deletes with point statements inside one
	// write transaction (SQLite).
	AtomicDeletePointsInTxn AtomicDeleteStrategy = iota + 1
	// AtomicDeletePlaceholderLock locks every key, present or not, with a
	// placeholder upsert that writes nothing, then deletes them in the same
	// transaction (PostgreSQL).
	AtomicDeletePlaceholderLock
)
