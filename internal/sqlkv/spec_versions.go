package sqlkv

// VersionSpec is the versioned-write group's strategies.
type VersionSpec struct {
	// Counter is how Increment is performed.
	Counter CounterStrategy
	// Swap is how Swap is performed.
	Swap SwapStrategy
	// Update is how Replace, CompareAndSwap and CompareAndSwapValue judge a
	// live row.
	Update UpdateStrategy
}

// CounterStrategy is how Increment is performed.
type CounterStrategy uint8

// The counter strategies. The zero value withdraws Increment.
const (
	// CounterGoRMW reads, parses and adds in Go inside the write
	// transaction (SQLite).
	CounterGoRMW CounterStrategy = iota + 1
	// CounterGuarded is one guarded statement, StmtIncrementReturning or
	// StmtIncrementInsertID, whose guard accepts exactly what ParseCounter
	// accepts; a value it refuses falls back to the composed path, which
	// reports why.
	CounterGuarded
	// CounterLockingRMW is SELECT FOR UPDATE, arithmetic in Go and a write,
	// in one transaction (PostgreSQL fallback).
	CounterLockingRMW
)

// SwapStrategy is how Swap is performed.
type SwapStrategy uint8

// The swap strategies. The zero value withdraws Swap.
const (
	// SwapGoRMW reads and upserts inside the write transaction (SQLite).
	SwapGoRMW SwapStrategy = iota + 1
	// SwapLockedUpdateThenInsert is a locked UPDATE FROM a FOR UPDATE
	// subquery, then INSERT ON CONFLICT DO NOTHING, bounded by RMWAttempts
	// (PostgreSQL 15 to 17).
	SwapLockedUpdateThenInsert
	// SwapReturningOld is the upsert with RETURNING old (PostgreSQL 18).
	SwapReturningOld
	// SwapLockingRMW is SELECT FOR UPDATE and a write, in one READ
	// COMMITTED transaction, retried after a lost insert race or a deadlock
	// up to RMWAttempts (MySQL and MariaDB).
	SwapLockingRMW
)

// UpdateStrategy is how a conditional UPDATE judges a live row.
type UpdateStrategy uint8

// The update strategies. The zero value withdraws Replace and the CAS
// operations.
const (
	// UpdatePlain is a plain UPDATE inside the write transaction (SQLite).
	UpdatePlain UpdateStrategy = iota + 1
	// UpdateLockFirst locks the row in a subquery before judging liveness
	// (PostgreSQL candidate).
	UpdateLockFirst
	// UpdateUpsertForm judges liveness in ON CONFLICT DO UPDATE
	// (PostgreSQL candidate).
	UpdateUpsertForm
)
