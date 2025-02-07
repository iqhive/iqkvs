package sqlkv

// TTLSpec is the expiry group's strategies.
type TTLSpec struct {
	// Sweep is how lapsed rows are removed.
	Sweep SweepStrategy
	// Touch is how a deadline on an existing row is rewritten.
	Touch TouchStrategy
}

// SweepStrategy is how Sweep removes lapsed rows.
type SweepStrategy uint8

// The sweep strategies. The zero value withdraws Sweep.
const (
	// SweepLimitSubquery deletes the rows a LIMIT subquery on the expiry
	// index names, inside the write transaction (SQLite).
	SweepLimitSubquery SweepStrategy = iota + 1
	// SweepSkipLocked deletes rows a FOR UPDATE SKIP LOCKED subquery names
	// and re-checks the deadline on the locked row (PostgreSQL).
	SweepSkipLocked
	// SweepOrderLimit is DELETE ... ORDER BY exp LIMIT n inside a READ
	// COMMITTED transaction, which takes no gap locks whatever the session's
	// own isolation (MySQL and MariaDB over a borrowed pool).
	SweepOrderLimit
	// SweepOrderLimitSession is DELETE ... ORDER BY exp LIMIT n as one
	// autocommit statement, on a session the driver itself set to READ
	// COMMITTED (MySQL and MariaDB through Open).
	SweepOrderLimitSession
)

// TouchStrategy is how Touch, Persist and GetAndTouch rewrite a deadline.
type TouchStrategy uint8

// The touch strategies. The zero value withdraws them.
const (
	// TouchUpdate is a plain UPDATE inside the write transaction (SQLite).
	TouchUpdate TouchStrategy = iota + 1
	// TouchLockFirst locks the row in a subquery before judging liveness
	// (PostgreSQL candidate).
	TouchLockFirst
	// TouchUpsertForm judges liveness in ON CONFLICT DO UPDATE, after the
	// row lock (PostgreSQL candidate).
	TouchUpsertForm
)
