package sqlkv

import (
	"context"
	"strconv"
)

// Role is what a connection is acquired for.
type Role uint8

// The roles.
const (
	// RoleRead is a read: it may run on any connection, and on an engine
	// with separate readers it runs on one of them.
	RoleRead Role = iota + 1
	// RoleWrite is a write or a transaction: on SQLite the one writer, and
	// on a database/sql pool that may replay a statement, a pinned
	// connection.
	RoleWrite
)

// TxMode is how a transaction begins.
type TxMode uint8

// The transaction modes.
const (
	// TxImmediate is SQLite's BEGIN IMMEDIATE, on the writer.
	TxImmediate TxMode = iota + 1
	// TxReadSnapshot is a read-only snapshot: SQLite's BEGIN on a reader,
	// a REPEATABLE READ READ ONLY transaction on PostgreSQL and on MySQL.
	TxReadSnapshot
	// TxReadWrite is READ COMMITTED, read-write, on PostgreSQL and on
	// MySQL, where the locking read-modify-write paths and the reaper run
	// in it: it takes no gap locks.
	TxReadWrite
	// TxSerializable is PostgreSQL's SERIALIZABLE.
	TxSerializable
	// TxRepeatableRead is REPEATABLE READ, read-write: MySQL's Txn, whose
	// reads lock what they read.
	TxRepeatableRead
)

// String names the mode.
func (m TxMode) String() string {
	switch m {
	case TxImmediate:
		return "immediate"
	case TxReadSnapshot:
		return "read snapshot"
	case TxReadWrite:
		return "read write"
	case TxSerializable:
		return "serializable"
	case TxRepeatableRead:
		return "repeatable read"
	default:
		return "txmode(" + strconv.Itoa(int(m)) + ")"
	}
}

// Traits are what an executor's connections do beyond what every executor
// must. The core reads them and never the executor's concrete type: a
// capability that needs a trait the executor lacks is withdrawn, and a path
// that a trait speeds up has a plain path with the same semantics.
type Traits struct {
	// LendsBuffers says ColumnRaw returns the client library's own receive
	// buffer, valid until the next Next or Close while the connection is
	// held, rather than a copy: SQLite's native API, pgx's native
	// connection, and go-sql-driver through sql.RawBytes. View is offered
	// only on an executor that lends; on one that has already copied,
	// lending the copy would save nothing and the capability is withdrawn.
	LendsBuffers bool
	// Pipelines says every Conn the executor returns implements
	// [Pipeliner].
	Pipelines bool
	// Prepares says statements are prepared, on the server or in the
	// engine, and reused rather than parsed on every run: for diagnostics
	// and for the retry audit, which counts preparations apart from
	// executions.
	Prepares bool
}

// Executor is the seam between the core and an engine: a source of
// connections. There are three: the database/sql executor of [NewSQLDB],
// which MySQL and PostgreSQL's New run on; SQLite's native executor in
// driver/sqlite; and pgx's native executor in driver/postgres, which
// PostgreSQL's Open runs on. An engine module may build its own, because the
// root module imports no client library; the core reads only Traits.
type Executor interface {
	// Traits says what the executor's connections do beyond the minimum.
	// It is fixed for the executor's life.
	Traits() Traits
	// Acquire returns a connection for the role, honouring ctx while it
	// waits. An error means nothing was sent; it is an [*ExecError] with
	// PhaseAcquire and NotSent set.
	Acquire(ctx context.Context, role Role) (Conn, error)
	// OpenConnections reports how many connections the executor holds, or
	// -1 when it cannot know.
	OpenConnections() int
	// Close closes idle connections now and busy ones as they are released.
	// It never waits for a busy connection, and later Acquires fail.
	Close() error
}

// Conn is one connection, held by one goroutine from Acquire to Release.
//
// Every method that fails returns an [*ExecError] saying in which phase it
// failed and whether anything was sent, because the core cannot tell a
// write that was refused from one that may have been applied any other way.
type Conn interface {
	// SetContext sets what interrupts the statements that follow. On the
	// native executor it allocates nothing.
	SetContext(ctx context.Context)
	// Begin opens a transaction.
	Begin(mode TxMode) error
	// Commit commits. It runs uninterruptible: the core checks the caller's
	// context first, so a cancellation before COMMIT is a definite failure
	// and one during it cannot leave the outcome unknown for that reason
	// alone.
	Commit() error
	// Rollback rolls back, uninterruptible and ignoring a closed store. The
	// core calls it only when InTxn reports an open transaction.
	Rollback() error
	// InTxn reports whether a transaction is open. On SQLite it asks the
	// engine, because a statement that fails inside a transaction may have
	// rolled it back already.
	InTxn() bool
	// Stmt returns the statement on this connection, prepared on first use
	// and cached where the executor prepares at all. A cache is keyed by
	// the rendering or its text, never by the identifier alone: the
	// renderings of a row-group statement, one per row bucket, share one.
	Stmt(r *Rendered) (Stmt, error)
	// Release returns the connection. err is the operation's outcome: a
	// connection that failed in a way that may have damaged it, or that is
	// still inside a transaction after the rollback, is discarded rather
	// than pooled, and so is every connection once the executor is closed.
	Release(err error)
}

// Stmt is a statement bound to a connection.
//
// Binding a parameter the statement does not use does nothing, so the core
// can bind the clock parameters of both strategies without asking which the
// engine's text has. A parameter a run leaves unbound is NULL, on every
// executor: a statement an executor keeps from run to run carries nothing of
// its previous run's bindings. A bind that fails is held and returned by the
// next Exec or Query.
type Stmt interface {
	// BindBlob binds bytes. nil binds an empty value, never NULL: an empty
	// value is a value, and a NULL in a NOT NULL column is an error the
	// caller did nothing to deserve.
	BindBlob(p Param, b []byte)
	// BindInt64 binds an integer.
	BindInt64(p Param, v int64)
	// BindNull binds NULL.
	BindNull(p Param)
	// BindBlobAt binds bytes to a parameter in one row of the statement's
	// row group, as BindBlob does for the whole statement: nil binds empty.
	// The Bind methods without a row bind every placeholder a parameter
	// has, outside the group and in every row; these bind one row's, which
	// is how a multi-row statement carries a value per row. For a statement
	// without a row group, row 0 is the whole statement and any other row
	// binds nothing.
	BindBlobAt(p Param, row int, b []byte)
	// BindInt64At binds an integer in one row, as BindBlobAt does bytes.
	BindInt64At(p Param, row int, v int64)
	// BindNullAt binds NULL in one row.
	BindNullAt(p Param, row int)
	// BindBlobs binds an array of byte strings, in the encoding the
	// executor's ArrayBind names; a nil element binds empty. An executor
	// with no arrays holds ErrUnsupported for the next Exec or Query.
	BindBlobs(p Param, bs [][]byte)
	// BindInt64s binds an array of integers.
	BindInt64s(p Param, vs []int64)
	// Exec runs a statement that returns no rows and reports how many rows
	// it changed.
	Exec() (affected int64, err error)
	// Query runs a statement that returns rows.
	Query() error
	// Next advances to the next row and reports whether there is one. After
	// it returns false, Err says whether the rows ended or failed.
	Next() bool
	// ColumnBlob appends a copy of a column's bytes to dst.
	ColumnBlob(i int, dst []byte) []byte
	// ColumnRaw returns a column's bytes, valid until the next Next or
	// Close: the client's own buffer on an executor that lends, and a copy
	// otherwise. View lends them to its callback; the scans and batch reads
	// copy them once, into the page's arena.
	ColumnRaw(i int) []byte
	// ColumnInt64 returns a column as an integer.
	ColumnInt64(i int) int64
	// ColumnNull reports whether a column is NULL.
	ColumnNull(i int) bool
	// Err reports why Next returned false, nil when the rows simply ended.
	Err() error
	// Close resets the statement now: its rows are released, its locks and
	// its snapshot with them. Callers defer it immediately after Query or
	// Exec, because a statement left open holds a snapshot that makes reads
	// stale and stops the WAL from being reset.
	Close() error
}

// InsertIDer is an optional capability of a [Stmt]: the LAST_INSERT_ID the
// server reported for the statement's last Exec, which is how MySQL returns
// a value from an INSERT ... ON DUPLICATE KEY UPDATE that calls
// LAST_INSERT_ID(expr). A Stmt that lacks it, or a statement that set none,
// withdraws StmtIncrementInsertID.
type InsertIDer interface {
	// LastInsertID returns the value, or ok false when the run reported
	// none.
	LastInsertID() (id int64, ok bool)
}

// Pipeliner is an optional capability of a [Conn], present on every Conn of
// an executor whose Traits say Pipelines. It sends several statements in one
// round trip, for statements that do not depend on each other's results.
//
// Statements queued on it are sent together at Flush and run in order on
// this connection. Inside an open transaction they run in it; outside one
// they run in one implicit transaction, so either all of them are applied or
// none is. A queued statement is bound as any other; Exec and Query on it
// send nothing, and after Flush they report what the statement returned, its
// rows read through Next and the Column methods and released by Close. A
// failure, whether Flush or a statement reports it, classifies by the same
// rules as if the statements had been sent one by one inside a transaction:
// a statement's failure leaves nothing applied unless a COMMIT follows, and
// only a COMMIT, or the implicit transaction's end, can be ambiguous.
//
// Nothing in the core needs a pipeline: every path that uses one has a plain
// path, a loop inside an explicit transaction, whose semantics are the same,
// and the fake driver tests the plain path.
type Pipeliner interface {
	// Queue adds a statement to the pipeline and returns it for binding.
	Queue(r *Rendered) (Stmt, error)
	// Flush sends every queued statement and reads every result. It
	// returns the first failure, an [*ExecError]; the statements after a
	// failed one are not run.
	Flush() error
}

// Phase is where in an operation an error arose.
type Phase uint8

// The phases.
const (
	// PhaseAcquire is getting a connection. Nothing was sent.
	PhaseAcquire Phase = iota + 1
	// PhaseBegin is opening a transaction. No data was written.
	PhaseBegin
	// PhaseStatement is preparing, binding, running or reading a
	// statement.
	PhaseStatement
	// PhaseCommit is the commit, including the core's own check of the
	// caller's context just before it.
	PhaseCommit
	// PhaseRollback is a rollback.
	PhaseRollback
)

// String names the phase.
func (p Phase) String() string {
	switch p {
	case PhaseAcquire:
		return "acquire"
	case PhaseBegin:
		return "begin"
	case PhaseStatement:
		return "statement"
	case PhaseCommit:
		return "commit"
	case PhaseRollback:
		return "rollback"
	default:
		return "phase(" + strconv.Itoa(int(p)) + ")"
	}
}

// ExecError is an executor's error, saying where it arose and what is known
// about whether anything reached the engine.
type ExecError struct {
	// Phase is where the error arose.
	Phase Phase
	// NotSent says the engine certainly received nothing: an Acquire
	// error, a bind error, a statement the engine could not prepare, or a
	// driver error that says it is safe to retry.
	NotSent bool
	// InTxn says the statement ran inside an open transaction, so its
	// failure leaves nothing applied unless a COMMIT follows.
	InTxn bool
	// Panic says the engine panicked and the executor recovered: ncruces'
	// out-of-memory panic, classed as capacity. The connection is
	// discarded.
	Panic bool
	// Err is the engine's error.
	Err error
}

// Error describes the phase and the engine's error.
func (e *ExecError) Error() string {
	if e.Err == nil {
		return "sqlkv: " + e.Phase.String() + " failed"
	}
	return "sqlkv: " + e.Phase.String() + ": " + e.Err.Error()
}

// Unwrap returns the engine's error.
func (e *ExecError) Unwrap() error { return e.Err }
