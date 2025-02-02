package sqlkv

import (
	"fmt"
	"github.com/iqhive/iqkvs"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Engine names the SQL engine family a [Spec] describes.
type Engine uint8

// The engines.
const (
	// EngineSQLite is SQLite, run in process.
	EngineSQLite Engine = iota + 1
	// EnginePostgres is PostgreSQL 15 and later, over its wire protocol.
	EnginePostgres
	// EngineMySQL is MySQL 8.4 and 9 and MariaDB 11.4 and 11.6, over
	// go-sql-driver/mysql. The flavour is the engine module's concern.
	EngineMySQL
)

// String returns the engine's name as a driver reports it.
func (e Engine) String() string {
	switch e {
	case EngineSQLite:
		return "sqlite"
	case EnginePostgres:
		return "postgres"
	case EngineMySQL:
		return "mysql"
	default:
		return "engine(" + strconv.Itoa(int(e)) + ")"
	}
}

// BindStyle is how an engine writes a placeholder.
type BindStyle uint8

// The bind styles.
const (
	// BindDollar writes $1, $2, as PostgreSQL does.
	BindDollar BindStyle = iota + 1
	// BindQuestion writes ?1, ?2, SQLite's numbered form, so a parameter
	// that appears twice binds once.
	BindQuestion
	// BindQuestionPositional writes a bare ? for every appearance of a
	// parameter, as MySQL's protocol requires: a parameter written three
	// times is three placeholders, and an executor fills each from
	// [Rendered.Occurrences].
	BindQuestionPositional
)

// WriteStrategy is how a single-statement write is wrapped.
type WriteStrategy uint8

// The write strategies.
const (
	// WriteImmediate runs BEGIN IMMEDIATE, reads the clock, runs the
	// statement or statements and commits. SQLite uses it: the clock read
	// after the write lock is taken is the one every judgement of time
	// uses, so a lock wait never makes a deadline early.
	WriteImmediate WriteStrategy = iota + 1
	// WriteAutocommit runs the statement alone and lets the server's clock
	// judge time. PostgreSQL and MySQL use it.
	WriteAutocommit
)

// ClockStrategy is where a statement's notion of now comes from.
type ClockStrategy uint8

// The clock strategies.
const (
	// ClockBoundNow binds @now, the store's clock in Unix milliseconds,
	// read after the write lock. SQLite uses it.
	ClockBoundNow ClockStrategy = iota + 1
	// ClockServerOffset judges time with the server's clock, written
	// COALESCE(@now, the server's clock): @now is NULL under the system
	// clock and the injected clock's time under any other, as in a test.
	// PostgreSQL and MySQL use it.
	ClockServerOffset
)

// ArrayBind is how an executor binds an array parameter.
type ArrayBind uint8

// The array bindings.
const (
	// ArrayNone means the executor binds no arrays, and an operation that
	// needs one is withdrawn or written as a row group (MySQL).
	ArrayNone ArrayBind = iota
	// ArrayNative passes [][]byte and []int64 to the driver, which encodes
	// them itself. pgx's database/sql driver does.
	ArrayNative
	// ArrayTextLiteral renders the array as PostgreSQL's text form through a
	// standard-library driver.Valuer, for every other database/sql driver.
	ArrayTextLiteral
)

// Names are the identifiers a store's statements are rendered with.
//
// Each must match ^[A-Za-z_][A-Za-z0-9_]{0,46}$: an ASCII identifier short
// enough that the suffixes the core derives from the table name (_meta, _exp)
// still fit PostgreSQL's 63-byte NAMEDATALEN. Schema is empty on SQLite. On
// MySQL, under backtick quoting, Schema is the database, which no suffix is
// derived from and which a hosted server may have named for the caller, so
// it follows MySQL's own rule instead (Names.ValidateFor).
type Names struct {
	// Schema qualifies every identifier on PostgreSQL and MySQL; empty on
	// SQLite.
	Schema string
	// Table is the data table. The meta table is Table + "_meta" and the
	// expiry index is Table + "_exp".
	Table string
}

// maxIdentifier is the longest identifier Names accepts, so that the longest
// derived name, Table + "_meta", is 52 bytes and fits NAMEDATALEN with room.
const maxIdentifier = 47

// Validate reports an identifier the renderer would refuse under double
// quotes, SQLite's and PostgreSQL's quoting.
func (n Names) Validate() error { return n.ValidateFor(QuoteDouble) }

// ValidateFor reports an identifier the renderer would refuse under a quote
// style. The table always follows the pattern Names documents. Under
// backticks the schema is MySQL's database and follows MySQL's rule for one
// (1 to 64 characters of Unicode's Basic Multilingual Plane, no NUL, not
// ending in a space), less a backtick, which would end the quoting, and the
// control characters, which no database is named with and which would
// travel into a descriptor and a log line. A hyphen, a leading digit, a dot
// or a non-ASCII letter is a database name MySQL allows and so does this.
func (n Names) ValidateFor(q QuoteStyle) error {
	if err := validIdentifier("Table", n.Table, false); err != nil {
		return err
	}
	if q == QuoteBacktick {
		return validDatabase("Schema", n.Schema)
	}
	return validIdentifier("Schema", n.Schema, true)
}

// maxDatabase is the longest database name MySQL and MariaDB accept, in
// characters.
const maxDatabase = 64

// validDatabase checks a MySQL database name, which may be empty only where
// the store is rendered unqualified.
func validDatabase(field, s string) error {
	if s == "" {
		return nil
	}
	if !utf8.ValidString(s) {
		return fmt.Errorf("%w: sqlkv: %s is not valid UTF-8", iqkvs.ErrInvalidArgument, field)
	}
	if n := utf8.RuneCountInString(s); n > maxDatabase {
		return fmt.Errorf("%w: sqlkv: %s is %d characters; a MySQL database name is at most %d",
			iqkvs.ErrInvalidArgument, field, n, maxDatabase)
	}
	for _, r := range s {
		switch {
		case r == '`':
			return fmt.Errorf("%w: sqlkv: %s may not hold a backtick", iqkvs.ErrInvalidArgument, field)
		case r < 0x20 || r == 0x7f:
			return fmt.Errorf("%w: sqlkv: %s may not hold a NUL or another control character", iqkvs.ErrInvalidArgument, field)
		case r > 0xFFFF:
			return fmt.Errorf("%w: sqlkv: %s may hold only characters of Unicode's Basic Multilingual Plane, as MySQL's identifiers do",
				iqkvs.ErrInvalidArgument, field)
		}
	}
	if strings.HasSuffix(s, " ") {
		return fmt.Errorf("%w: sqlkv: %s may not end in a space, as MySQL's database names may not", iqkvs.ErrInvalidArgument, field)
	}
	return nil
}

// validIdentifier checks one identifier against the pattern Names documents.
func validIdentifier(field, s string, allowEmpty bool) error {
	if s == "" {
		if allowEmpty {
			return nil
		}
		return fmt.Errorf("%w: sqlkv: %s is empty", iqkvs.ErrInvalidArgument, field)
	}
	if len(s) > maxIdentifier {
		return fmt.Errorf("%w: sqlkv: %s is %d bytes; an identifier is at most %d",
			iqkvs.ErrInvalidArgument, field, len(s), maxIdentifier)
	}
	for i := range len(s) {
		c := s[i]
		switch {
		case c == '_', c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z':
		case c >= '0' && c <= '9' && i > 0:
		default:
			return fmt.Errorf("%w: sqlkv: %s may hold only ASCII letters, digits and underscores, and may not begin with a digit",
				iqkvs.ErrInvalidArgument, field)
		}
	}
	return nil
}

// Spec is everything engine-specific about a store. The engine module builds
// it once at Open.
//
// A zero strategy value, or a statement the engine does not supply, withdraws
// the operation that needs it: an engine never has to say what it cannot do,
// only what it does.
type Spec struct {
	// Engine is the engine family.
	Engine Engine
	// Driver is the driver's name, "sqlite", "postgres" or "mysql": the descriptor's
	// Driver, Version.Driver and the name in every error.
	Driver string
	// BindStyle is how placeholders are written.
	BindStyle BindStyle
	// Quote is how identifiers are quoted. QuoteBacktick goes with
	// EngineMySQL and with nothing else.
	Quote QuoteStyle
	// MaxParams is the most placeholders one statement may carry; 0 means
	// the renderer's own bound of 65,535. MySQL's is 65,535.
	MaxParams int
	// RowBuckets are the row counts a row-group statement is rendered at,
	// ascending (MySQL, which has no array parameters, writes its multi-row
	// statements as row groups). Empty means none.
	RowBuckets []int
	// Names are the identifiers statements are rendered with. On MySQL the
	// schema is the database.
	Names Names
	// Write is how a single-statement write is wrapped.
	Write WriteStrategy
	// Clock is where a statement's notion of now comes from.
	Clock ClockStrategy
	// Arrays is how the engine's statements expect arrays bound. The
	// executor decides the encoding; this records what the statements were
	// written for.
	Arrays ArrayBind
	// ReplaySafe records that the engine's pool never re-sends a statement
	// after it was sent, which is what lets the database/sql executor run a
	// write on the pool rather than on a pinned connection. The executor's
	// own option decides; this is the engine's statement of it, for the
	// audit and for diagnostics.
	ReplaySafe bool
	// Classify maps an engine error to a [Class]. It is required.
	Classify func(err error) Class
	// Code returns the engine's code for an error, a SQLSTATE or a SQLite
	// extended result code, for an error's text. It is required.
	Code func(err error) string
	// Constraint returns the constraint an error names, if the engine
	// reports one, for an error's text and for telling a primary-key
	// violation from any other. Nil means the engine reports none.
	Constraint func(err error) string
	// SQL is the engine's text for each statement it supplies, in slot SQL.
	SQL []Statement
	// Limits are the store's limits, enforced before any input or output.
	Limits iqkvs.Limits

	// TTL is the expiry group's strategies (spec_ttl.go, ttl-point).
	TTL TTLSpec
	// Versions is the versioned-write group's strategies (spec_versions.go,
	// versions).
	Versions VersionSpec
	// Scan is the enumeration group's strategies (spec_scan.go, scans).
	Scan ScanSpec
	// Batch is the batch group's strategies (spec_batch.go, batches-txn).
	Batch BatchSpec
	// Txn is the transaction group's strategies (spec_txn.go, batches-txn).
	Txn TxnSpec
	// Durability is the durability group's strategies
	// (spec_durability.go, sqlite-durability).
	Durability DurabilitySpec
}

// Dialect returns what the renderer needs of the spec.
func (s *Spec) Dialect() Dialect {
	return Dialect{Bind: s.BindStyle, Quote: s.Quote, MaxParams: s.MaxParams, RowBuckets: s.RowBuckets}
}

// ScanSpec is the enumeration group's strategies.
type ScanSpec struct {
	// Paging is how a page is cut.
	Paging PagingStrategy
}

// PagingStrategy is how a scan page is bounded in bytes.
type PagingStrategy uint8

// The paging strategies. The zero value withdraws enumeration.
const (
	// PagingStepped stops stepping once the page's value bytes reach the
	// budget, counted in Go (SQLite).
	PagingStepped PagingStrategy = iota + 1
	// PagingWindowed cuts the page on the server with a running-sum window
	// under the LIMIT (PostgreSQL).
	PagingWindowed
)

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
