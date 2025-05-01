package sqlkvtest

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/kvtest"
)

// Subject is an engine's store, as the suite needs to see it.
type Subject struct {
	// Name names the subject in test names.
	Name string
	// Engine is the engine, for the cases that differ by engine and for the
	// fake-driver cases that run the engine's strategies: EngineSQLite,
	// EnginePostgres or EngineMySQL (MySQL and MariaDB alike; the flavour is
	// the subject's Name).
	Engine sqlkv.Engine
	// NewClock returns the clock a store is opened with: kvtest.NewClock for
	// SQLite, whose statements bind the clock, and NewRunningClock for
	// PostgreSQL and MySQL, whose servers judge time and need a clock that
	// runs.
	NewClock func() kvtest.ClockControl
	// Open returns a fresh, empty store at the default configuration on the
	// clock, closed when the test ends.
	Open func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store
	// Borrowed says the store runs on a pool the test lent it, which Close
	// leaves open, so the pool's connection count says nothing about what
	// the store still holds.
	Borrowed bool
	// Raw reaches a store's table directly. Nil skips the cases that need
	// it.
	Raw func(tb testing.TB, st iqkvs.Store) Raw
	// Hooks are what the groups' cases need beyond the store's methods.
	Hooks Hooks
}

// Hooks are the engine-specific reaches the cases use. Each is optional; a
// case that needs one the subject does not supply skips and says so. Each
// group sets its hooks in a file of its own in the engine module's tests.
type Hooks struct {
	// Sweep removes up to limit lapsed rows (ttl-point).
	Sweep func(ctx context.Context, st iqkvs.Store, limit int) (int, error)
	// CounterFallbacks reads the core's count of Increments the guarded
	// statement refused (versions).
	CounterFallbacks func(st iqkvs.Store) int64
	// Hold writes value under key with no deadline inside a transaction of
	// the test's own and keeps the row locked, uncommitted, until commit is
	// called: a key written again while a sweep runs (ttl-point). It fails
	// the test on an error.
	Hold func(tb testing.TB, st iqkvs.Store, key string, value []byte) (commit func() error)
	// Enumerate runs one page of a scan and returns its keys and the cursor
	// that resumes it (scans).
	Enumerate func(ctx context.Context, st iqkvs.Store, o iqkvs.ScanOptions) (keys []string, cursor string, err error)
	// WALBytes is the size of SQLite's write-ahead log (sqlite-durability).
	WALBytes func(tb testing.TB, st iqkvs.Store) int64
	// Pragmas reads every connection's pragmas back (sqlite-durability).
	Pragmas func(tb testing.TB, st iqkvs.Store) map[string]string
	// Explain returns each statement's plan, by name (sqlite-certify,
	// pg-ops-b).
	Explain func(tb testing.TB, st iqkvs.Store) map[string]string
	// Reopen closes a store and opens the same database again
	// (sqlite-durability).
	Reopen func(tb testing.TB, st iqkvs.Store) iqkvs.Store
	// SecondOpen opens the same database a second time while the store holds
	// it, with LockTimeout as its lock timeout, and returns the refusal; a
	// second store it did open is closed (sqlite-durability).
	SecondOpen func(tb testing.TB, st iqkvs.Store) error
	// LockTimeout is the lock timeout SecondOpen opens with.
	LockTimeout time.Duration
	// OpenMemory opens a fresh in-memory store at the default configuration
	// on the clock, closed when the test ends (sqlite-durability).
	OpenMemory func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store
	// MaxValue is the store's published value limit; nil reads the
	// descriptor's.
	MaxValue func(st iqkvs.Store) int
	// Lock takes key's row lock in a transaction of the test's own, as how
	// says, and keeps it until release is called, which rolls the
	// transaction back, or under HoldDelete commits it. It fails the test
	// on an error (pg-ops-a, mysql-ops-a).
	Lock func(tb testing.TB, st iqkvs.Store, key string, how Holder) (release func())
	// Kill ends every server connection of the store that is waiting for
	// a row lock on its table, from a session of the test's own, and
	// reports how many it ended (pg-ops-a, mysql-ops-a).
	Kill func(tb testing.TB, st iqkvs.Store) int
	// CommitFault opens a fresh, empty store at the default configuration,
	// closed when the test ends, on which a COMMIT can be made to fail after
	// the engine received it, and returns it with fail, which runs write, a
	// write of that store's that commits a change to a row, with its COMMIT
	// failing so: SQLite's write-ahead log failing in I/O as the COMMIT
	// writes it, or a PostgreSQL backend terminated while its COMMIT waits.
	// fail returns write's error and whether the fault struck (item 11).
	CommitFault func(tb testing.TB) (st iqkvs.Store, fail func(write func() error) (struck bool, err error))
	// FoundRows opens a fresh, empty store at the default configuration on
	// the clock through New, over a pool whose connections report the rows
	// an UPDATE matched rather than changed (clientFoundRows=true), closed
	// when the test ends (mysql-ops-a).
	FoundRows func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store
	// OpenBudget opens a fresh, empty store through Open with a pool of
	// conns connections, sizing its prepared hot set against room, as if
	// the server's max_prepared_stmt_count less Prepared_stmt_count were
	// room, or against the server's own room, as Open ships, when room is
	// negative; closed when the test ends (mysql-ops-b).
	OpenBudget func(tb testing.TB, room int64, conns int) iqkvs.Store
	// ServerRoom reads the server's room for prepared statements, every
	// session's together: max_prepared_stmt_count less
	// Prepared_stmt_count (mysql-ops-b).
	ServerRoom func(tb testing.TB) int64
	// HotSet is how many prepared statements a store keeps on each
	// connection: its hot set, counting a row-group statement once per row
	// bucket (mysql-ops-b).
	HotSet func(st iqkvs.Store) int
	// Prepared counts the statements the server holds prepared for the
	// store, or -1 when the server cannot say (mysql-ops-b).
	Prepared func(tb testing.TB, st iqkvs.Store) int
}

// Holder is how Hooks.Lock holds a key's row.
type Holder uint8

// The holders.
const (
	// HoldLock locks the key's existing row with SELECT ... FOR UPDATE and
	// changes nothing.
	HoldLock Holder = iota + 1
	// HoldRewrite rewrites the key's existing row: another value, no
	// deadline.
	HoldRewrite
	// HoldInsert inserts a row for the key, which must be absent.
	HoldInsert
	// HoldDelete deletes the key's existing row, and its release commits
	// the delete rather than roll it back.
	HoldDelete
	// HoldKeyShare locks the key's existing row in the weakest share mode
	// the engine has and changes nothing: PostgreSQL's FOR KEY SHARE, which
	// an upsert's update does not wait for and SELECT ... FOR UPDATE does,
	// and MySQL's shared lock, which both wait for.
	HoldKeyShare
)

// Raw reaches a store's table without the store, for the oracle and the
// cases that arrange a state the store's methods cannot.
type Raw interface {
	// Rows returns the whole table.
	Rows(ctx context.Context) ([]Row, error)
	// Session opens a session of its own on the database.
	Session(ctx context.Context) (Session, error)
	// Close releases what the reach holds.
	Close() error
}

// Session is a connection of the test's own.
type Session interface {
	// Exec runs a statement and reports the rows it changed.
	Exec(ctx context.Context, sql string, args ...any) (int64, error)
	// Query runs a statement and returns its rows.
	Query(ctx context.Context, sql string, args ...any) ([][]any, error)
	// Close closes the session.
	Close() error
}

// Row is one row of the table, as it is stored.
type Row struct {
	Key, Value []byte
	Life, Ver  int64
	// Exp is the deadline in Unix milliseconds, nil for none.
	Exp *int64
}

// item is one case of the suite.
type item struct {
	name string
	run  func(t *testing.T, s Subject)
}

// items is the suite, in order. Items 13, 14 and 19 are the
// networked engines' own and live in driver/postgres and driver/mysql; item
// 16, the lint, is a test of this package.
func items() []item {
	return []item{
		{"01-Keys", item01Keys},
		{"01b-Order", item01Order},
		{"02-Values", item02Values},
		{"03-Versions", item03Versions},
		{"03b-CounterGuard", item03bCounterGuard},
		{"04-Races", item04Races},
		{"05-Lapsed", item05Lapsed},
		{"05b-ServerClock", item05ServerClock},
		{"05c-Sweep", item05cSweep},
		{"06-Txn", item06Txn},
		{"07-Batches", item07Batches},
		{"08-MySQL", item08MySQL},
		{"09-WAL", item09WAL},
		{"10-Pragmas", item10Pragmas},
		{"11-Faults", item11Faults},
		{"12-CloseView", item12CloseView},
		{"12-CloseScan", item12CloseScan},
		{"12-CloseTxn", item12CloseTxn},
		{"15-Plans", item15Plans},
		{"17-Audit", item17Audit},
		{"18-Revision", item18Revision},
		{"18b-Incarnation", item18bIncarnation},
		{"20-Lock", item20Lock},
		{"21-Prefix", item21Prefix},
		{"21-Atomic", item21Atomic},
		{"22-Holders", item22Holders},
		{"23-Limit", item23Limit},
		{"23-Versions", item23Versions},
		{"23-Batch", item23Batch},
		{"23-Scan", item23Scan},
		{"24-BatchTTL", item24BatchTTL},
		{"25-PreparedBudget", item25PreparedBudget},
		{"26-ConsistentScan", item26ConsistentScan},
	}
}

// Run runs every item, in order, as subtests named for the item.
func Run(t *testing.T, s Subject) {
	t.Helper()
	if s.Open == nil || s.NewClock == nil {
		t.Fatal("sqlkvtest: the subject has no Open or no NewClock")
	}
	switch s.Engine {
	case sqlkv.EngineSQLite, sqlkv.EnginePostgres, sqlkv.EngineMySQL:
	default:
		t.Fatalf("sqlkvtest: the subject names no engine the suite knows: %v", s.Engine)
	}
	for _, it := range items() {
		t.Run(it.name, func(t *testing.T) { it.run(t, s) })
	}
}

// AuditInvoker is one core operation as the retry audit (item 17) calls it
// over the fake driver.
type AuditInvoker struct {
	// Op names the operation.
	Op string
	// Write says the operation may change the table, which is what makes
	// a failure of it ambiguous at all.
	Write bool
	// Run calls it once.
	Run func(ctx context.Context, s *sqlkv.Store) error
}

// AuditInvokers is every core operation the audit calls, from each group's
// list in item17_<group>.go. The audit fails an exported core operation with
// no invoker.
func AuditInvokers() []AuditInvoker {
	return slices.Concat(
		pointInvokers(),
		ttlInvokers(),
		versionsInvokers(),
		scanInvokers(),
		batchInvokers(),
		durabilityInvokers(),
	)
}

// open opens the subject's store on a new clock of its kind.
func (s Subject) open(tb testing.TB) (iqkvs.Store, kvtest.ClockControl) {
	tb.Helper()
	clock := s.NewClock()
	return s.Open(tb, clock), clock
}
