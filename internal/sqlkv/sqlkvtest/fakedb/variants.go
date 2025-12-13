package fakedb

import (
	"errors"
	"slices"

	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// Variant is one engine as its module builds it, over the fake: the spec,
// with only the statements the engine supplies and the engine's strategies;
// how the fake behaves, as that engine's client library does; and the
// executor's options, as the module sets them. The retry audit (item 17) and
// the fault items (item 11) run every variant, and each engine module's
// tests hold its variants to the spec it really builds, so that the audit
// runs the spec that ships.
//
// The executor is always the database/sql one, because the fake is a
// database/sql driver: it is what MySQL, PostgreSQL's New and lib/pq run
// on. SQLite's native executor and the pgx one PostgreSQL's Open runs on
// report for themselves whether a failed call reached the engine, and are
// held to that through the engine instead, by item 11's Commit half.
type Variant struct {
	// Name names the variant in test names.
	Name string
	// Spec is the engine's spec over the fake.
	Spec sqlkv.Spec
	// Fake is the fake's behaviour; Script is left for the test.
	Fake Options
	// Exec is the executor's options; DB is left for the test.
	Exec sqlkv.SQLDBOptions
	// HotIDs are the statements the executor prepares once and keeps.
	HotIDs []sqlkv.StmtID
}

// Hot says whether the executor prepares the statement of a catalogue name
// once and keeps it, rather than for each run.
func (v Variant) Hot(name string) bool {
	for _, e := range sqlkv.Catalog() {
		if e.Name == name {
			return slices.Contains(v.HotIDs, e.ID)
		}
	}
	return false
}

// Variants returns an engine's variants: SQLite; PostgreSQL 18 and 15 on
// pgx (Open and New over pgx's database/sql driver alike, as far as replay
// and arrays go) and PostgreSQL 18 on lib/pq; MySQL and MariaDB through Open,
// whose sessions are READ COMMITTED, and through New.
func Variants(e sqlkv.Engine) []Variant {
	base := FakeSpec(e)
	if e != sqlkv.EnginePostgres {
		// SQLite and MySQL render a batch as a row group at these row
		// counts, as both engine modules do.
		base.RowBuckets = []int{1, 2, 4, 8, 16, 32, 64, 128}
		base.SQL = statements(true)
	}
	with := func(name string, ids []sqlkv.StmtID, edit func(sp *sqlkv.Spec), fake Options, x sqlkv.SQLDBOptions) Variant {
		sp := base
		sp.SQL = slices.DeleteFunc(slices.Clone(base.SQL), func(st sqlkv.Statement) bool { return !slices.Contains(ids, st.ID) })
		if edit != nil {
			edit(&sp)
		}
		x.ReplaySafe, x.Arrays = fake.ReplaySafe, sp.Arrays
		return Variant{Name: name, Spec: sp, Fake: fake, Exec: x}
	}
	switch e {
	case sqlkv.EngineSQLite:
		// SQLite's native executor lends the engine's own buffer, as the
		// fake lends its own.
		return []Variant{with("sqlite", SQLiteStatements(), nil, Options{ReplaySafe: true}, sqlkv.SQLDBOptions{Lends: true})}
	case sqlkv.EnginePostgres:
		pg18 := append(PostgresStatements(), sqlkv.StmtSwap)
		pg15 := append(PostgresStatements(), sqlkv.StmtSwapLocked)
		swapLocked := func(sp *sqlkv.Spec) { sp.Versions.Swap = sqlkv.SwapLockedUpdateThenInsert }
		textArrays := func(sp *sqlkv.Spec) { sp.Arrays = sqlkv.ArrayTextLiteral }
		return []Variant{
			// Open's native pgx executor lends pgx's buffer.
			with("postgres18", pg18, nil, Options{ReplaySafe: true}, sqlkv.SQLDBOptions{Lends: true}),
			with("postgres15", pg15, swapLocked, Options{ReplaySafe: true}, sqlkv.SQLDBOptions{Lends: true}),
			// lib/pq returns driver.ErrBadConn after a statement was sent,
			// so the executor is told the pool is not replay-safe and pins
			// every write.
			with("postgres18-libpq", pg18, textArrays, Options{ReplaySafe: false}, sqlkv.SQLDBOptions{}),
		}
	case sqlkv.EngineMySQL:
		x := sqlkv.SQLDBOptions{
			Prepare:        func(r *sqlkv.Rendered) bool { return slices.Contains(mysqlHot(), r.ID) },
			PrepareRefused: PrepareRefused,
			TextPrepares:   true,
			// go-sql-driver lends its receive buffer through sql.RawBytes,
			// as the fake lends its own.
			Lends: true,
		}
		session := func(sp *sqlkv.Spec) { sp.TTL.Sweep = sqlkv.SweepOrderLimitSession }
		fake := Options{ReplaySafe: true, PrepareArgs: true}
		open, borrowed := with("mysql-open", MySQLStatements(), session, fake, x), with("mysql-new", MySQLStatements(), nil, fake, x)
		open.HotIDs, borrowed.HotIDs = mysqlHot(), mysqlHot()
		return []Variant{open, borrowed}
	default:
		return nil
	}
}

// PrepareRefused is the fake's 1461, a PREPARE refused for want of room, as
// driver/mysql's prepareRefused recognises the server's.
func PrepareRefused(err error) bool {
	var ce *CodeError
	ok := errors.As(err, &ce)
	return ok && ce.Code == "1461"
}

// Preparation-path audits need a MySQL-shaped statement set so pool and
// single-run preparation both reach the recorder.
func mysqlHot() []sqlkv.StmtID {
	return []sqlkv.StmtID{sqlkv.StmtGet, sqlkv.StmtSet, sqlkv.StmtDelete, sqlkv.StmtSetTTL, sqlkv.StmtExists, sqlkv.StmtGetVersioned}
}

// SQLiteStatements lets preparation checks exercise dialect-specific shapes.
func SQLiteStatements() []sqlkv.StmtID {
	return []sqlkv.StmtID{
		sqlkv.StmtPing, sqlkv.StmtMeta, sqlkv.StmtGet, sqlkv.StmtSet, sqlkv.StmtDelete,
		sqlkv.StmtSetTTL, sqlkv.StmtExists, sqlkv.StmtExpiration, sqlkv.StmtTouch, sqlkv.StmtPersist, sqlkv.StmtSweep,
		sqlkv.StmtGetVersioned, sqlkv.StmtRevision, sqlkv.StmtCreate, sqlkv.StmtInsert, sqlkv.StmtReplace,
		sqlkv.StmtCompareAndSwap, sqlkv.StmtCompareAndSwapValue, sqlkv.StmtCompareAndDelete,
		sqlkv.StmtIncrementReturning, sqlkv.StmtRowForUpdate, sqlkv.StmtRowRewrite,
		sqlkv.StmtScanFwd, sqlkv.StmtScanFwdOpen, sqlkv.StmtScanRev, sqlkv.StmtScanRevOpen,
		sqlkv.StmtKeysFwd, sqlkv.StmtKeysFwdOpen, sqlkv.StmtKeysRev, sqlkv.StmtKeysRevOpen,
		sqlkv.StmtLen, sqlkv.StmtLenRange, sqlkv.StmtLenFrom, sqlkv.StmtClear, sqlkv.StmtDeleteRange, sqlkv.StmtDeleteFrom,
		sqlkv.StmtGetManyRows,
	}
}

// PostgresStatements are the statements driver/postgres supplies on every
// server it supports; Swap's is the server's own, StmtSwap from PostgreSQL
// 18 and StmtSwapLocked before it.
func PostgresStatements() []sqlkv.StmtID {
	return []sqlkv.StmtID{
		sqlkv.StmtPing, sqlkv.StmtMeta, sqlkv.StmtGet, sqlkv.StmtSet, sqlkv.StmtDelete, sqlkv.StmtClock,
		sqlkv.StmtSetTTL, sqlkv.StmtExists, sqlkv.StmtExpiration, sqlkv.StmtTouch, sqlkv.StmtPersist, sqlkv.StmtSweep,
		sqlkv.StmtGetAndTouch,
		sqlkv.StmtGetVersioned, sqlkv.StmtRevision, sqlkv.StmtCreate, sqlkv.StmtInsert, sqlkv.StmtReplace,
		sqlkv.StmtCompareAndSwap, sqlkv.StmtCompareAndSwapValue, sqlkv.StmtCompareAndDelete,
		sqlkv.StmtIncrementReturning, sqlkv.StmtRowForUpdate, sqlkv.StmtRowRewrite,
		sqlkv.StmtScanFwd, sqlkv.StmtScanFwdOpen, sqlkv.StmtScanRev, sqlkv.StmtScanRevOpen,
		sqlkv.StmtKeysFwd, sqlkv.StmtKeysFwdOpen, sqlkv.StmtKeysRev, sqlkv.StmtKeysRevOpen,
		sqlkv.StmtLen, sqlkv.StmtLenRange, sqlkv.StmtLenFrom, sqlkv.StmtClear, sqlkv.StmtDeleteRange, sqlkv.StmtDeleteFrom,
		sqlkv.StmtGetManyArray, sqlkv.StmtDeleteManyArray, sqlkv.StmtTxnLock,
	}
}

// MySQLStatements are the statements driver/mysql supplies, MySQL and
// MariaDB alike.
func MySQLStatements() []sqlkv.StmtID {
	return []sqlkv.StmtID{
		sqlkv.StmtPing, sqlkv.StmtMeta, sqlkv.StmtGet, sqlkv.StmtSet, sqlkv.StmtDelete, sqlkv.StmtClock,
		sqlkv.StmtSetTTL, sqlkv.StmtExists, sqlkv.StmtExpiration, sqlkv.StmtTouch, sqlkv.StmtPersist, sqlkv.StmtSweep,
		sqlkv.StmtGetTouched,
		sqlkv.StmtGetVersioned, sqlkv.StmtRevision, sqlkv.StmtInsert, sqlkv.StmtDeleteLapsed, sqlkv.StmtReplace,
		sqlkv.StmtCompareAndSwap, sqlkv.StmtCompareAndSwapValue, sqlkv.StmtCompareAndDelete,
		sqlkv.StmtIncrementInsertID, sqlkv.StmtRowForUpdate, sqlkv.StmtRowRewrite,
		sqlkv.StmtScanFwd, sqlkv.StmtScanFwdOpen, sqlkv.StmtScanRev, sqlkv.StmtScanRevOpen,
		sqlkv.StmtKeysFwd, sqlkv.StmtKeysFwdOpen, sqlkv.StmtKeysRev, sqlkv.StmtKeysRevOpen,
		sqlkv.StmtLen, sqlkv.StmtLenRange, sqlkv.StmtLenFrom, sqlkv.StmtClear, sqlkv.StmtDeleteRange, sqlkv.StmtDeleteFrom,
		sqlkv.StmtGetManyRows, sqlkv.StmtSetManyRows, sqlkv.StmtDeleteManyRows, sqlkv.StmtTxnGetLocking,
	}
}
