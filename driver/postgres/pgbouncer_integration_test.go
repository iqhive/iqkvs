package postgres_test

import (
	"database/sql"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/postgres"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
)

// pgbouncer is the address of a PgBouncer in transaction pooling mode with
// max_prepared_statements = 0, the pooler ExecModeExec exists for, or the
// test skips.
func pgbouncer(t *testing.T) string {
	t.Helper()
	addr := os.Getenv("IQKVS_POSTGRES_PGBOUNCER_ADDR")
	if os.Getenv("IQKVS_IT") == "" || addr == "" {
		t.Skip("set IQKVS_IT=1 and IQKVS_POSTGRES_PGBOUNCER_ADDR to a PgBouncer in transaction pooling mode")
	}
	return addr
}

// bouncerPool is a database/sql pool over pgx's stdlib driver through the
// pooler, sending every statement unprepared: a transaction-mode pooler with
// no prepared-statement support cannot keep the statements pgx's default
// mode prepares.
func bouncerPool(tb testing.TB, addr string) *pgx.ConnConfig {
	tb.Helper()
	cc, err := pgx.ParseConfig("postgres://postgres:" + password() + "@" + addr + "/iqkvs?sslmode=disable")
	if err != nil {
		tb.Fatal(err)
	}
	cc.DefaultQueryExecMode = pgx.QueryExecModeExec
	return cc
}

// bouncerDB is a database/sql pool through the pooler, closed when the test
// ends.
func bouncerDB(tb testing.TB, addr string) *sql.DB {
	tb.Helper()
	db := stdlib.OpenDB(*bouncerPool(tb, addr))
	tb.Cleanup(func() { _ = db.Close() })
	return db
}

// TestBehindPgBouncerInTransactionMode runs the portable suite and the SQL
// suite through a transaction-mode PgBouncer that keeps no prepared
// statements: through Open with ExecMode exec, and through New over a pgx
// stdlib pool whose own exec mode is exec. The suite's hooks and raw reach
// go through the pooler too, so that Sweep's race with a writer holding the
// row is run where the pooler hands each transaction a server connection of
// its own.
func TestBehindPgBouncerInTransactionMode(t *testing.T) {
	addr := pgbouncer(t)
	open := func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store {
		tb.Helper()
		db := bouncerDB(tb, addr)
		cfg := config(addr, provisionOn(tb, db))
		cfg.ExecMode = postgres.ExecModeExec
		if clock != nil {
			cfg.Clock = clock
		}
		s, err := postgres.Open(testutil.CleanupContext(tb), cfg)
		if err != nil {
			tb.Fatalf("opening a store through the pooler: %v", err)
		}
		tb.Cleanup(func() { _ = s.Close() })
		track(tb, s, cfg.Table, db)
		return s
	}
	borrow := func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store {
		tb.Helper()
		db := bouncerDB(tb, addr)
		cfg := postgres.Config{Table: provisionOn(tb, db)}
		if clock != nil {
			cfg.Clock = clock
		}
		s, err := postgres.New(testutil.CleanupContext(tb), db, cfg)
		if err != nil {
			tb.Fatalf("opening a store over a borrowed pool through the pooler: %v", err)
		}
		tb.Cleanup(func() { _ = s.Close() })
		track(tb, s, cfg.Table, bouncerDB(tb, addr))
		return s
	}
	for name, mk := range map[string]func(testing.TB, kvtest.ClockControl) iqkvs.Store{"Open": open, "New": borrow} {
		t.Run(name, func(t *testing.T) {
			t.Run("Conformance", func(t *testing.T) {
				clock := kvtest.NewClock()
				kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store { return mk(tb, clock) }, kvtest.WithClock(clock))
			})
			t.Run("SQL", func(t *testing.T) {
				sqlkvtest.Run(t, sqlkvtest.Subject{
					Name: name, Engine: sqlkv.EnginePostgres, Borrowed: name == "New",
					NewClock: func() kvtest.ClockControl { return kvtest.NewClock() },
					Open:     mk,
					Raw:      rawFor,
					Hooks:    withCommitFault(withExplain(suiteHooks()), func(tb testing.TB) iqkvs.Store { return mk(tb, nil) }),
				})
			})
		})
	}
}
