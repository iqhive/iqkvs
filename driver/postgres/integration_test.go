package postgres_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/postgres"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
)

// server is one server the integration tests run against, named by its
// address variable: the compose file's sql profile starts both.
type server struct{ name, addrVar string }

// servers are the servers the tests run against.
func servers() []server {
	return []server{{"pg15", "IQKVS_POSTGRES15_ADDR"}, {"pg17", "IQKVS_POSTGRES17_ADDR"}}
}

// each runs fn against every server whose address is set, under IQKVS_IT.
func each(t *testing.T, fn func(t *testing.T, addr string)) {
	for _, sv := range servers() {
		t.Run(sv.name, func(t *testing.T) {
			addr := os.Getenv(sv.addrVar)
			if os.Getenv("IQKVS_IT") == "" || addr == "" {
				t.Skipf("set IQKVS_IT=1 and %s to the %s server's address to run against it", sv.addrVar, sv.name)
			}
			fn(t, addr)
		})
	}
}

// password is the compose file's password, or the operator's.
func password() string {
	if p := os.Getenv("IQKVS_POSTGRES_PASSWORD"); p != "" {
		return p
	}
	return "iqkvs"
}

// config is the default configuration for a server and a table.
func config(addr, table string) postgres.Config {
	return postgres.Config{Host: addr, User: "postgres", Password: password(), Database: "iqkvs", Table: table}
}

// rawPool is a database/sql pool over pgx's stdlib driver, plaintext, for
// provisioning and for New.
func rawPool(tb testing.TB, addr string) *sql.DB {
	tb.Helper()
	cc, err := pgx.ParseConfig("postgres://postgres:" + password() + "@" + addr + "/iqkvs?sslmode=disable")
	if err != nil {
		tb.Fatal(err)
	}
	db := stdlib.OpenDB(*cc)
	tb.Cleanup(func() { _ = db.Close() })
	return db
}

// provision creates a fresh table and returns its name.
func provision(tb testing.TB, addr string) string {
	tb.Helper()
	return provisionOn(tb, rawPool(tb, addr))
}

// provisionOn creates a fresh table through db and returns its name.
func provisionOn(tb testing.TB, db *sql.DB) string {
	tb.Helper()
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	table := "t" + hex.EncodeToString(b)
	provisionTable(tb, db, table)
	return table
}

// provisionTable creates the named table through db.
func provisionTable(tb testing.TB, db *sql.DB, table string) {
	tb.Helper()
	ddl, err := postgres.DDL(postgres.Config{Table: table})
	if err != nil {
		tb.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, stmt := range ddl {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			tb.Fatalf("provisioning: %v", err)
		}
	}
	tb.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, _ = db.ExecContext(ctx, `DROP TABLE IF EXISTS "`+table+`", "`+table+`_meta"`)
	})
}

// open opens a store through Open over a fresh table at the default
// configuration.
func open(tb testing.TB, addr string, clock kvtest.ClockControl) *postgres.Store {
	tb.Helper()
	cfg := config(addr, provision(tb, addr))
	if clock != nil {
		cfg.Clock = clock
	}
	s, err := postgres.Open(testutil.CleanupContext(tb), cfg)
	if err != nil {
		tb.Fatalf("opening a store: %v", err)
	}
	tb.Cleanup(func() { _ = s.Close() })
	track(tb, s, cfg.Table, rawPool(tb, addr))
	return s
}

// borrow opens a store through New over a borrowed database/sql pool.
func borrow(tb testing.TB, addr string, clock kvtest.ClockControl) *postgres.Store {
	tb.Helper()
	cfg := postgres.Config{Table: provision(tb, addr)}
	if clock != nil {
		cfg.Clock = clock
	}
	s, err := postgres.New(testutil.CleanupContext(tb), rawPool(tb, addr), cfg)
	if err != nil {
		tb.Fatalf("opening a store over a borrowed pool: %v", err)
	}
	tb.Cleanup(func() { _ = s.Close() })
	track(tb, s, cfg.Table, rawPool(tb, addr))
	return s
}

// TestConformance runs the portable suite at the default configuration,
// through Open's pgx pool and through New's borrowed database/sql pool.
func TestConformance(t *testing.T) {
	each(t, func(t *testing.T, addr string) {
		for name, mk := range map[string]func(testing.TB, string, kvtest.ClockControl) *postgres.Store{"Open": open, "New": borrow} {
			t.Run(name, func(t *testing.T) {
				clock := kvtest.NewClock()
				kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store { return mk(tb, addr, clock) }, kvtest.WithClock(clock))
			})
		}
	})
}

// TestTheMappingAgreesWithTheStore holds MAPPING.md to a running store.
func TestTheMappingAgreesWithTheStore(t *testing.T) {
	each(t, func(t *testing.T, addr string) {
		kvtest.CheckMapping(t, open(t, addr, nil), "MAPPING.md")
	})
}

// TestTheSQLSuite runs the adversarial items every SQL engine runs, through
// both executors.
func TestTheSQLSuite(t *testing.T) {
	each(t, func(t *testing.T, addr string) {
		for name, mk := range map[string]func(testing.TB, string, kvtest.ClockControl) *postgres.Store{"Open": open, "New": borrow} {
			t.Run(name, func(t *testing.T) {
				hooks := withCommitFault(withExplain(suiteHooks()), func(tb testing.TB) iqkvs.Store { return mk(tb, addr, nil) })
				sqlkvtest.Run(t, sqlkvtest.Subject{
					Name: name, Engine: sqlkv.EnginePostgres, Borrowed: name == "New",
					NewClock: func() kvtest.ClockControl { return kvtest.NewClock() },
					Open:     func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store { return mk(tb, addr, clock) },
					Raw:      rawFor,
					Hooks:    hooks,
				})
			})
		}
	})
}
