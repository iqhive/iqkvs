package postgres_test

import (
	"database/sql"
	"net"
	"net/url"
	"testing"

	_ "github.com/lib/pq" // the database/sql driver New is held to beside pgx's own

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/postgres"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
)

// libpqPool is a database/sql pool over lib/pq, plaintext.
func libpqPool(tb testing.TB, addr string) *sql.DB {
	tb.Helper()
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		tb.Fatal(err)
	}
	u := url.URL{
		Scheme: "postgres", User: url.UserPassword("postgres", password()),
		Host: net.JoinHostPort(host, port), Path: "/iqkvs", RawQuery: "sslmode=disable",
	}
	db, err := sql.Open("postgres", u.String())
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = db.Close() })
	return db
}

// libpq opens a store through New over a lib/pq pool and a fresh table. A
// pool that is not pgx's own sends arrays as text literals and replays
// nothing, which this is the only test of against a server.
func libpq(tb testing.TB, addr string, clock kvtest.ClockControl) *postgres.Store {
	tb.Helper()
	db := libpqPool(tb, addr)
	cfg := postgres.Config{Table: provisionOn(tb, db)}
	if clock != nil {
		cfg.Clock = clock
	}
	s, err := postgres.New(testutil.CleanupContext(tb), db, cfg)
	if err != nil {
		tb.Fatalf("opening a store over a lib/pq pool: %v", err)
	}
	tb.Cleanup(func() { _ = s.Close() })
	track(tb, s, cfg.Table, libpqPool(tb, addr))
	return s
}

// TestNewOverLibPQ runs the portable suite and the SQL suite through New over
// a lib/pq pool, with the suite's hooks and raw reach on a lib/pq pool of
// their own, so that the items that hold a row or kill a connection, Sweep's
// race with a writer (5c), the network faults (11) and the row holders (22),
// run over lib/pq as well.
func TestNewOverLibPQ(t *testing.T) {
	each(t, func(t *testing.T, addr string) {
		t.Run("Conformance", func(t *testing.T) {
			clock := kvtest.NewClock()
			kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store { return libpq(tb, addr, clock) }, kvtest.WithClock(clock))
		})
		t.Run("SQL", func(t *testing.T) {
			sqlkvtest.Run(t, sqlkvtest.Subject{
				Name: "libpq", Engine: sqlkv.EnginePostgres, Borrowed: true,
				NewClock: func() kvtest.ClockControl { return kvtest.NewClock() },
				Open:     func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store { return libpq(tb, addr, clock) },
				Raw:      rawFor,
				Hooks:    withCommitFault(suiteHooks(), func(tb testing.TB) iqkvs.Store { return libpq(tb, addr, nil) }),
			})
		})
	})
}
