package mysql_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"os"
	"testing"
	"time"

	gomysql "github.com/go-sql-driver/mysql"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/mysql"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
)

// server is one server the integration tests run against, named by its
// address variable: the compose file's sql profile starts each.
type server struct {
	name, addrVar, flavour string
}

// servers are the servers the tests run against.
func servers() []server {
	return []server{
		{"mysql84", "IQKVS_MYSQL_ADDR", mysql.FlavourMySQL},
		{"mariadb118", "IQKVS_MARIADB_ADDR", mysql.FlavourMariaDB},
		{"mysql9", "IQKVS_MYSQL9_ADDR", mysql.FlavourMySQL},
		{"mariadb12", "IQKVS_MARIADB12_ADDR", mysql.FlavourMariaDB},
	}
}

// each runs fn against every server whose address is set, under IQKVS_IT.
func each(t *testing.T, fn func(t *testing.T, sv server, addr string)) {
	for _, sv := range servers() {
		t.Run(sv.name, func(t *testing.T) {
			addr := os.Getenv(sv.addrVar)
			if os.Getenv("IQKVS_IT") == "" || addr == "" {
				t.Skipf("set IQKVS_IT=1 and %s to the %s server's address to run against it", sv.addrVar, sv.name)
			}
			fn(t, sv, addr)
		})
	}
}

// password is the compose file's root password, or the operator's.
func password() string {
	if p := os.Getenv("IQKVS_MYSQL_PASSWORD"); p != "" {
		return p
	}
	return "iqkvs"
}

// config is the default configuration for a server and a table.
func config(addr, flavour, table string) mysql.Config {
	return mysql.Config{Host: addr, User: "root", Password: password(), Database: "iqkvs", Table: table, Flavour: flavour}
}

// rawPool is a plain go-sql-driver pool on the server, for provisioning and
// for New.
func rawPool(tb testing.TB, addr string, mod func(*gomysql.Config)) *sql.DB {
	tb.Helper()
	mc := gomysql.NewConfig()
	mc.User, mc.Passwd, mc.Net, mc.Addr, mc.DBName = "root", password(), "tcp", addr, "iqkvs"
	mc.TLS = nil
	// As Open's own client does: learn the server's max_allowed_packet, so
	// that a value of the published limit goes as long data where the
	// server's packet is smaller than go-sql-driver's default (MariaDB's
	// 16 MiB). New's documentation says a borrowed pool needs the same.
	mc.MaxAllowedPacket = 0
	mc.Params = map[string]string{"time_zone": "'+00:00'"}
	if mod != nil {
		mod(mc)
	}
	conn, err := gomysql.NewConnector(mc)
	if err != nil {
		tb.Fatal(err)
	}
	db := sql.OpenDB(conn)
	tb.Cleanup(func() { _ = db.Close() })
	return db
}

// provision creates a fresh table and returns its name.
func provision(tb testing.TB, addr, flavour string) string {
	tb.Helper()
	return provisionOn(tb, rawPool(tb, addr, nil), flavour)
}

// provisionOn creates a fresh table through db and returns its name.
func provisionOn(tb testing.TB, db *sql.DB, flavour string) string {
	tb.Helper()
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	table := "t" + hex.EncodeToString(b)
	provisionTable(tb, db, flavour, table)
	return table
}

// provisionTable creates the named table through db.
func provisionTable(tb testing.TB, db *sql.DB, flavour, table string) {
	tb.Helper()
	ddl, err := mysql.DDL(mysql.Config{Database: "iqkvs", Table: table, Flavour: flavour})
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
		_, _ = db.ExecContext(ctx, "DROP TABLE IF EXISTS `"+table+"`, `"+table+"_meta`")
	})
}

// open opens a store over a fresh table at the default configuration.
func open(tb testing.TB, addr, flavour string, clock kvtest.ClockControl) *mysql.Store {
	tb.Helper()
	cfg := config(addr, flavour, provision(tb, addr, flavour))
	if clock != nil {
		cfg.Clock = clock
	}
	s, err := mysql.Open(testutil.CleanupContext(tb), cfg)
	if err != nil {
		tb.Fatalf("opening a store: %v", err)
	}
	tb.Cleanup(func() { _ = s.Close() })
	track(tb, s, cfg.Table, rawPool(tb, addr, nil))
	return s
}

// borrow opens a store through New over a borrowed pool and a fresh table.
func borrow(tb testing.TB, addr, flavour string, clock kvtest.ClockControl) *mysql.Store {
	tb.Helper()
	cfg := mysql.Config{Database: "iqkvs", Table: provision(tb, addr, flavour)}
	if clock != nil {
		cfg.Clock = clock
	}
	s, err := mysql.New(testutil.CleanupContext(tb), rawPool(tb, addr, nil), cfg)
	if err != nil {
		tb.Fatalf("opening a store over a borrowed pool: %v", err)
	}
	tb.Cleanup(func() { _ = s.Close() })
	track(tb, s, cfg.Table, rawPool(tb, addr, nil))
	return s
}

// borrowFoundRows opens a store through New over a borrowed pool whose
// connections report the rows an UPDATE matched rather than changed
// (clientFoundRows=true), and a fresh table.
func borrowFoundRows(tb testing.TB, addr, flavour string, clock kvtest.ClockControl) *mysql.Store {
	tb.Helper()
	cfg := mysql.Config{Database: "iqkvs", Table: provision(tb, addr, flavour)}
	if clock != nil {
		cfg.Clock = clock
	}
	found := func(mc *gomysql.Config) { mc.ClientFoundRows = true }
	s, err := mysql.New(testutil.CleanupContext(tb), rawPool(tb, addr, found), cfg)
	if err != nil {
		tb.Fatalf("opening a store over a found-rows pool: %v", err)
	}
	tb.Cleanup(func() { _ = s.Close() })
	track(tb, s, cfg.Table, rawPool(tb, addr, nil))
	return s
}

// constructors are the ways the suites open a store: Open, New over a
// borrowed pool, and New over a pool that reports found rows (item 8).
func constructors() map[string]func(testing.TB, string, string, kvtest.ClockControl) *mysql.Store {
	return map[string]func(testing.TB, string, string, kvtest.ClockControl) *mysql.Store{
		"Open": open, "New": borrow, "NewFoundRows": borrowFoundRows,
	}
}

// TestConformance runs the portable suite at the default configuration,
// through Open, through New and through New over a found-rows pool.
func TestConformance(t *testing.T) {
	each(t, func(t *testing.T, sv server, addr string) {
		for name, mk := range constructors() {
			t.Run(name, func(t *testing.T) {
				clock := kvtest.NewClock()
				kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store { return mk(tb, addr, sv.flavour, clock) },
					kvtest.WithClock(clock))
			})
		}
	})
}

// TestTheMappingAgreesWithTheStore holds MAPPING.md to a running store.
func TestTheMappingAgreesWithTheStore(t *testing.T) {
	each(t, func(t *testing.T, sv server, addr string) {
		kvtest.CheckMapping(t, open(t, addr, sv.flavour, nil), "MAPPING.md")
	})
}

// TestTheSQLSuite runs the adversarial items every SQL engine runs, through
// each constructor.
func TestTheSQLSuite(t *testing.T) {
	each(t, func(t *testing.T, sv server, addr string) {
		for name, mk := range constructors() {
			t.Run(name, func(t *testing.T) {
				hooks := suiteHooks()
				hooks.FoundRows = func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store {
					return borrowFoundRows(tb, addr, sv.flavour, clock)
				}
				hooks.OpenBudget = func(tb testing.TB, room int64, conns int) iqkvs.Store {
					return openBudget(tb, addr, sv.flavour, room, conns)
				}
				hooks.ServerRoom = func(tb testing.TB) int64 { return serverRoom(tb, addr) }
				hooks.HotSet = func(st iqkvs.Store) int { return mysql.HotSetSize(st.(*mysql.Store)) }
				hooks.Prepared = prepared
				sqlkvtest.Run(t, sqlkvtest.Subject{
					Name: name, Engine: sqlkv.EngineMySQL, Borrowed: name != "Open",
					NewClock: func() kvtest.ClockControl { return kvtest.NewClock() },
					Open:     func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store { return mk(tb, addr, sv.flavour, clock) },
					Raw:      rawFor,
					Hooks:    hooks,
				})
			})
		}
	})
}

// openBudget opens a store through Open with a pool of conns connections,
// its hot set sized against room in place of the server's own, or against
// the server's own when room is negative.
func openBudget(tb testing.TB, addr, flavour string, room int64, conns int) *mysql.Store {
	tb.Helper()
	cfg := config(addr, flavour, provision(tb, addr, flavour))
	cfg.MaxConns = conns
	var (
		s   *mysql.Store
		err error
	)
	switch {
	case room < 0:
		s, err = mysql.Open(testutil.CleanupContext(tb), cfg)
	default:
		s, err = mysql.OpenWithPreparedRoom(testutil.CleanupContext(tb), cfg, room)
	}
	if err != nil {
		tb.Fatalf("opening a store sized against room for %d statements: %v", room, err)
	}
	tb.Cleanup(func() { _ = s.Close() })
	track(tb, s, cfg.Table, rawPool(tb, addr, nil))
	return s
}

// serverRoom reads the server's room for prepared statements, every
// session's together, as Open reads it.
func serverRoom(tb testing.TB, addr string) int64 {
	tb.Helper()
	db := rawPool(tb, addr, nil)
	var (
		limit, used int64
		name        string
	)
	if err := db.QueryRowContext(testutil.CleanupContext(tb), "SELECT @@global.max_prepared_stmt_count").Scan(&limit); err != nil {
		tb.Fatal(err)
	}
	if err := db.QueryRowContext(testutil.CleanupContext(tb), "SHOW GLOBAL STATUS LIKE 'Prepared_stmt_count'").Scan(&name, &used); err != nil {
		tb.Fatal(err)
	}
	return limit - used
}

// prepared counts the statements the server holds prepared over a tracked
// store's table, from performance_schema, or -1 where the server keeps no
// performance_schema (MariaDB's default).
func prepared(tb testing.TB, st iqkvs.Store) int {
	tb.Helper()
	db, table := reachOf(tb, st)
	var on int
	if err := db.QueryRowContext(testutil.CleanupContext(tb), "SELECT @@performance_schema").Scan(&on); err != nil {
		tb.Fatal(err)
	}
	if on == 0 {
		return -1
	}
	var n int
	if err := db.QueryRowContext(testutil.CleanupContext(tb), "SELECT COUNT(*) FROM performance_schema.prepared_statements_instances WHERE SQL_TEXT LIKE ?",
		"%`"+table+"`%").Scan(&n); err != nil {
		tb.Fatal(err)
	}
	return n
}

// TestCreateIsRightWhateverClientFoundRowsSays runs Create through a
// borrowed pool that reports found rows rather than changed rows, over a
// live key, a lapsed key and an absent one: Create's answer must not depend
// on which count the connection reports.
func TestCreateIsRightWhateverClientFoundRowsSays(t *testing.T) {
	each(t, func(t *testing.T, sv server, addr string) {
		for _, found := range []bool{false, true} {
			table := provision(t, addr, sv.flavour)
			db := rawPool(t, addr, func(mc *gomysql.Config) { mc.ClientFoundRows = found })
			clock := kvtest.NewClock()
			cfg := mysql.Config{Database: "iqkvs", Table: table, Clock: clock}
			s, err := mysql.New(testutil.CleanupContext(t), db, cfg)
			if err != nil {
				t.Fatal(err)
			}
			ctx := testutil.CleanupContext(t)
			if ok, err := s.Create(ctx, "absent", []byte("1"), iqkvs.WriteOptions{}); !ok || err != nil {
				t.Errorf("clientFoundRows=%v: Create of an absent key: %v, %v", found, ok, err)
			}
			if ok, err := s.Create(ctx, "absent", []byte("2"), iqkvs.WriteOptions{}); ok || err != nil {
				t.Errorf("clientFoundRows=%v: Create of a live key: %v, %v", found, ok, err)
			}
			if err := s.SetTTL(ctx, "lapsing", []byte("1"), time.Second); err != nil {
				t.Fatal(err)
			}
			clock.Advance(2 * time.Second)
			if ok, err := s.Create(ctx, "lapsing", []byte("2"), iqkvs.WriteOptions{}); !ok || err != nil {
				t.Errorf("clientFoundRows=%v: Create over a lapsed key: %v, %v", found, ok, err)
			}
			if ok, err := s.Replace(ctx, "lapsing", []byte("2"), iqkvs.WriteOptions{}); !ok || err != nil {
				t.Errorf("clientFoundRows=%v: Replace with the value already stored: %v, %v", found, ok, err)
			}
			if got := s.Transport().Mode; got != mysql.TransportBorrowed {
				t.Errorf("a store over a borrowed pool reports %q", got)
			}
			_ = s.Close()
			if err := db.PingContext(ctx); err != nil {
				t.Errorf("Close closed the borrowed pool: %v", err)
			}
		}
	})
}
