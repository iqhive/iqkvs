package mysql_test

import (
	"bytes"
	"database/sql"
	"log/slog"
	"os"
	"strings"
	"testing"

	gomysql "github.com/go-sql-driver/mysql"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/mysql"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
)

// TestOverAUnixSocket runs the portable suite and the SQL suite through Open
// with Host the path of the server's socket, for MySQL and for MariaDB, and
// checks what the store says about that transport.
func TestOverAUnixSocket(t *testing.T) {
	for _, sv := range []struct{ name, socketVar, flavour string }{
		{"mysql", "IQKVS_MYSQL_SOCKET", mysql.FlavourMySQL},
		{"mariadb", "IQKVS_MARIADB_SOCKET", mysql.FlavourMariaDB},
	} {
		t.Run(sv.name, func(t *testing.T) {
			path := os.Getenv(sv.socketVar)
			if os.Getenv("IQKVS_IT") == "" || path == "" {
				t.Skipf("set IQKVS_IT=1 and %s to the path of the server's socket", sv.socketVar)
			}
			mc := gomysql.NewConfig()
			mc.User, mc.Passwd, mc.Net, mc.Addr, mc.DBName = "root", password(), "unix", path, "iqkvs"
			conn, err := gomysql.NewConnector(mc)
			if err != nil {
				t.Fatal(err)
			}
			admin := sql.OpenDB(conn)
			t.Cleanup(func() { _ = admin.Close() })
			open := func(tb testing.TB, clock kvtest.ClockControl) *mysql.Store {
				tb.Helper()
				cfg := config(path, sv.flavour, provisionOn(tb, admin, sv.flavour))
				if clock != nil {
					cfg.Clock = clock
				}
				s, err := mysql.Open(testutil.CleanupContext(tb), cfg)
				if err != nil {
					tb.Fatalf("opening a store over the socket: %v", err)
				}
				tb.Cleanup(func() { _ = s.Close() })
				return s
			}
			// A socket has nothing better than plaintext, so it is no step
			// down: no warning, and no advice to use verify-full, which a
			// socket host is refused.
			t.Run("Transport", func(t *testing.T) {
				var log bytes.Buffer
				cfg := config(path, sv.flavour, provisionOn(t, admin, sv.flavour))
				cfg.Logger = slog.New(slog.NewTextHandler(&log, nil))
				s, err := mysql.Open(testutil.CleanupContext(t), cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = s.Close() }()
				if got := s.Transport(); got.Mode != mysql.TransportPlaintext || got.Reason != "unix socket" {
					t.Errorf("a store over a socket reports %+v", got)
				}
				notes := strings.Join(s.Descriptor().Notes, "\n")
				if !strings.Contains(notes, "unix socket") || strings.Contains(notes, "verify-full") {
					t.Errorf("the descriptor's notes on a socket: %s", notes)
				}
				if strings.Contains(log.String(), "level=WARN") {
					t.Errorf("opening over a socket warned: %s", log.String())
				}
			})
			t.Run("Conformance", func(t *testing.T) {
				clock := kvtest.NewClock()
				kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store { return open(tb, clock) }, kvtest.WithClock(clock))
			})
			t.Run("SQL", func(t *testing.T) {
				sqlkvtest.Run(t, sqlkvtest.Subject{
					Name: sv.name, Engine: sqlkv.EngineMySQL,
					NewClock: func() kvtest.ClockControl { return kvtest.NewClock() },
					Open:     func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store { return open(tb, clock) },
				})
			})
		})
	}
}
