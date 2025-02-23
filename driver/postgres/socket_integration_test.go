package postgres_test

import (
	"bytes"
	"log/slog"
	"os"
	"strings"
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

// TestOverAUnixSocket runs the portable suite and the SQL suite through Open
// with Host the directory holding the server's socket, and checks what the
// store says about that transport.
func TestOverAUnixSocket(t *testing.T) {
	dir := os.Getenv("IQKVS_POSTGRES_SOCKET_DIR")
	if os.Getenv("IQKVS_IT") == "" || dir == "" {
		t.Skip("set IQKVS_IT=1 and IQKVS_POSTGRES_SOCKET_DIR to the directory holding the server's .s.PGSQL.5432")
	}
	cc, err := pgx.ParseConfig("user=postgres dbname=iqkvs sslmode=disable host=" + dir + " password=" + password())
	if err != nil {
		t.Fatal(err)
	}
	admin := stdlib.OpenDB(*cc)
	t.Cleanup(func() { _ = admin.Close() })
	open := func(tb testing.TB, clock kvtest.ClockControl) *postgres.Store {
		tb.Helper()
		cfg := config(dir, provisionOn(tb, admin))
		if clock != nil {
			cfg.Clock = clock
		}
		s, err := postgres.Open(testutil.CleanupContext(tb), cfg)
		if err != nil {
			tb.Fatalf("opening a store over the socket: %v", err)
		}
		tb.Cleanup(func() { _ = s.Close() })
		return s
	}
	// A socket has nothing better than plaintext, so it is no step down:
	// no warning, and no advice to use verify-full, which a socket host
	// is refused.
	t.Run("Transport", func(t *testing.T) {
		var log bytes.Buffer
		cfg := config(dir, provisionOn(t, admin))
		cfg.Logger = slog.New(slog.NewTextHandler(&log, nil))
		s, err := postgres.Open(testutil.CleanupContext(t), cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		if got := s.Transport(); got.Mode != postgres.TransportPlaintext || got.Reason != "unix socket" {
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
			Name: "socket", Engine: sqlkv.EnginePostgres,
			NewClock: func() kvtest.ClockControl { return kvtest.NewClock() },
			Open:     func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store { return open(tb, clock) },
		})
	})
}
