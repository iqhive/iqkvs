package mysql_test

import (
	"bytes"
	"errors"
	"log/slog"
	"os"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/mysql"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// TestTheTransportLadder opens a store against a server with a CA-signed
// certificate, the self-signed certificate MySQL generates for itself, and a
// server with TLS turned off, under sslmode prefer (the default) and
// verify-full, once each.
func TestTheTransportLadder(t *testing.T) {
	caAddr, caRoot := os.Getenv("IQKVS_MYSQL_TLS_CA_ADDR"), os.Getenv("IQKVS_MYSQL_TLS_CA_ROOT")
	selfAddr, plainAddr := os.Getenv("IQKVS_MYSQL_ADDR"), os.Getenv("IQKVS_MYSQL_NOTLS_ADDR")
	if os.Getenv("IQKVS_IT") == "" || caAddr == "" || caRoot == "" || selfAddr == "" || plainAddr == "" {
		t.Skip("set IQKVS_IT=1, IQKVS_MYSQL_TLS_CA_ADDR and _ROOT, IQKVS_MYSQL_ADDR and IQKVS_MYSQL_NOTLS_ADDR")
	}
	for _, c := range []struct {
		name, addr, sslmode string
		root                bool
		want                mysql.TransportMode
	}{
		{"CA-signed/prefer", caAddr, "", true, mysql.TransportTLSVerified},
		{"CA-signed/verify-full", caAddr, "verify-full", true, mysql.TransportTLSVerified},
		{"self-signed/prefer", selfAddr, "", false, mysql.TransportTLSUnverified},
		{"self-signed/verify-full", selfAddr, "verify-full", false, ""},
		{"no TLS/prefer", plainAddr, "", false, mysql.TransportPlaintext},
		{"no TLS/verify-full", plainAddr, "verify-full", false, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			var log bytes.Buffer
			cfg := config(c.addr, mysql.FlavourMySQL, provision(t, c.addr, mysql.FlavourMySQL))
			cfg.SSLMode = c.sslmode
			cfg.Logger = slog.New(slog.NewTextHandler(&log, nil))
			if c.root {
				cfg.TLS = driverutil.TLS{RootCAFile: caRoot}
			}
			s, err := mysql.Open(testutil.CleanupContext(t), cfg)
			if c.want == "" {
				if err == nil {
					_ = s.Close()
					t.Fatalf("sslmode=%s opened a store at %q", c.sslmode, s.Transport().Mode)
				}
				if !errors.Is(err, iqkvs.ErrInvalidArgument) || !strings.Contains(err.Error(), "verify-full") {
					t.Fatalf("the refusal is %v, want an invalid-argument error naming verify-full", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = s.Close() }()
			got := s.Transport()
			if got.Mode != c.want {
				t.Fatalf("reached %q (%s), want %q", got.Mode, got.Reason, c.want)
			}
			if !strings.Contains(strings.Join(s.Descriptor().Notes, "\n"), "transport: "+string(c.want)) {
				t.Errorf("the descriptor's notes do not name the transport %q", c.want)
			}
			if stepped := c.want != mysql.TransportTLSVerified; stepped != strings.Contains(log.String(), "level=WARN") {
				t.Errorf("a step down to %q logged %q", c.want, log.String())
			}
			for i := range 8 {
				if err := s.Set(testutil.CleanupContext(t), string(rune('a'+i)), []byte("v")); err != nil {
					t.Fatal(err)
				}
			}
			if _, ok, err := s.Get(testutil.CleanupContext(t), "a"); !ok || err != nil {
				t.Fatalf("Get through the pool: %v %v", ok, err)
			}
		})
	}
}
