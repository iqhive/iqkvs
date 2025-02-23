package postgres_test

import (
	"bytes"
	"errors"
	"log/slog"
	"os"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/postgres"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// TestTheTransportLadder opens a store against a server with a CA-signed
// certificate, one with a self-signed certificate and one with no TLS, under
// sslmode prefer (the default) and verify-full, once each: prefer reaches
// the best transport the server allows and says so, and verify-full reaches
// verified TLS or refuses.
func TestTheTransportLadder(t *testing.T) {
	caAddr, caRoot := os.Getenv("IQKVS_POSTGRES_TLS_CA_ADDR"), os.Getenv("IQKVS_POSTGRES_TLS_CA_ROOT")
	selfAddr, plainAddr := os.Getenv("IQKVS_POSTGRES_TLS_SELF_ADDR"), os.Getenv("IQKVS_POSTGRES15_ADDR")
	if os.Getenv("IQKVS_IT") == "" || caAddr == "" || caRoot == "" || selfAddr == "" || plainAddr == "" {
		t.Skip("set IQKVS_IT=1, IQKVS_POSTGRES_TLS_CA_ADDR and _ROOT, IQKVS_POSTGRES_TLS_SELF_ADDR and IQKVS_POSTGRES15_ADDR")
	}
	for _, c := range []struct {
		name, addr, sslmode string
		root                bool
		want                postgres.TransportMode
	}{
		{"CA-signed/prefer", caAddr, "", true, postgres.TransportTLSVerified},
		{"CA-signed/verify-full", caAddr, "verify-full", true, postgres.TransportTLSVerified},
		{"CA-signed without its root/prefer", caAddr, "", false, postgres.TransportTLSUnverified},
		{"self-signed/prefer", selfAddr, "", false, postgres.TransportTLSUnverified},
		{"self-signed/verify-full", selfAddr, "verify-full", false, ""},
		{"no TLS/prefer", plainAddr, "", false, postgres.TransportPlaintext},
		{"no TLS/verify-full", plainAddr, "verify-full", false, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			var log bytes.Buffer
			cfg := config(c.addr, provision(t, c.addr))
			cfg.SSLMode = c.sslmode
			cfg.Logger = slog.New(slog.NewTextHandler(&log, nil))
			if c.root {
				cfg.TLS = driverutil.TLS{RootCAFile: caRoot}
			}
			s, err := postgres.Open(testutil.CleanupContext(t), cfg)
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
			if stepped := c.want != postgres.TransportTLSVerified; stepped != strings.Contains(log.String(), "level=WARN") {
				t.Errorf("a step down to %q logged %q", c.want, log.String())
			}
			// Every pooled connection dials at the floor: several at once.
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
