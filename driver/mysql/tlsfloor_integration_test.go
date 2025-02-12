package mysql_test

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/mysql"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// TestTheTLSFloorHoldsUnderALivePool, on MySQL 8.4: its self-signed server
// is the certificate MySQL generates for itself. It opens a store through a proxy in front
// of one server, then replaces the server behind the proxy, as a restart
// with other TLS settings would, and closes every pooled connection: the
// pool's new connections must reach the transport Open reached or fail,
// never step down, and may reach better. Each server has the table, so a
// connection that stepped down would succeed.
func TestTheTLSFloorHoldsUnderALivePool(t *testing.T) {
	caAddr, caRoot := os.Getenv("IQKVS_MYSQL_TLS_CA_ADDR"), os.Getenv("IQKVS_MYSQL_TLS_CA_ROOT")
	selfAddr, plainAddr := os.Getenv("IQKVS_MYSQL_ADDR"), os.Getenv("IQKVS_MYSQL_NOTLS_ADDR")
	if os.Getenv("IQKVS_IT") == "" || caAddr == "" || caRoot == "" || selfAddr == "" || plainAddr == "" {
		t.Skip("set IQKVS_IT=1, IQKVS_MYSQL_TLS_CA_ADDR and _ROOT, IQKVS_MYSQL_ADDR and IQKVS_MYSQL_NOTLS_ADDR")
	}
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	table := "t" + hex.EncodeToString(b)
	for _, addr := range []string{caAddr, selfAddr, plainAddr} {
		provisionTable(t, rawPool(t, addr, nil), mysql.FlavourMySQL, table)
	}
	type step struct {
		to   string
		fail bool
	}
	for _, c := range []struct {
		name, from, sslmode string
		floor               mysql.TransportMode
		then                []step
	}{
		{
			"verified/prefer", caAddr, "", mysql.TransportTLSVerified,
			[]step{{selfAddr, true}, {plainAddr, true}, {caAddr, false}},
		},
		{
			"verified/verify-full", caAddr, "verify-full", mysql.TransportTLSVerified,
			[]step{{selfAddr, true}, {plainAddr, true}, {caAddr, false}},
		},
		{
			"unverified/prefer", selfAddr, "", mysql.TransportTLSUnverified,
			[]step{{plainAddr, true}, {caAddr, false}, {selfAddr, false}},
		},
		{
			"plaintext/prefer", plainAddr, "", mysql.TransportPlaintext,
			[]step{{caAddr, false}, {selfAddr, false}},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			proxy := sqlkvtest.NewSwitchProxy(t, c.from)
			cfg := config(proxy.Addr(), mysql.FlavourMySQL, table)
			cfg.SSLMode = c.sslmode
			cfg.TLS = driverutil.TLS{RootCAFile: caRoot}
			s, err := mysql.Open(testutil.CleanupContext(t), cfg)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = s.Close() }()
			if got := s.Transport().Mode; got != c.floor {
				t.Fatalf("Open reached %q, want %q", got, c.floor)
			}
			names := map[string]string{caAddr: "CA-signed", selfAddr: "self-signed", plainAddr: "no TLS"}
			for _, st := range c.then {
				proxy.Switch(st.to)
				// The first operations may meet a connection the switch
				// closed; every later one dials.
				ok, last := 0, error(nil)
				for i := range 6 {
					switch err := s.Set(testutil.CleanupContext(t), "k", []byte{byte(i)}); {
					case err != nil:
						last = err
					default:
						ok++
					}
				}
				switch {
				case st.fail && ok > 0:
					t.Errorf("after the server became %s, %d of 6 writes succeeded below the %q floor", names[st.to], ok, c.floor)
				case !st.fail && ok == 0:
					t.Errorf("after the server became %s, no write succeeded at the %q floor: %v", names[st.to], c.floor, last)
				case st.fail && !refusedForGood(last):
					// A connection below the floor fails as an
					// authentication failure: the same
					// configuration meets the same refusal however long a
					// caller waits.
					t.Errorf("server %s under a %q floor failed as %s, not as an authentication failure that is "+
						"never retried: %v", names[st.to], c.floor, verdict(last), last)
				case st.fail:
					t.Logf("server %s under a %q floor: %v", names[st.to], c.floor, last)
				}
			}
			if got := s.Transport().Mode; got != c.floor {
				t.Errorf("the store reports %q after the switches, want the floor %q", got, c.floor)
			}
		})
	}
}

// TestAServerThatStopsOfferingTLSIsRefusedForGood opens a store on each
// server through a proxy, where it reaches TLS, then points the proxy at a
// server that offers no TLS and closes every pooled connection, as a restart
// with TLS turned off would. Every new connection meets a greeting without
// TLS and fails rather than step down, and each operation, a read and a
// write, fails as the SQL driver design has a connection below the floor fail: an
// authentication failure, never retried, because the same configuration
// meets the same refusal however long a caller waits, and never ambiguous,
// because nothing was sent. When the server offers TLS again, the store works
// again.
func TestAServerThatStopsOfferingTLSIsRefusedForGood(t *testing.T) {
	plainAddr := os.Getenv("IQKVS_MYSQL_NOTLS_ADDR")
	each(t, func(t *testing.T, sv server, addr string) {
		if plainAddr == "" {
			t.Skip("set IQKVS_MYSQL_NOTLS_ADDR to a server that offers no TLS")
		}
		table := provision(t, addr, sv.flavour)
		proxy := sqlkvtest.NewSwitchProxy(t, addr)
		s, err := mysql.Open(testutil.CleanupContext(t), config(proxy.Addr(), sv.flavour, table))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = s.Close() }()
		floor := s.Transport().Mode
		if floor != mysql.TransportTLSVerified && floor != mysql.TransportTLSUnverified {
			t.Fatalf("Open reached %q; the test needs a server that offers TLS", floor)
		}

		proxy.Switch(plainAddr)
		for _, op := range []struct {
			name string
			run  func() error
		}{
			{"Get", func() error { _, _, err := s.Get(testutil.CleanupContext(t), "k"); return err }},
			{"Set", func() error { return s.Set(testutil.CleanupContext(t), "k", []byte("v")) }},
		} {
			// The first attempts may meet a connection the switch closed;
			// every later one dials.
			var last error
			for range 6 {
				if last = op.run(); last == nil {
					t.Fatalf("%s succeeded through a server that offers no TLS, below the %q floor", op.name, floor)
				}
			}
			if !refusedForGood(last) {
				t.Errorf("%s through a server that offers no TLS, below the %q floor, failed as %s, not as an "+
					"authentication failure that is never retried: %v", op.name, floor, verdict(last), last)
			}
		}

		proxy.Switch(addr)
		var last error
		for i := range 6 {
			if last = s.Set(testutil.CleanupContext(t), "k", []byte{byte(i)}); last == nil {
				return
			}
		}
		t.Errorf("no write succeeded once the server offered TLS again: %v", last)
	})
}

// refusedForGood reports whether err is how a connection below the pool's
// floor fails: an authentication failure, wrapping ErrInvalidArgument, of
// kind invalid, never retried and never ambiguous.
func refusedForGood(err error) bool {
	var oe *iqkvs.OpError
	ok := errors.As(err, &oe)
	return ok && errors.Is(err, iqkvs.ErrInvalidArgument) && oe.Kind == iqkvs.KindInvalid &&
		oe.Retry == iqkvs.RetryNever && !oe.Ambiguous && !iqkvs.IsRetryable(err)
}

// verdict is what an error tells a caller: its kind, its retry class and
// whether it is ambiguous.
func verdict(err error) string {
	var oe *iqkvs.OpError
	ok := errors.As(err, &oe)
	if !ok {
		return "no *iqkvs.OpError"
	}
	return fmt.Sprintf("kind=%v retry=%v ambiguous=%v", oe.Kind, oe.Retry, oe.Ambiguous)
}
