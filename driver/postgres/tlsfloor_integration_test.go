package postgres_test

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/postgres"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// TestTheTLSFloorHoldsUnderALivePool opens a store through a proxy in front
// of one server, then replaces the server behind the proxy, as a restart
// with other TLS settings would, and closes every pooled connection: the
// pool's new connections must reach the transport Open reached or fail,
// never step down, and may reach better. Each server has the table, so a
// connection that stepped down would succeed.
func TestTheTLSFloorHoldsUnderALivePool(t *testing.T) {
	caAddr, caRoot := os.Getenv("IQKVS_POSTGRES_TLS_CA_ADDR"), os.Getenv("IQKVS_POSTGRES_TLS_CA_ROOT")
	selfAddr, plainAddr := os.Getenv("IQKVS_POSTGRES_TLS_SELF_ADDR"), os.Getenv("IQKVS_POSTGRES15_ADDR")
	if os.Getenv("IQKVS_IT") == "" || caAddr == "" || caRoot == "" || selfAddr == "" || plainAddr == "" {
		t.Skip("set IQKVS_IT=1, IQKVS_POSTGRES_TLS_CA_ADDR and _ROOT, IQKVS_POSTGRES_TLS_SELF_ADDR and IQKVS_POSTGRES15_ADDR")
	}
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	table := "t" + hex.EncodeToString(b)
	for _, addr := range []string{caAddr, selfAddr, plainAddr} {
		provisionTable(t, rawPool(t, addr), table)
	}
	type step struct {
		to   string
		fail bool
	}
	for _, c := range []struct {
		name, from, sslmode string
		floor               postgres.TransportMode
		then                []step
	}{
		{
			"verified/prefer", caAddr, "", postgres.TransportTLSVerified,
			[]step{{selfAddr, true}, {plainAddr, true}, {caAddr, false}},
		},
		{
			"verified/verify-full", caAddr, "verify-full", postgres.TransportTLSVerified,
			[]step{{selfAddr, true}, {plainAddr, true}, {caAddr, false}},
		},
		{
			"unverified/prefer", selfAddr, "", postgres.TransportTLSUnverified,
			[]step{{plainAddr, true}, {caAddr, false}, {selfAddr, false}},
		},
		{
			"plaintext/prefer", plainAddr, "", postgres.TransportPlaintext,
			[]step{{caAddr, false}, {selfAddr, false}},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			proxy := sqlkvtest.NewSwitchProxy(t, c.from)
			cfg := config(proxy.Addr(), table)
			cfg.SSLMode = c.sslmode
			cfg.TLS = driverutil.TLS{RootCAFile: caRoot}
			s, err := postgres.Open(testutil.CleanupContext(t), cfg)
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
