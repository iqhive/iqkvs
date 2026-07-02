package consul_test

import (
	"encoding/pem"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/consul"
)

// TestTheEnvironmentCannotTurnVerificationOff: the Consul client library's
// default configuration reads CONSUL_HTTP_SSL_VERIFY, and false there turned
// certificate verification off for a store that said nothing about it. An
// agent whose certificate nobody vouches for is refused whatever the
// environment says, and before a request reaches it.
func TestTheEnvironmentCannotTurnVerificationOff(t *testing.T) {
	t.Setenv("CONSUL_HTTP_SSL_VERIFY", "false")

	var requests atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_, _ = w.Write([]byte(`"127.0.0.1:8300"`))
	}))
	// The refused handshake is the expected outcome, not news for the log.
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.StartTLS()
	t.Cleanup(srv.Close)

	store, err := consul.Open(t.Context(), consul.Config{
		Address: strings.TrimPrefix(srv.URL, "https://"),
		HTTPS:   true,
	})
	if err == nil {
		_ = store.Close()
		t.Fatal("an agent with an unverifiable certificate was accepted because the environment said not to verify")
	}
	if n := requests.Load(); n != 0 {
		t.Errorf("%d request(s) reached an agent whose certificate could not be verified", n)
	}
}

// TestConfigTLSConfiguresTheConnection decides that the TLS configuration a
// store needs without the environment is in its Config: a private authority
// the agent's certificate is verified against, HTTPS or TLS.Enabled to turn it
// on, and InsecureSkipVerify as the one named way to turn verification off.
//
// Before ReadEnvironment, a private authority could come only from
// CONSUL_CACERT, which a store built from its Config alone no longer reads, so
// this is what keeps such a deployment reachable.
func TestConfigTLSConfiguresTheConnection(t *testing.T) {
	clearConsulEnvironment(t)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`"127.0.0.1:8300"`))
	}))
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.StartTLS()
	t.Cleanup(srv.Close)
	address := strings.TrimPrefix(srv.URL, "https://")
	authority := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})

	for name, tc := range map[string]struct {
		cfg   consul.Config
		opens bool
	}{
		"HTTPSAloneRefusesAnAuthorityNobodyNamed": {consul.Config{Address: address, HTTPS: true}, false},
		"HTTPSWithTheAuthority":                   {consul.Config{Address: address, HTTPS: true, TLS: consul.TLS{RootCAPEM: authority}}, true},
		"TLSEnabledWithTheAuthority":              {consul.Config{Address: address, TLS: consul.TLS{Enabled: true, RootCAPEM: authority}}, true},
		"InsecureSkipVerifyIsTheOneOptOut":        {consul.Config{Address: address, HTTPS: true, TLS: consul.TLS{InsecureSkipVerify: true}}, true},
	} {
		t.Run(name, func(t *testing.T) {
			store, err := consul.Open(t.Context(), tc.cfg)
			switch {
			case tc.opens && err != nil:
				t.Fatalf("Open: %v", err)
			case !tc.opens && err == nil:
				_ = store.Close()
				t.Fatal("a store opened against an agent whose certificate nothing vouches for")
			}
			if store != nil {
				_ = store.Close()
			}
		})
	}

	// Material with transport security off describes a connection that is
	// plaintext, which is refused rather than ignored.
	err := consul.Config{Address: "127.0.0.1:8500", TLS: consul.TLS{RootCAPEM: authority}}.Validate()
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("an authority with neither HTTPS nor TLS.Enabled returned %v", err)
	}
}
