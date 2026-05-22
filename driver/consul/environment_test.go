package consul_test

import (
	"bytes"
	"context"
	"encoding/pem"
	"errors"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/consul"
	"github.com/iqhive/iqkvs/dsn"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// consulEnvironment is every CONSUL_* variable that changes what a client
// built from the client library's default configuration sends, each set to
// something a test can see arrive.
func consulEnvironment(t *testing.T) {
	t.Helper()
	for name, value := range map[string]string{
		"CONSUL_HTTP_ADDR":       "consul.from-the-environment:8500",
		"CONSUL_HTTP_TOKEN":      "token-from-the-environment",
		"CONSUL_HTTP_TOKEN_FILE": filepath.Join(t.TempDir(), "there-is-no-such-file"),
		"CONSUL_HTTP_AUTH":       "operator:basic-auth-from-the-environment",
		"CONSUL_HTTP_SSL":        "true",
		"CONSUL_NAMESPACE":       "namespace-from-the-environment",
		"CONSUL_PARTITION":       "partition-from-the-environment",
	} {
		t.Setenv(name, value)
	}
}

// clearConsulEnvironment sets every CONSUL_* variable a test depends on to
// nothing, so that one in a developer's shell cannot change what it decides.
func clearConsulEnvironment(t *testing.T) {
	t.Helper()
	for _, name := range []string{
		"CONSUL_HTTP_ADDR", "CONSUL_HTTP_TOKEN", "CONSUL_HTTP_TOKEN_FILE", "CONSUL_HTTP_AUTH", "CONSUL_HTTP_SSL",
		"CONSUL_HTTP_SSL_VERIFY", "CONSUL_CACERT", "CONSUL_CAPATH", "CONSUL_CLIENT_CERT", "CONSUL_CLIENT_KEY",
		"CONSUL_TLS_SERVER_NAME", "CONSUL_NAMESPACE", "CONSUL_PARTITION",
	} {
		t.Setenv(name, "")
	}
}

// TestTheEnvironmentIsNotReadUnlessAskedFor decides section 2's rule for this
// driver: a store built from a Config is built from that Config alone.
//
// The store built its client from the client library's default configuration,
// which reads the environment, so a program that configured no token sent
// CONSUL_HTTP_TOKEN's, a CONSUL_HTTP_TOKEN_FILE that could not be read failed
// Open, CONSUL_HTTP_AUTH added basic authentication to every request,
// CONSUL_HTTP_SSL turned TLS on, and CONSUL_NAMESPACE and CONSUL_PARTITION
// moved the keys, none of it visible in the configuration. Every one of those
// is set here, and the store must open against a plain-HTTP agent on this
// machine and send none of them.
//
// It runs against an agent on a unix socket as well as one on a port, because
// the client library's constructor reads a unix:// address itself and built a
// client of its own for it, in place of the one the store handed it, so every
// request skipped the store's transport: the placeholder the store passes for
// an absent token reached the agent as a token, and so did the environment's
// namespace and partition.
func TestTheEnvironmentIsNotReadUnlessAskedFor(t *testing.T) {
	consulEnvironment(t)
	for _, reached := range []struct {
		name  string
		agent func(*testing.T) (*fakeAgent, consul.Config)
	}{
		{"OnAPort", func(t *testing.T) (*fakeAgent, consul.Config) {
			agent := newFakeAgent(t)
			return agent, consul.Config{Address: strings.TrimPrefix(agent.srv.URL, "http://")}
		}},
		{"OnAUnixSocket", func(t *testing.T) (*fakeAgent, consul.Config) {
			agent, address := unixAgent(t)
			// InsecurePlaintext, which the configuration this was found with
			// set, because nothing else opened a unix socket then. It changes
			// nothing a request carries; TestAUnixSocketIsThisMachine decides
			// that a socket no longer needs it.
			return agent, consul.Config{Address: address, InsecurePlaintext: true}
		}},
	} {
		t.Run(reached.name, func(t *testing.T) {
			agent, cfg := reached.agent(t)
			sendsOnlyTheConfiguration(t, agent, cfg)
		})
	}
}

// sendsOnlyTheConfiguration opens stores over cfg, with no token and with one
// of their own, in an environment that names every CONSUL_* setting, and fails
// for any request the agent saw that carried one the configuration does not
// name.
func sendsOnlyTheConfiguration(t *testing.T, agent *fakeAgent, cfg consul.Config) {
	t.Helper()
	for name, token := range map[string]string{"NoToken": "", "ATokenOfItsOwn": "token-from-the-config"} {
		t.Run(name, func(t *testing.T) {
			agent.set(nil)
			cfg := cfg
			cfg.Token, cfg.Prefix = token, "app"
			store, err := consul.Open(t.Context(), cfg)
			if err != nil {
				t.Fatalf("a store configured for an agent on this machine was refused because of the environment: %v", err)
			}
			// A write as well as Open's own request, because a write goes
			// through the key-value API's own options. The fake agent refuses
			// it, which is not what is being decided.
			_ = store.Set(t.Context(), "k", []byte("v"))
			_ = store.Close()

			seen := agent.seen()
			if len(seen) == 0 {
				t.Fatal("the agent saw no request, so there is nothing to decide")
			}
			for i, r := range seen {
				if got := r.Header.Get("X-Consul-Token"); got != token {
					t.Errorf("request %d carried an ACL token of %d bytes, not the %d-byte one the configuration names", i, len(got), len(token))
				}
				if _, _, ok := r.BasicAuth(); ok {
					t.Errorf("request %d carried basic authentication the configuration does not name", i)
				}
				for _, param := range []string{"ns", "partition"} {
					if r.URL.Query().Has(param) {
						t.Errorf("request %d named a %s the configuration does not name", i, param)
					}
				}
			}
		})
	}
}

// TestReadEnvironmentIsTheOptIn decides that a program which wants the
// environment's configuration asks for it by name, and gets what it asked for.
func TestReadEnvironmentIsTheOptIn(t *testing.T) {
	clearConsulEnvironment(t)
	t.Setenv("CONSUL_HTTP_TOKEN", "token-from-the-environment")
	t.Setenv("CONSUL_HTTP_AUTH", "operator:basic-auth-from-the-environment")
	agent := newFakeAgent(t)
	address := strings.TrimPrefix(agent.srv.URL, "http://")

	var logged bytes.Buffer
	store, err := consul.Open(t.Context(), consul.Config{
		Address: address, ReadEnvironment: true, Logger: slog.New(slog.NewTextHandler(&logged, nil)),
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	rendered := store.String()
	_ = store.Close()

	seen := agent.seen()
	if len(seen) == 0 {
		t.Fatal("the agent saw no request")
	}
	last := seen[len(seen)-1]
	if last.Header.Get("X-Consul-Token") != "token-from-the-environment" {
		t.Error("with ReadEnvironment the store did not send the token CONSUL_HTTP_TOKEN holds")
	}
	if user, _, ok := last.BasicAuth(); !ok || user != "operator" {
		t.Error("with ReadEnvironment the store did not send the basic authentication CONSUL_HTTP_AUTH holds")
	}
	for _, want := range []string{"read_environment=true", "acl_token=environment", "http_auth_from_environment=true"} {
		if !strings.Contains(logged.String(), want) {
			t.Errorf("the startup record does not say %s", want)
		}
	}
	for _, secret := range []string{"token-from-the-environment", "basic-auth-from-the-environment"} {
		if strings.Contains(logged.String(), secret) || strings.Contains(rendered, secret) {
			t.Error("the startup record or the store's rendering carries a credential from the environment")
		}
	}
	if !strings.Contains(rendered, "ReadEnvironment: true") {
		t.Error("the store's rendering does not say it read the environment")
	}

	// The environment still cannot turn verification off, which is the one
	// thing the store never accepted from it.
	t.Setenv("CONSUL_HTTP_SSL_VERIFY", "false")
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`"127.0.0.1:8300"`))
	}))
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.StartTLS()
	t.Cleanup(srv.Close)
	if store, err := consul.Open(t.Context(), consul.Config{
		Address: strings.TrimPrefix(srv.URL, "https://"), HTTPS: true, ReadEnvironment: true,
	}); err == nil {
		_ = store.Close()
		t.Error("with ReadEnvironment, CONSUL_HTTP_SSL_VERIFY=false turned verification off")
	}
}

// TestTheStartupRecordSaysTheEnvironmentWasNotRead decides that the record of a
// store built from its Config alone says so.
func TestTheStartupRecordSaysTheEnvironmentWasNotRead(t *testing.T) {
	consulEnvironment(t)
	t.Setenv("CONSUL_HTTP_SSL", "")
	agent := newFakeAgent(t)
	var logged bytes.Buffer
	store, err := consul.Open(t.Context(), consul.Config{
		Address: strings.TrimPrefix(agent.srv.URL, "http://"), Logger: slog.New(slog.NewTextHandler(&logged, nil)),
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	_ = store.Close()
	for _, want := range []string{"read_environment=false", "acl_token=none", "http_auth_from_environment=false"} {
		if !strings.Contains(logged.String(), want) {
			t.Errorf("the startup record does not say %s", want)
		}
	}
}

// TestALentClientTakesNoTransportConfiguration holds Validate to refusing the
// fields that describe a client the store builds beside a client it borrows,
// because the store would read none of them.
func TestALentClientTakesNoTransportConfiguration(t *testing.T) {
	clearConsulEnvironment(t)
	agent := newFakeAgent(t)
	lent := agent.open(t).Client()
	for name, cfg := range map[string]consul.Config{
		"TLS":             {Client: lent, TLS: consul.TLS{Enabled: true}},
		"ReadEnvironment": {Client: lent, ReadEnvironment: true},
	} {
		if err := cfg.Validate(); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s beside a lent client returned %v", name, err)
		}
	}
}

// TestPlainHTTPIsLocalOrAskedFor holds a store that builds its own client to
// one rule: plain HTTP reaches an agent on this machine, or the configuration
// says in a field named for what it costs that it may reach another.
//
// HTTPS was off by default and nothing refused an agent on another machine
// over plain HTTP, so the ACL token, which travels in a header, and every key
// and value crossed the network in cleartext. A Consul agent on the same host
// is how Consul is meant to be reached, and it is on 127.0.0.1:8500, so that
// stays accepted with nothing said.
func TestPlainHTTPIsLocalOrAskedFor(t *testing.T) {
	// The environment can turn TLS on for a client the store builds, and the
	// rule reads the scheme the client will really use, so a test of the rule
	// starts from an environment that says nothing.
	for _, name := range []string{"CONSUL_HTTP_SSL", "CONSUL_HTTP_TOKEN", "CONSUL_HTTP_TOKEN_FILE", "CONSUL_HTTP_AUTH"} {
		t.Setenv(name, "")
	}

	for _, address := range []string{"consul.internal:8500", "10.0.0.7:8500", "consul:8500"} {
		store, err := consul.Open(t.Context(), consul.Config{Address: address, Token: "a-token"})
		if err == nil {
			_ = store.Close()
			t.Errorf("%s over plain HTTP was opened", address)
			continue
		}
		if !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s over plain HTTP was refused with %v, not as a configuration that cannot be used", address, err)
		}
	}

	u, err := dsn.Parse("consul://:a-token@consul.internal:8500/app")
	if err != nil {
		t.Fatal(err)
	}
	switch store, err := consul.OpenDSN(t.Context(), u); {
	case err == nil:
		_ = iqkvs.Close(store)
		t.Error("a connection string naming an agent on another machine over plain HTTP opened a store")
	case !errors.Is(err, iqkvs.ErrInvalidArgument):
		t.Errorf("a connection string naming an agent on another machine over plain HTTP returned %v", err)
	}

	// An agent on this machine is reached over plain HTTP as it always was.
	agent := newFakeAgent(t)
	port := agent.srv.Listener.Addr().(*net.TCPAddr).Port
	for _, address := range []string{"127.0.0.1:" + strconv.Itoa(port), "localhost:" + strconv.Itoa(port)} {
		store, err := consul.Open(t.Context(), consul.Config{Address: address})
		if err != nil {
			t.Errorf("an agent on this machine at %s was refused: %v", address, err)
			continue
		}
		_ = store.Close()
	}
}

// TestTLSFromTheEnvironmentCountsOnlyWhenTheEnvironmentIsRead decides that the
// rule reads the scheme the client will really use. CONSUL_HTTP_SSL=true turns
// TLS on for a client built with ReadEnvironment, so an agent on another
// machine reached that way is not refused as plaintext, and fails here only
// because nothing answers; for a client built from its Config alone the
// variable changes nothing, and the same agent is refused before anything is
// dialled.
func TestTLSFromTheEnvironmentCountsOnlyWhenTheEnvironmentIsRead(t *testing.T) {
	t.Setenv("CONSUL_HTTP_SSL", "true")

	if _, err := consul.Open(t.Context(), consul.Config{Address: "192.0.2.1:8501"}); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("an agent on another machine over plain HTTP, with CONSUL_HTTP_SSL unread, returned %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	store, err := consul.Open(ctx, consul.Config{Address: "192.0.2.1:8501", ReadEnvironment: true})
	if err == nil {
		_ = store.Close()
		t.Fatal("a store opened against an address nothing answers at")
	}
	if errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("an agent reached over TLS the environment turned on was refused as plaintext: %v", err)
	}
}

// TestTheStartupRecordSaysHowTheAgentIsReached decides that the record Open
// writes says whether the connection is plaintext, whether plaintext to
// another machine was permitted, and where the ACL token came from, which with
// ReadEnvironment is the one thing the environment decides that a reader of
// the configuration cannot see.
func TestTheStartupRecordSaysHowTheAgentIsReached(t *testing.T) {
	for _, name := range []string{"CONSUL_HTTP_SSL", "CONSUL_HTTP_TOKEN", "CONSUL_HTTP_TOKEN_FILE", "CONSUL_HTTP_AUTH"} {
		t.Setenv(name, "")
	}
	agent := newFakeAgent(t)

	open := func(t *testing.T, cfg consul.Config) string {
		t.Helper()
		var logged bytes.Buffer
		cfg.Logger = slog.New(slog.NewTextHandler(&logged, nil))
		store, err := consul.Open(t.Context(), cfg)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		_ = store.Close()
		return logged.String()
	}
	address := strings.TrimPrefix(agent.srv.URL, "http://")

	t.Run("ATokenFromTheConfiguration", func(t *testing.T) {
		record := open(t, consul.Config{Address: address, Token: "from-config"})
		for _, want := range []string{"https=false", "insecure_plaintext=false", "acl_token=config", "http_auth_from_environment=false"} {
			if !strings.Contains(record, want) {
				t.Errorf("the startup record does not say %s", want)
			}
		}
		if strings.Contains(record, "from-config") {
			t.Error("the startup record carries the token")
		}
	})

	t.Run("ATokenAndBasicAuthFromAnEnvironmentItReads", func(t *testing.T) {
		t.Setenv("CONSUL_HTTP_TOKEN", "from-environment")
		t.Setenv("CONSUL_HTTP_AUTH", "operator:basic-auth-password")
		record := open(t, consul.Config{Address: address, ReadEnvironment: true})
		for _, want := range []string{"acl_token=environment", "http_auth_from_environment=true"} {
			if !strings.Contains(record, want) {
				t.Errorf("the startup record does not say %s", want)
			}
		}
		for _, secret := range []string{"from-environment", "basic-auth-password"} {
			if strings.Contains(record, secret) {
				t.Error("the startup record carries a credential from the environment")
			}
		}
		// The environment's token really is what the store sends, which is why
		// the record has to say where it came from.
		seen := agent.seen()
		if len(seen) == 0 || seen[len(seen)-1].Header.Get("X-Consul-Token") != "from-environment" {
			t.Error("the store did not send the token CONSUL_HTTP_TOKEN holds, so this test is not reading what it thinks")
		}
	})

	t.Run("PlaintextToAnotherMachineByPermission", func(t *testing.T) {
		ip := nonLoopbackAddress(t)
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`"127.0.0.1:8300"`))
		}))
		listener, err := net.Listen("tcp", net.JoinHostPort(ip.String(), "0"))
		if err != nil {
			t.Skipf("this machine will not listen on its own non-loopback address: %v", err)
		}
		srv.Listener = listener
		srv.Start()
		t.Cleanup(srv.Close)

		remote := listener.Addr().String()
		if _, err := consul.Open(t.Context(), consul.Config{Address: remote}); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Fatalf("plain HTTP to %s, which is not a loopback address, returned %v", remote, err)
		}
		record := open(t, consul.Config{Address: remote, InsecurePlaintext: true})
		if !strings.Contains(record, "insecure_plaintext=true") {
			t.Error("the startup record does not say plaintext to another machine was permitted")
		}
	})
}

// nonLoopbackAddress returns an address of this machine that is not on its
// loopback interface, or skips when it has none, which a sandbox may not.
func nonLoopbackAddress(t *testing.T) net.IP {
	t.Helper()
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		t.Skipf("listing this machine's addresses: %v", err)
	}
	for _, addr := range addrs {
		if ipnet, ok := addr.(*net.IPNet); ok && !ipnet.IP.IsLoopback() && ipnet.IP.To4() != nil {
			return ipnet.IP
		}
	}
	t.Skip("this machine has no non-loopback IPv4 address to listen on")
	return nil
}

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
