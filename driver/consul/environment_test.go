package consul_test

import (
	"bytes"
	"errors"
	"io"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/consul"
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
