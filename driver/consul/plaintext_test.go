package consul_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/consul"
	"github.com/iqhive/iqkvs/dsn"
)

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
