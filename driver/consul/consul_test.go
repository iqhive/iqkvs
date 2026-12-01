package consul_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/consul/api"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/consul"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
)

// addrVar names the agent make integration exports from the compose file.
const addrVar = "IQKVS_CONSUL_ADDR"

var prefixes atomic.Int64

func agent(t testing.TB) string {
	t.Helper()
	addr := os.Getenv(addrVar)
	if os.Getenv("IQKVS_IT") == "" || addr == "" {
		t.Skipf("set IQKVS_IT=1 and %s to an agent's address to run against it", addrVar)
	}
	return addr
}

// open returns a store under a prefix of its own, cleared when the test ends.
func open(t testing.TB) *consul.Store {
	t.Helper()
	s, err := consul.Open(context.Background(), consul.Config{
		Address:    agent(t),
		Prefix:     fmt.Sprintf("iqkvs-test/%d/%d", os.Getpid(), prefixes.Add(1)),
		Consistent: true,
		WatchWait:  2 * time.Second,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		_ = s.Clear(context.Background())
		_ = s.Close()
	})
	return s
}

func TestConformance(t *testing.T) {
	agent(t)
	kvtest.Conformance(t, func(t testing.TB) iqkvs.Store { return open(t) })
}

func TestConformanceNested(t *testing.T) {
	agent(t)
	for name, wrap := range map[string]func(iqkvs.Store) iqkvs.Store{
		"Prefix": func(s iqkvs.Store) iqkvs.Store {
			return namespace.Prefix(s, "nested", namespace.Options{Separator: "/"})
		},
		"Emulate": func(s iqkvs.Store) iqkvs.Store { return emulate.Wrap(s) },
		"PrefixAndEmulate": func(s iqkvs.Store) iqkvs.Store {
			return emulate.Wrap(namespace.Prefix(s, "nested", namespace.Options{Separator: "/"}))
		},
		"Faulty": func(s iqkvs.Store) iqkvs.Store { return kvtest.NewFaulty(s, kvtest.FaultConfig{Seed: 1}) },
	} {
		t.Run(name, func(t *testing.T) {
			kvtest.Conformance(t, func(t testing.TB) iqkvs.Store { return wrap(open(t)) })
		})
	}
}

func TestMappingDocumentMatchesTheStore(t *testing.T) {
	m := kvtest.CheckMapping(t, open(t), "MAPPING.md")
	if m.Tier != kvtest.Tier2 {
		t.Errorf("the document claims %v and this driver is Tier 2", m.Tier)
	}
}

// A store with no prefix has the agent's whole key-value store as its scope,
// and does not offer to clear it.
func TestAnUnscopedStoreDoesNotClear(t *testing.T) {
	s, err := consul.Open(t.Context(), consul.Config{Address: agent(t)})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.Descriptor().Capabilities.Has(iqkvs.CapClear) {
		t.Error("an unscoped store claims Clear")
	}
	if err := s.Clear(t.Context()); !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Errorf("Clear on an unscoped store returned %v", err)
	}
	if _, ok := iqkvs.FeaturesOf(s).Clearer(); ok {
		t.Error("an unscoped store offers a Clearer")
	}
}

// A key a URL path would change is refused before any request: a store that
// can reach nothing proves it.
func TestKeyRulesAreEnforcedBeforeAnyIO(t *testing.T) {
	s, err := consul.Open(t.Context(), consul.Config{Address: agent(t), Prefix: "never-written"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, key := range []string{"", "/lead", "trail/", "a//b", "a/./b", "a/../b", "..", "\xff"} {
		if err := s.Set(context.WithoutCancel(ctx), key, []byte("v")); !errors.Is(err, iqkvs.ErrInvalidKey) {
			t.Errorf("Set(%q) returned %v, want ErrInvalidKey", key, err)
		}
	}
}

func TestConnectionStrings(t *testing.T) {
	u, err := dsn.Parse("consul://:secret@agent.example:8500/app/cache?consistent=true&dc=eu1")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := consul.ConfigFromDSN(u)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Address != "agent.example:8500" || cfg.Token != "secret" || cfg.Datacenter != "eu1" || !cfg.Consistent {
		t.Errorf("the string read as address %q, dc %q, consistent %v", cfg.Address, cfg.Datacenter, cfg.Consistent)
	}
	if err := cfg.Validate(); err != nil {
		t.Errorf("a valid configuration was refused: %v", err)
	}
	for _, bad := range []string{"consul:///app", "consul://agent/app", "consul://agent:8500/a//b"} {
		u, perr := dsn.Parse(bad)
		if perr != nil {
			continue
		}
		c, err := consul.ConfigFromDSN(u)
		if err == nil {
			err = c.Validate()
		}
		if !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s returned %v", bad, err)
		}
	}
}

// A client the caller lent keeps its connections when the store is closed:
// Close closes none of them, so the caller's next request reuses the one the
// store's last request left in the pool rather than dialling another. Notes
// G's borrowed-client check asks only whether the client still works, which a
// client whose idle connections were closed still does.
func TestCloseLeavesALentClientsConnections(t *testing.T) {
	ac := api.DefaultConfig()
	ac.Address = agent(t)
	var dials atomic.Int64
	dial := ac.Transport.DialContext
	ac.Transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		dials.Add(1)
		return dial(ctx, network, address)
	}
	c, err := api.NewClient(ac)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(ac.Transport.CloseIdleConnections)
	prefix := fmt.Sprintf("iqkvs-test/%d/%d", os.Getpid(), prefixes.Add(1))
	s, err := consul.Open(t.Context(), consul.Config{Client: c, Prefix: prefix})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _, _ = c.KV().DeleteTree(prefix+"/", nil) })

	if err := s.Set(t.Context(), "k", []byte("v")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	before := dials.Load()
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := c.Status().Leader(); err != nil {
		t.Fatalf("the lent client failed after Close: %v", err)
	}
	if n := dials.Load() - before; n != 0 {
		t.Errorf("Close closed the lent client's idle connections: its next request dialled %d", n)
	}
}
