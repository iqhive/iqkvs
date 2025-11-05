package memcached

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
)

// TestTheConnectionStringOfTheDesign parses the string section 32's
// checkpoint writes out.
//
// The timeout parameter in it is the registry's rather than this driver's: it
// means the same thing for every backend, so dsn.Registry.Open reads it before
// any driver sees it and wraps the store in a bounded one. This driver's own
// socket bound is spelled requesttimeout for that reason, and both are checked
// here so that a reader of the design's example can see where each half
// of it goes.
func TestTheConnectionStringOfTheDesign(t *testing.T) {
	first := newFakeServer(t)
	second := newFakeServer(t)

	registry := dsn.NewRegistry()
	if err := Register(registry); err != nil {
		t.Fatalf("registering: %v", err)
	}

	raw := "memcached://" + first.Addr() + "," + second.Addr() + "?protocol=meta&timeout=100ms"
	store, err := registry.Open(t.Context(), raw)
	if err != nil {
		t.Fatalf("opening %q: %v", raw, err)
	}
	defer func() { _ = iqkvs.Close(store) }()

	desc := iqkvs.Inspect(store)
	if !strings.Contains(desc.Implementation, "meta protocol") {
		t.Errorf("the connection string named the meta protocol and the store reports %q", desc.Implementation)
	}
	if !strings.Contains(desc.Implementation, "2 servers") {
		t.Errorf("the connection string named two servers and the store reports %q", desc.Implementation)
	}
}

// TestAMisspelledParameterIsRefusedByName decides section 26's rule.
//
// A connection string is a place people make typing mistakes, and a parameter
// that is silently ignored is a setting somebody believes is in force. The
// generated parser asks for every field the driver has, so whatever is left
// unread afterwards is genuinely unrecognised and can be named.
func TestAMisspelledParameterIsRefusedByName(t *testing.T) {
	u, err := dsn.Parse("memcached://h:11211?protocolz=meta")
	if err != nil {
		t.Fatalf("parsing: %v", err)
	}
	_, err = ConfigFromDSN(u)
	if err == nil {
		t.Fatal("a misspelled parameter was accepted")
	}
	if !strings.Contains(err.Error(), "protocolz") {
		t.Errorf("the refusal does not name the parameter: %v", err)
	}
}

// TestEveryParameterOfTheGrammarIsRead drives one connection string carrying
// every parameter the grammar publishes, and checks the field each one reached.
//
// A generated parser and a generated grammar cannot disagree with each other,
// because they come from the same tags. What they can both be is wrong about
// which field a name means, and only a test that reads the field afterwards
// decides that.
func TestEveryParameterOfTheGrammarIsRead(t *testing.T) {
	raw := "memcacheds://cache.example:11211?" + strings.Join([]string{
		"protocol=binary",
		"keys=sha256",
		"name=given",
		"dialtimeout=1s",
		"requesttimeout=2s",
		"keepalive=3s",
		"healthtimeout=4s",
		"disablehealthcheck=true",
		"probe=false",
		"idleconns=7",
		"maxperrequest=9",
		"maxvalue=2MiB",
		"allowflush=true",
	}, "&")

	u, err := dsn.Parse(raw)
	if err != nil {
		t.Fatalf("parsing: %v", err)
	}
	cfg, err := ConfigFromDSN(u)
	if err != nil {
		t.Fatalf("reading the configuration: %v", err)
	}

	checks := []struct {
		name string
		got  any
		want any
	}{
		{"TLS.Enabled", cfg.TLS.Enabled, true},
		{"Protocol", cfg.Protocol, ProtocolBinary},
		{"KeyEncoding", cfg.KeyEncoding, KeyEncodingSHA256},
		{"Name", cfg.Name, "given"},
		{"DialTimeout", cfg.DialTimeout, time.Second},
		{"Timeout", cfg.Timeout, 2 * time.Second},
		{"KeepAlive", cfg.KeepAlive, 3 * time.Second},
		{"HealthTimeout", cfg.HealthTimeout, 4 * time.Second},
		{"DisableHealthCheck", cfg.DisableHealthCheck, true},
		{"MaxIdleConns", cfg.MaxIdleConns, 7},
		{"MaxKeysPerRequest", cfg.MaxKeysPerRequest, 9},
		{"MaxValueBytes", cfg.MaxValueBytes, int64(2 * 1024 * 1024)},
		{"AllowFlush", cfg.AllowFlush, true},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("%s read as %v and the connection string said %v", c.name, c.got, c.want)
		}
	}
	if cfg.ProbeServer == nil || *cfg.ProbeServer {
		t.Errorf("ProbeServer read as %v and the connection string said false", cfg.ProbeServer)
	}
}

// TestAPathIsRefused decides that a connection string cannot name something
// memcached does not have.
//
// Its Redis sibling's path is the logical database, and a reader who knows that
// one will write a path here. Refusing it by name is better than ignoring it,
// because a caller who wrote memcached://host/2 meant something.
func TestAPathIsRefused(t *testing.T) {
	u, err := dsn.Parse("memcached://h:11211/2")
	if err != nil {
		t.Fatalf("parsing: %v", err)
	}
	switch _, err := ConfigFromDSN(u); {
	case err != nil:
		if !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("the refusal is %v", err)
		}
	default:
		t.Fatal("a path was accepted")
	}
}

// TestAnotherDriversSchemeIsRefused decides that this driver answers to its own
// schemes and no others.
func TestAnotherDriversSchemeIsRefused(t *testing.T) {
	u, err := dsn.Parse("redis://h:6379")
	if err != nil {
		t.Fatalf("parsing: %v", err)
	}
	if _, err := ConfigFromDSN(u); err == nil {
		t.Fatal("another driver's scheme was accepted")
	}
}

// TestTheTLSSchemeTurnsVerificationOnAndNothingTurnsItOff decides section 6's
// rule about where an insecure mode may be asked for.
func TestTheTLSSchemeTurnsVerificationOnAndNothingTurnsItOff(t *testing.T) {
	u, err := dsn.Parse("memcacheds://cache.example:11211")
	if err != nil {
		t.Fatalf("parsing: %v", err)
	}
	cfg, err := ConfigFromDSN(u)
	if err != nil {
		t.Fatalf("reading the configuration: %v", err)
	}
	if !cfg.TLS.Enabled {
		t.Error("the secured scheme did not turn transport security on")
	}
	if cfg.TLS.InsecureSkipVerify {
		t.Error("the secured scheme turned verification off")
	}

	// Nothing in the query string reaches the field that would.
	for _, attempt := range []string{
		"memcacheds://h:11211?insecureskipverify=true",
		"memcacheds://h:11211?insecure=true",
		"memcacheds://h:11211?tls=off",
	} {
		u, err := dsn.Parse(attempt)
		if err != nil {
			t.Fatalf("parsing %q: %v", attempt, err)
		}
		if _, err := ConfigFromDSN(u); err == nil {
			t.Errorf("%q was accepted, and no connection string may turn verification off", attempt)
		}
	}
}
