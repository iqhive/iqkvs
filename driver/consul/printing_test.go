package consul_test

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/driver/consul"
)

// TestNothingThisDriverBuildsPrintsTheToken holds the configuration and the
// store to carrying no ACL token through any way out of a program.
//
// Config had no printing method at all, so %v printed the Token field, and a
// Store keeps its configuration by value in an unexported field, which package
// fmt walks without asking it anything, so printing the store printed the
// token too; encoding/json and log/slog's JSON handler wrote the field as well.
//
// Every rendering is compared between two values that differ only in their
// token. That catches the token in any form a printer gives it, including the
// ones nobody thought to search for, and a plain search for the token's text
// rides along to say which way it leaked. A struct holding each value is
// rendered too, because a program keeps its configuration in a struct of its
// own and prints that.
func TestNothingThisDriverBuildsPrintsTheToken(t *testing.T) {
	const (
		token = "5f0e7c1a-9b2d-4e3f-8a6b-0c1d2e3f4a5b"
		other = "a-different-token-of-another-length"
	)
	configuration := func(token string) consul.Config {
		return consul.Config{
			Address:    "consul.example:8500",
			Token:      token,
			Prefix:     "app",
			Datacenter: "eu1",
			HTTPS:      true,
		}
	}
	agent := newFakeAgent(t)
	withToken := func(token string) func(*consul.Config) {
		return func(c *consul.Config) { c.Token = token }
	}
	oneStore, twoStore := agent.open(t, withToken(token)), agent.open(t, withToken(other))

	type holder struct {
		Name   string
		Config consul.Config
		Store  *consul.Store
	}
	for _, pair := range []struct {
		name     string
		one, two any
	}{
		{"the configuration", configuration(token), configuration(other)},
		{"a pointer to the configuration", new(configuration(token)), new(configuration(other))},
		{"the store", oneStore, twoStore},
		{
			"a struct holding the configuration and the store",
			holder{Name: "cache", Config: configuration(token), Store: oneStore},
			holder{Name: "cache", Config: configuration(other), Store: twoStore},
		},
	} {
		t.Run(pair.name, func(t *testing.T) {
			assertRendersNoSecret(t, pair.one, pair.two, token)
		})
	}

	// A store reached through somebody else's unexported field is one package
	// fmt will not ask anything, and a verb that does not suit a pointer makes
	// it walk the store from the top. Its renderings carry addresses, which
	// differ between two stores, so they are searched rather than compared.
	t.Run("the store inside another type's unexported field", func(t *testing.T) {
		type hidden struct{ store *consul.Store }
		for what, text := range renderingsOf(t, hidden{oneStore}) {
			if strings.Contains(text, token) {
				t.Errorf("%s carries the %d-byte credential in a rendering of %d bytes that is not printed here", what, len(token), len(text))
			}
		}
	})
}

// TestTheRenderingSaysWhatTheConfigurationIs holds the redaction to removing
// the token and nothing a reader of a startup log needs.
func TestTheRenderingSaysWhatTheConfigurationIs(t *testing.T) {
	cfg := consul.Config{Address: "consul.example:8500", Token: "tok", Datacenter: "eu1", HTTPS: true}
	rendered := cfg.String()
	for _, want := range []string{"consul.example:8500", "eu1", "HTTPS: true", "Token: ***"} {
		if !strings.Contains(rendered, want) {
			t.Errorf("the rendering does not say %q", want)
		}
	}
	if empty := (consul.Config{Address: "consul.example:8500"}).String(); !strings.Contains(empty, `Token: ""`) {
		t.Error("a configuration with no token does not say it has none, which is a fact a reader of a startup log needs")
	}
}

// TestTheEscapeHatchPrintsWithoutRacingItsConnections holds the client
// Store.Client returns to being printable under every verb while the
// connection the store opened waits in its pool.
//
// The driver report prints that client to show that it still carries the
// ACL token, and against a real agent the race detector failed it. The store
// handed the client library its HTTP transport as api.Config.Transport, which
// the client keeps by value, and package fmt, given a verb that does not suit a
// pointer, such as %s, reports the pointer by walking what it points at. That
// was the transport's locks and connection maps, which the goroutines serving
// the pooled connection write with nothing ordering those writes before the
// walk. A program that logs the client with %s does the same.
//
// What fails this test is the race detector, which make verify runs it under.
func TestTheEscapeHatchPrintsWithoutRacingItsConnections(t *testing.T) {
	for _, tc := range []struct {
		name            string
		readEnvironment bool
	}{
		{"FromTheConfigurationAlone", false},
		{"ReadingTheEnvironment", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clearConsulEnvironment(t)
			agent := newFakeAgent(t)
			store := agent.open(t, func(c *consul.Config) {
				c.Token = "escape-hatch-printing-token"
				c.ReadEnvironment = tc.readEnvironment
			})
			// Open's health check left a connection in the pool, and this
			// takes it out and puts it back, so that the pool has been
			// written from both sides before the client is printed.
			if err := store.Ping(t.Context()); err != nil {
				t.Fatalf("Ping: %v", err)
			}
			renderingsOf(t, store.Client())
		})
	}
}

// assertRendersNoSecret fails when any rendering of one differs from the same
// rendering of two, which differs from it only in its secret, or carries the
// secret's text. What fails is named and never quoted.
func assertRendersNoSecret(t *testing.T, one, two any, secret string) {
	t.Helper()
	first, second := renderingsOf(t, one), renderingsOf(t, two)
	for what, text := range first {
		if text != second[what] {
			t.Errorf("%s differs when only the credential differs, so it carries some of it; the renderings are %d and %d bytes and neither is printed here",
				what, len(text), len(second[what]))
		}
		if strings.Contains(text, secret) {
			t.Errorf("%s carries the %d-byte credential in a rendering of %d bytes that is not printed here", what, len(secret), len(text))
		}
	}
}

// renderingsOf is every text a program can get a value out of: each of package
// fmt's verbs, plain and with the plus and hash flags, both of log/slog's
// standard handlers and encoding/json.
func renderingsOf(tb testing.TB, value any) map[string]string {
	tb.Helper()
	out := map[string]string{}
	for _, verb := range []rune{'v', 'b', 'c', 'd', 'o', 'O', 'q', 'x', 'X', 'U', 'e', 'E', 'f', 'F', 'g', 'G', 's', 't'} {
		for _, flag := range []string{"", "+", "#"} {
			format := "%" + flag + string(verb)
			out[format] = fmt.Sprintf(format, value)
		}
	}
	var text, structured strings.Builder
	slog.New(slog.NewTextHandler(&text, &slog.HandlerOptions{ReplaceAttr: withoutTime})).Info("printed", "value", value)
	slog.New(slog.NewJSONHandler(&structured, &slog.HandlerOptions{ReplaceAttr: withoutTime})).Info("printed", "value", value)
	out["log/slog's text handler"] = text.String()
	out["log/slog's JSON handler"] = structured.String()
	encoded, err := json.Marshal(value)
	if err != nil {
		tb.Fatalf("encoding a value as JSON: %v", err)
	}
	out["encoding/json"] = string(encoded)
	return out
}

// withoutTime drops the record's time, so that two records can be compared.
func withoutTime(_ []string, a slog.Attr) slog.Attr {
	if a.Key == slog.TimeKey {
		return slog.Attr{}
	}
	return a
}
