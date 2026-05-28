package nats_test

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/driver/nats"
)

// TestNothingThisDriverBuildsPrintsACredential holds the configuration and the
// store to carrying no credential through any way out of a program.
//
// Config had no printing method at all, so %v printed its Password field, and
// the server list is where the client library also takes a credential, as
// nats://user:password@host or as nats://token@host, so it printed those too; a
// Store keeps its configuration by value in an unexported field, which package
// fmt walks without asking it anything, and encoding/json and log/slog's JSON
// handler wrote every exported field.
//
// Every rendering is compared between two values that differ only in their
// credentials, which catches a credential in any form a printer gives it, and a
// plain search for each credential's text rides along to say which way it
// leaked. A struct holding each value is rendered too, because a program keeps
// its configuration in a struct of its own and prints that.
func TestNothingThisDriverBuildsPrintsACredential(t *testing.T) {
	const (
		password = "nats-password-4c1e"
		token    = "nats-token-9a7f2b"
		other    = "a-different-credential-of-another-length"
	)
	configuration := func(password, token string) nats.Config {
		return nats.Config{
			Servers: []string{
				"nats-0.example:4222",
				"nats://svc:" + password + "@nats-1.example:4222",
				"tls://" + token + "@nats-2.example:4222",
				token + "@nats-3.example:4222",
			},
			Bucket:   "config",
			Username: "svc",
			Password: password,
			// Key material is rendered as its length, which is not a secret,
			// so it is padded to one length whatever credential it holds.
			TLS: nats.TLS{Enabled: true, ServerName: "nats.example", ClientKeyPEM: fmt.Appendf(nil, "%-64s", password)},
		}
	}

	e := server_(t)
	bucket := e.bucket(t)
	store := func(password string) *nats.Store {
		cfg := e.config(bucket)
		cfg.Username, cfg.Password = "svc", password
		s, err := nats.Open(context.Background(), cfg)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	lent := func(password string) nats.Config {
		cfg := configuration(password, password)
		cfg.Conn = e.conn
		return cfg
	}
	oneStore, twoStore := store(password), store(other)

	type holder struct {
		Name   string
		Config nats.Config
		Store  *nats.Store
	}
	for _, pair := range []struct {
		name     string
		one, two any
	}{
		{"the configuration", configuration(password, token), configuration(other, other)},
		{"a pointer to the configuration", new(configuration(password, token)), new(configuration(other, other))},
		{"a configuration lending a connection", lent(password), lent(other)},
		{
			"a configuration authenticating by token",
			nats.Config{Servers: []string{"nats-0.example:4222"}, Bucket: "config", Token: token},
			nats.Config{Servers: []string{"nats-0.example:4222"}, Bucket: "config", Token: other},
		},
		{"the store", oneStore, twoStore},
		{
			"a struct holding the configuration and the store",
			holder{Name: "config", Config: configuration(password, token), Store: oneStore},
			holder{Name: "config", Config: configuration(other, other), Store: twoStore},
		},
	} {
		t.Run(pair.name, func(t *testing.T) {
			assertRendersNoSecret(t, pair.one, pair.two, password, token)
		})
	}

	// A store reached through somebody else's unexported field is one package
	// fmt will not ask anything, and a verb that does not suit a pointer makes
	// it walk the store from the top. Its renderings carry addresses, which
	// differ between two stores, so they are searched rather than compared.
	t.Run("the store inside another type's unexported field", func(t *testing.T) {
		type hidden struct{ store *nats.Store }
		for what, text := range renderingsOf(t, hidden{oneStore}) {
			if strings.Contains(text, password) {
				t.Errorf("%s carries the %d-byte password in a rendering of %d bytes that is not printed here", what, len(password), len(text))
			}
		}
	})
}

// TestTheRenderingSaysWhatTheConfigurationIs holds the redaction to removing
// the credentials and nothing a reader of a startup log needs: which servers,
// which user, which bucket, and that a connection was lent.
func TestTheRenderingSaysWhatTheConfigurationIs(t *testing.T) {
	cfg := nats.Config{
		Servers:  []string{"nats-0.example:4222", "nats://svc:pw@nats-1.example:4222", "tls://tok@nats-2.example:4222"},
		Bucket:   "config",
		Username: "svc",
		Password: "pw",
	}
	rendered := cfg.String()
	for _, want := range []string{
		`"nats-0.example:4222"`, `"nats://svc:***@nats-1.example:4222"`, `"tls://***@nats-2.example:4222"`,
		`Bucket: "config"`, `Username: "svc"`, `Password: ***`, `Conn: nil`,
	} {
		if !strings.Contains(rendered, want) {
			t.Errorf("the rendering does not say %s", want)
		}
	}

	cfg.Conn = server_(t).conn
	if rendered := cfg.String(); !strings.Contains(rendered, "Conn: <*nats.Conn>") {
		t.Error("a configuration lending a connection does not say that it does")
	}
}

// assertRendersNoSecret fails when any rendering of one differs from the same
// rendering of two, which differs from it only in its credentials, or carries a
// credential's text. What fails is named and never quoted.
func assertRendersNoSecret(t *testing.T, one, two any, secrets ...string) {
	t.Helper()
	first, second := renderingsOf(t, one), renderingsOf(t, two)
	for what, text := range first {
		if text != second[what] {
			t.Errorf("%s differs when only the credentials differ, so it carries some of them; the renderings are %d and %d bytes and neither is printed here",
				what, len(text), len(second[what]))
		}
		for i, secret := range secrets {
			if strings.Contains(text, secret) {
				t.Errorf("%s carries credential %d, of %d bytes, in a rendering of %d bytes that is not printed here", what, i, len(secret), len(text))
			}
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
	switch encoded, err := json.Marshal(value); {
	case err != nil:
		// A value the encoder refuses writes nothing, which is not a leak, and
		// the refusal is recorded so that the two values still compare.
		out["encoding/json"] = "refused: " + err.Error()
	default:
		out["encoding/json"] = string(encoded)
	}
	return out
}

// withoutTime drops the record's time, so that two records can be compared.
func withoutTime(_ []string, a slog.Attr) slog.Attr {
	if a.Key == slog.TimeKey {
		return slog.Attr{}
	}
	return a
}
