package firestore_test

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"google.golang.org/api/option"

	"github.com/iqhive/iqkvs/driver/firestore"
)

// The credentials the printing checks look for, and one of another length.
const (
	printedAPIKey = "AIzaSy-firestore-api-key-5e2a"
	printedOther  = "a-different-credential-of-another-length"
)

// secretConfiguration is a configuration whose client options carry a
// credential, in the two forms a caller hands one over.
func secretConfiguration(secret string) firestore.Config {
	return firestore.Config{
		ProjectID: "my-project", DatabaseID: "orders-db", Collection: "sessions",
		ClientOptions: []option.ClientOption{
			option.WithAPIKey(secret),
			option.WithAuthCredentialsJSON(option.ServiceAccount, []byte(`{"type":"service_account","private_key":"`+secret+`"}`)),
		},
	}
}

// TestTheConfigurationPrintsNoCredential holds the configuration to carrying
// no credential through any way out of a program. It needs no backend.
//
// Every rendering is compared between two values that differ only in their
// credentials, which catches a credential in any form a printer gives it, and
// a plain search for each credential's text rides along to say which way it
// leaked. A struct holding the configuration is rendered too, because a
// program keeps its configuration in a struct of its own and prints that.
func TestTheConfigurationPrintsNoCredential(t *testing.T) {
	type holder struct {
		Name   string
		Config firestore.Config
	}
	for _, pair := range []struct {
		name     string
		one, two any
	}{
		{"the configuration", secretConfiguration(printedAPIKey), secretConfiguration(printedOther)},
		{"a pointer to the configuration", new(secretConfiguration(printedAPIKey)), new(secretConfiguration(printedOther))},
		{
			"a struct holding the configuration",
			holder{Name: "cache", Config: secretConfiguration(printedAPIKey)},
			holder{Name: "cache", Config: secretConfiguration(printedOther)},
		},
	} {
		t.Run(pair.name, func(t *testing.T) {
			assertRendersNoSecret(t, pair.one, pair.two, printedAPIKey)
		})
	}
}

// TestTheStorePrintsNoCredential holds a live store to the same, including a
// store reached through somebody else's unexported field.
func TestTheStorePrintsNoCredential(t *testing.T) {
	emulator(t)
	collection := newCollection()
	store := func(secret string) *firestore.Store {
		cfg := config(t)
		cfg.Collection = collection
		cfg.ClientOptions = []option.ClientOption{option.WithAPIKey(secret)}
		s, err := firestore.Open(context.Background(), cfg)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	oneStore, twoStore := store(printedAPIKey), store(printedOther)

	type holder struct {
		Name   string
		Config firestore.Config
		Store  *firestore.Store
	}
	for _, pair := range []struct {
		name     string
		one, two any
	}{
		{"the store", oneStore, twoStore},
		{
			"a struct holding the configuration and the store",
			holder{Name: "cache", Config: secretConfiguration(printedAPIKey), Store: oneStore},
			holder{Name: "cache", Config: secretConfiguration(printedOther), Store: twoStore},
		},
	} {
		t.Run(pair.name, func(t *testing.T) {
			assertRendersNoSecret(t, pair.one, pair.two, printedAPIKey)
		})
	}

	// A store reached through somebody else's unexported field is one package
	// fmt will not ask anything, and a verb that does not suit a pointer makes
	// it walk the store from the top. Its renderings carry addresses, which
	// differ between two stores, so they are searched rather than compared.
	t.Run("the store inside another type's unexported field", func(t *testing.T) {
		type hidden struct{ store *firestore.Store }
		for what, text := range renderingsOf(t, hidden{oneStore}) {
			if strings.Contains(text, printedAPIKey) {
				t.Errorf("%s carries the %d-byte credential in a rendering of %d bytes that is not printed here", what, len(printedAPIKey), len(text))
			}
		}
	})
}

// TestTheRenderingSaysWhatTheConfigurationIs holds the redaction to removing
// the credentials and nothing a reader of a startup log needs: which
// collection, and what kind of option carries each credential.
func TestTheRenderingSaysWhatTheConfigurationIs(t *testing.T) {
	rendered := secretConfiguration("k").String()
	for _, want := range []string{`ProjectID: "my-project"`, `DatabaseID: "orders-db"`, `Collection: "sessions"`, "ClientOptions: [<"} {
		if !strings.Contains(rendered, want) {
			t.Errorf("the rendering does not say %s", want)
		}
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
