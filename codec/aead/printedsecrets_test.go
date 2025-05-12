package aead

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/kvtest"
)

func TestNoKeyAndNoKeyIDPrintsUnderAnyVerb(t *testing.T) {
	const secret = "SUPER-SECRET-KEY-MATERIAL-32-BYTE"
	const id = "key-identifier-rotated-key"

	material := []byte(secret)[:32]
	ring := Keyring{
		Primary:  Key{ID: id, Material: material},
		Previous: []Key{{ID: id + "-old", Material: material}},
	}
	built, err := AESGCM(ring)
	if err != nil {
		t.Fatal(err)
	}

	// Every value this package hands a caller, and the ones it holds inside,
	// because a printer walks whatever it is given and does not stop at the
	// package boundary.
	values := map[string]any{
		"Key":       ring.Primary,
		"Keyring":   ring,
		"transform": built,
		"report":    RewriteReport{Seen: 1, Rewritten: 1},
	}

	// The verbs package fmt answers from a value rather than from an address,
	// each plain and with the two flags that change what is walked.
	verbs := []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%X", "%d"}

	for name, value := range values {
		for _, verb := range verbs {
			rendered := fmt.Sprintf(verb, value)
			assertHidden(t, name+" under "+verb, rendered, secret, id)
		}

		// Both standard log handlers, which format with their own rules rather
		// than with fmt's.
		for handler, build := range map[string]func(*bytes.Buffer) slog.Handler{
			"text": func(b *bytes.Buffer) slog.Handler { return slog.NewTextHandler(b, nil) },
			"json": func(b *bytes.Buffer) slog.Handler { return slog.NewJSONHandler(b, nil) },
		} {
			var buf bytes.Buffer
			slog.New(build(&buf)).Info("rendering", slog.Any("value", value))
			assertHidden(t, name+" through the "+handler+" handler", buf.String(), secret, id)
		}

		// And JSON, which reaches exported fields whatever methods a value has.
		if encoded, err := json.Marshal(value); err == nil {
			assertHidden(t, name+" as JSON", string(encoded), secret, id)
		}
	}
}

// assertHidden fails when a rendering carries the key material or the key
// identifier, in text or as the bytes behind it.
//
// The rendering itself is never printed, because the condition it fires under
// has just found a credential in it.
func assertHidden(t *testing.T, what, rendered, secret, id string) {
	t.Helper()

	for label, forbidden := range map[string]string{
		"the key material":                secret,
		"the key material as hexadecimal": fmt.Sprintf("%x", secret),
		"the key material as digits":      fmt.Sprint([]byte(secret)[:32]), //nolint:staticcheck // QF1010: the byte slice's own rendering, as decimal digits, is the form being looked for
		"the key identifier":              id,
	} {
		if strings.Contains(rendered, forbidden) {
			t.Errorf("%s prints %s; the rendering is %d bytes long", what, label, len(rendered))
		}
	}
}

// The source rule as well as the rendering one: a failure message must not
// print the text it has just found a credential in.
func TestNoFailureMessageInThisModulePrintsWhatItFound(t *testing.T) {
	dir, err := filepath.Abs(".")
	if err != nil {
		t.Fatalf("finding this package: %v", err)
	}
	complaints, err := kvtest.CheckPrintedSecrets(dir)
	if err != nil {
		t.Fatalf("reading %s: %v", dir, err)
	}
	for _, complaint := range complaints {
		t.Error(complaint)
	}
}
