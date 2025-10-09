package dsn_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/dsn"
)

// TestAParsedURLPrintsNoPasswordAnyWay holds a parsed connection string to
// carrying no password through any way out of a program.
//
// URL had String and nothing else, and String answers %v, %s, %q, %x and %X
// only. %#v printed the struct with the Password field in it, so did every
// other verb, %d among them, because package fmt reports a verb that does not
// suit a value by walking its fields; encoding/json wrote the field, and so did
// log/slog's JSON handler, which marshals what it is given. Each rendering is
// compared between two URLs that differ only in their password, which is what
// catches a rendering that carries the password in a form this test did not
// think to search for, and a struct holding a URL is rendered too, because a
// caller's own configuration is where a URL is kept.
func TestAParsedURLPrintsNoPasswordAnyWay(t *testing.T) {
	const (
		password = "hunter2-and-then-some"
		other    = "a-completely-different-password-of-another-length"
	)
	one := mustParse(t, "redis://user:"+password+"@host:6379/0?poolsize=8")
	two := mustParse(t, "redis://user:"+other+"@host:6379/0?poolsize=8")

	type holder struct {
		Name string
		URL  dsn.URL
	}

	for what, render := range urlRenderings() {
		first, second := render(t, one), render(t, two)
		if first != second {
			t.Errorf("%s differs when only the password differs, so it carries some of it; the renderings are %d and %d bytes and neither is printed here",
				what, len(first), len(second))
		}
		if strings.Contains(first, password) {
			t.Errorf("%s carries the %d-byte password in a rendering of %d bytes that is not printed here", what, len(password), len(first))
		}
	}

	held := holder{Name: "cache", URL: one}
	renderings := map[string]string{
		"JSON of a struct holding one":      marshalled(t, held),
		"slog JSON of a struct holding one": slogJSON(held),
		"slog text of a struct holding one": slogText(held),
	}
	for _, format := range []string{"%v", "%+v", "%#v", "%d", "%s", "%x"} {
		renderings[format+" of a struct holding one"] = fmt.Sprintf(format, held)
	}
	for what, text := range renderings {
		if strings.Contains(text, password) {
			t.Errorf("%s carries the %d-byte password in a rendering of %d bytes that is not printed here", what, len(password), len(text))
		}
	}
}

// TestAPrintedURLStillSaysWhatItIs holds the redaction to removing the
// password and nothing a reader needs: the renderings a log line is made of
// still name the scheme, the user and the host, which is what makes one useful.
// The verbs that print text as hexadecimal are left out, because what they
// print is the same text in another alphabet.
func TestAPrintedURLStillSaysWhatItIs(t *testing.T) {
	u := mustParse(t, "redis://user:secret@cache.internal:6379/0")
	all := urlRenderings()
	for _, what := range []string{"String", "%v", "%+v", "%#v", "%s", "%q", "%d", "encoding/json", "slog JSON", "slog text"} {
		rendered := all[what](t, u)
		for _, want := range []string{"redis", "user", "cache.internal"} {
			if !strings.Contains(rendered, want) {
				t.Errorf("%s no longer says %q, in a rendering of %d bytes", what, want, len(rendered))
			}
		}
	}
}

// urlRenderings is every way a program writes a URL out: each of package fmt's
// verbs plain and with the plus and hash flags, both JSON encodings and both of
// log/slog's standard handlers.
func urlRenderings() map[string]func(testing.TB, dsn.URL) string {
	out := map[string]func(testing.TB, dsn.URL) string{
		"String":        func(_ testing.TB, u dsn.URL) string { return u.String() },
		"encoding/json": func(tb testing.TB, u dsn.URL) string { return marshalled(tb, u) },
		"slog JSON":     func(_ testing.TB, u dsn.URL) string { return slogJSON(u) },
		"slog text":     func(_ testing.TB, u dsn.URL) string { return slogText(u) },
		"a pointer, %+v": func(_ testing.TB, u dsn.URL) string {
			return fmt.Sprintf("%+v", &u)
		},
	}
	for _, verb := range []rune{'v', 'b', 'c', 'd', 'o', 'O', 'q', 'x', 'X', 'U', 'e', 'E', 'f', 'F', 'g', 'G', 's', 't'} {
		for _, flag := range []string{"", "+", "#"} {
			format := "%" + flag + string(verb)
			out[format] = func(_ testing.TB, u dsn.URL) string { return fmt.Sprintf(format, u) }
		}
	}
	return out
}

func mustParse(tb testing.TB, raw string) dsn.URL {
	tb.Helper()
	u, err := dsn.Parse(raw)
	if err != nil {
		tb.Fatalf("parsing a connection string: %v", err)
	}
	return u
}

// marshalled is a value as encoding/json writes it.
func marshalled(tb testing.TB, v any) string {
	tb.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		tb.Fatalf("encoding a value: %v", err)
	}
	return string(b)
}

// slogJSON is a value as log/slog's JSON handler writes it, with the time left
// out so that two calls can be compared.
func slogJSON(v any) string {
	var b bytes.Buffer
	slog.New(slog.NewJSONHandler(&b, &slog.HandlerOptions{ReplaceAttr: withoutTime})).Info("opening", "dsn", v)
	return b.String()
}

// slogText is the same through the text handler.
func slogText(v any) string {
	var b bytes.Buffer
	slog.New(slog.NewTextHandler(&b, &slog.HandlerOptions{ReplaceAttr: withoutTime})).Info("opening", "dsn", v)
	return b.String()
}

func withoutTime(_ []string, a slog.Attr) slog.Attr {
	if a.Key == slog.TimeKey {
		return slog.Attr{}
	}
	return a
}
