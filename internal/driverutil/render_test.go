package driverutil_test

import (
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// renderConfig is a driver configuration in the shape the tag convention
// requires, with one of every kind the renderer has to decide about.
type renderConfig struct {
	Addrs       []string          `dsn:"@host"`
	Username    string            `dsn:"@user"`
	Password    string            `dsn:"@password"`
	AuthToken   string            `dsn:"token,secret"`
	APIKey      string            `dsn:"-"`
	SASL        string            `dsn:"sasl,secret"`
	KeyPrefix   string            `dsn:"prefix"`
	Pool        int               `dsn:"pool"`
	Timeout     time.Duration     `dsn:"timeout"`
	ProbeServer *bool             `dsn:"probe"`
	Consistency iqkvs.Consistency `dsn:"-"`
	TLS         driverutil.TLS    `dsn:"-"`
	Headers     map[string]string `dsn:"-"`
	Logger      *slog.Logger      `dsn:"-"`
	Dial        func() error      `dsn:"-"`
	password    string
}

// The rendering is what a driver's Config.String returns and what an operator
// reads in a startup log, so it has to say what is in effect and must not say
// what any of the credentials are.
//
// The fixture carries a credential caught by each of the two nets and by only
// that one, which is what makes the pair decide anything. SASL is on no list of
// words and is marked secret by its tag; APIKey carries no tag at all and is
// caught by its name. Either rule removed on its own leaves a secret in the
// rendering, and this fails.
func TestRenderShowsTheConfigurationAndNoSecret(t *testing.T) {
	probe := true
	cfg := renderConfig{
		Addrs:       []string{"h1:6379", "h2:6379"},
		Username:    "app",
		Password:    "hunter2-the-password",
		AuthToken:   "tok-the-token",
		APIKey:      "key-the-api-key",
		SASL:        "sasl-the-mechanism-secret",
		KeyPrefix:   "app:",
		Pool:        64,
		Timeout:     5 * time.Second,
		ProbeServer: &probe,
		Consistency: iqkvs.Eventual,
		TLS: driverutil.TLS{
			Enabled:      true,
			ServerName:   "backend.internal",
			ClientKeyPEM: []byte("-----BEGIN EC PRIVATE KEY-----"),
		},
		Headers:  map[string]string{"x-a": "1", "x-b": "2"},
		Logger:   slog.Default(),
		Dial:     func() error { return nil },
		password: "unexported-the-password",
	}

	got := driverutil.Render(cfg)

	// The rendering is described and never quoted, here and in every failure
	// below it. Each of these fires exactly when the rendering carries a
	// credential, so a message that quoted the rendering would write the
	// credential into a test log, and a test log is read by more people than a
	// production log. The field and the rendering's length are what a reader
	// needs: the fixture above is the whole input, so reproducing the
	// rendering is one line.
	for _, credential := range []struct{ field, value string }{
		{"Password", "hunter2-the-password"},
		{"AuthToken", "tok-the-token"},
		{"APIKey", "key-the-api-key"},
		{"SASL", "sasl-the-mechanism-secret"},
		{"TLS.ClientKeyPEM", "BEGIN EC PRIVATE KEY"},
		{"the unexported password", "unexported-the-password"},
	} {
		if strings.Contains(got, credential.value) {
			t.Errorf("the rendering carries what the fixture set as %s, in %d bytes that are not printed here",
				credential.field, len(got))
		}
	}

	for _, want := range []string{
		"driverutil_test.renderConfig{",
		`Addrs: ["h1:6379" "h2:6379"]`,
		`Username: "app"`,
		"Password: " + driverutil.RedactedText,
		"AuthToken: " + driverutil.RedactedText,
		"APIKey: " + driverutil.RedactedText,
		"SASL: " + driverutil.RedactedText,
		`KeyPrefix: "app:"`,
		"Pool: 64",
		"Timeout: 5s",
		"ProbeServer: true",
		"Consistency: eventual",
		"ServerName: \"backend.internal\"",
		"ClientKeyPEM: <30 bytes>",
		"InsecureSkipVerify: false",
		"Headers: <2 entries>",
		"Logger: {}",
		"Dial: <func() error>",
	} {
		if !strings.Contains(got, want) {
			// The rendering is not quoted for a second reason as well as the
			// first. Several of the wants are the marker that stands where a
			// credential was, and a rendering missing one of those is a
			// rendering that printed the credential instead, so this fires in
			// the same case the search above does.
			t.Errorf("the rendering of %d bytes does not contain %q", len(got), want)
		}
	}
	if strings.Contains(got, "password:") {
		t.Errorf("an unexported field was rendered, so the %d bytes of the rendering carry the unexported password and are not printed here", len(got))
	}
}

// A secret that is not set is rendered as empty rather than as the marker,
// because "no password is configured" is a fact an operator needs and is not
// itself a secret.
func TestRenderDistinguishesAnUnsetSecret(t *testing.T) {
	// The two failures below quote the rendering, and that is deliberate: the
	// configuration they render sets no credential at all, so there is nothing
	// in either rendering for a test log to disclose.
	got := driverutil.Render(renderConfig{Username: "app"})
	if !strings.Contains(got, `Password: ""`) {
		t.Errorf("an unset password is not shown as unset: %s", got)
	}
	if strings.Contains(got, driverutil.RedactedText) {
		t.Errorf("a configuration with no secrets was rendered with a marker: %s", got)
	}
}

// selfPointer is a pointer type that names itself, which is the shape that
// makes a chain of pointers with no struct anywhere in it.
type selfPointer *selfPointer

// The renderer is given values a driver's configuration legitimately carries
// and that a reflective walk could follow for ever or panic on.
func TestRenderSurvivesWhatAConfigurationCarries(t *testing.T) {
	type cycle struct {
		Name string
		Self *cycle
	}
	c := cycle{Name: "round"}
	c.Self = &c

	// A pointer type that names itself makes a chain with no struct in it, so
	// the bound on nested structs never sees it. The renderer follows such a
	// chain from the top, from a field's value and from a field's type, and
	// each of those overflowed the stack before it was bounded. The fourth
	// route, the walk that decides whether a secret is set, is a test of its
	// own below, because the tag is what sends a field down it.
	var loop selfPointer
	loop = &loop
	type carriesLoop struct {
		Name string
		Loop selfPointer
	}

	cases := []struct {
		name string
		in   any
		want string
	}{
		{"a cycle", c, "Name: \"round\""},
		{"a pointer type that names itself", loop, "driverutil_test.selfPointer"},
		{"a field of such a type, set", carriesLoop{Name: "held", Loop: loop}, `Name: "held"`},
		{"a field of such a type, unset", carriesLoop{Name: "held"}, "Loop: nil"},
		{"nothing at all", nil, "nil"},
		{"a typed nil", (*renderConfig)(nil), "(nil)"},
		{"something that is not a struct", 42, "int"},
		{"a pointer to a configuration", &renderConfig{Username: "app"}, `Username: "app"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := driverutil.Render(tc.in)
			if !strings.Contains(got, tc.want) {
				t.Errorf("Render gave %q, which does not contain %q", got, tc.want)
			}
		})
	}
}

// A field the tag marks as a secret is classified before anything looks at its
// type, so the bound on the type walk never runs for it: the walk that decides
// whether the secret is set is the first one such a field reaches, and it has
// to carry a bound of its own.
//
// The consequence of it not carrying one is worse than a wrong rendering. A
// stack overflow is fatal, so no recover in the renderer catches it and the
// process dies with the test binary, which is why this is a test of its own
// rather than a row in the table above. The field names here match no word the
// second net looks for, so the tag is what classifies them and the tag route is
// what this exercises.
//
// The last two cases are what keeps the bound honest. A secret behind an
// ordinary pointer still has to read as unset when it is unset, so a bound that
// gave up on every pointer and called it set would fail here.
func TestRenderSurvivesASecretThatPointsAtItself(t *testing.T) {
	var loop selfPointer
	loop = &loop

	var cycle any
	cycle = &cycle

	empty, filled := "", "hunter2-the-password"

	type secretLoop struct {
		Name string      `dsn:"name"`
		Tok  selfPointer `dsn:"tok,secret"`
		Held any         `dsn:"held,secret"`
		Pw   *string     `dsn:"pw,secret"`
	}

	cases := []struct {
		name string
		in   secretLoop
		want []string
	}{
		{
			"a secret that names its own type, and one behind an interface that holds itself",
			secretLoop{Name: "held", Tok: loop, Held: cycle, Pw: &filled},
			[]string{`Name: "held"`, "Tok: " + driverutil.RedactedText, "Held: " + driverutil.RedactedText, "Pw: " + driverutil.RedactedText},
		},
		{
			"the same fields left unset",
			secretLoop{Name: "held"},
			[]string{`Tok: ""`, `Held: ""`, `Pw: ""`},
		},
		{
			"a secret behind a pointer to empty text",
			secretLoop{Name: "held", Pw: &empty},
			[]string{`Pw: ""`},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := driverutil.Render(tc.in)
			for _, want := range tc.want {
				if !strings.Contains(got, want) {
					// Not quoted: the wants are the markers that stand where
					// the secrets were, and a rendering missing one of them is
					// a rendering that printed the secret instead.
					t.Errorf("the rendering of %d bytes does not contain %q", len(got), want)
				}
			}
			if strings.Contains(got, filled) {
				t.Errorf("the rendering carries the secret the fixture set, in %d bytes that are not printed here", len(got))
			}
		})
	}
}

// FuzzConfig holds the rendering to one property: what it prints does not
// depend on what a secret is.
//
// That is stronger than searching the output for the secret and it needs no
// threshold on the secret's length, which a substring search does: a one-byte
// secret is a substring of the field names, so a search alone can be satisfied
// by a renderer that leaks. Two renderings that differ only in the secrets and
// come out identical cannot have printed either of them.
//
// The property is stated over secrets of equal length, because one field here
// is a byte slice that nothing marks as a secret and the renderer prints how
// many bytes are in it. That is a decision rather than a leak it tolerates: an
// operator needs to know whether key material was loaded, the length of a
// PEM-encoded key follows from the algorithm that made it, and a field marked
// secret prints a marker whatever its kind.
//
// Searching the output for the secret as well would add nothing. A rendering
// that is the same for two different secrets of the same length is a rendering
// that is a function of everything except what the secrets say, and a search
// that has to skip what the skeleton already contains cannot be run without a
// threshold that lets a short secret through. The direct search belongs in a
// test with a secret chosen to be distinctive, which is the one above.
func FuzzConfig(f *testing.F) {
	f.Add("hunter2", "correct horse battery staple", "app", 64, true)
	f.Add("", "", "", 0, false)
	f.Add("***", `"`, "Password", 1, false)
	f.Add("<0 bytes>", "\x00\xff", "h1:6379,h2:6379", -1, true)

	f.Fuzz(func(t *testing.T, secret, source, username string, pool int, insecure bool) {
		build := func(s string) string {
			return driverutil.Render(renderConfig{
				Addrs:     strings.Split(username, ","),
				Username:  username,
				Password:  s,
				AuthToken: s,
				APIKey:    s,
				SASL:      s,
				Pool:      pool,
				TLS: driverutil.TLS{
					Enabled:            true,
					InsecureSkipVerify: insecure,
					ClientKeyPEM:       []byte(s),
				},
			})
		}

		other := differentText(secret, source)
		withSecret, withOther := build(secret), build(other)

		// Neither rendering is printed. The first failure fires when the
		// rendering is a function of the secret, which is the case where it
		// carries one; the second fires when a secret was set and no marker
		// stands where it should, which is the same case reached from the
		// other side. The offset of the first difference is what a reader
		// needs, and the fuzzer keeps the input that produced it.
		if withSecret != withOther {
			t.Fatalf("the rendering depends on the secret: two renderings of %d and %d bytes, of configurations differing only in a %d-byte credential, first differ at byte %d and are not printed here",
				len(withSecret), len(withOther), len(secret), firstDifference(withSecret, withOther))
		}
		if secret != "" && !strings.Contains(withSecret, driverutil.RedactedText) {
			t.Fatalf("a %d-byte secret was set and the %d-byte rendering carries no marker, so it rendered the secret itself and is not printed here",
				len(secret), len(withSecret))
		}
	})
}

// firstDifference returns the index of the first byte at which two renderings
// differ, which is what a failure says instead of the renderings.
//
// It is the one fact about a pair of renderings that locates a leak without
// carrying one: the field that differs is at that offset, and the input that
// made both is the fuzzer's own corpus entry.
func firstDifference(a, b string) int {
	for i := range min(len(a), len(b)) {
		if a[i] != b[i] {
			return i
		}
	}
	return min(len(a), len(b))
}

// differentText returns text of the same length as s with no byte in common
// with it, which is the input the property above is stated over.
func differentText(s, source string) string {
	b := []byte(s)
	for i := range b {
		replacement := byte('x')
		if len(source) > 0 {
			replacement = source[i%len(source)]
		}
		if replacement == b[i] {
			replacement ^= 1
		}
		b[i] = replacement
	}
	return string(b)
}
