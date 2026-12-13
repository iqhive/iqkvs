package legacy_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/legacy"
)

// The password every case that has one uses. It is never printed: a failure
// below says which field held it and how long it was, never what it was, for
// the same reason the code under test does not print it.
const testPassword = "s3cr3t"

// TestParseRedisLocation is the table the checkpoint asks for: the two forms
// the incumbent actually accepted, the two its parser got wrong, the locations
// with no host, and passwords containing the two characters that make a
// location ambiguous.
//
// Each row asserts both the parse and the redaction, because a parser that is
// right and a rendering that leaks are the same bug from the caller's side.
func TestParseRedisLocation(t *testing.T) {
	for _, tc := range []struct {
		name        string
		in          string
		wantAddress string
		wantPass    string
		wantTLS     bool
		wantNoHost  bool
	}{
		{
			name:        "TLSWithHostPortAndPassword",
			in:          "tls://host:6379/" + testPassword,
			wantAddress: "host:6379",
			wantPass:    testPassword,
			wantTLS:     true,
		},
		{
			name:        "HostPortAndPassword",
			in:          "host:6379/" + testPassword,
			wantAddress: "host:6379",
			wantPass:    testPassword,
		},
		{
			name: "TLSWithNoPassword",
			// Q-13. storage_redis.go:29 took the password with
			// LastIndex(s, "/"), which on this input is the second slash of
			// the prefix, so the incumbent dialled "tls:/" with the password
			// "host" and, because "tls:/" does not begin with the "tls://"
			// its own test at :40 looks for, without transport security.
			// The prefix comes off first here, so TLS is on.
			in:          "tls://host",
			wantAddress: "host:6379",
			wantTLS:     true,
		},
		{
			name: "TLSWithAPasswordAndNoPort",
			// Q-13 again. The incumbent tested for a colon at :34 before
			// removing the prefix, and found the one in "tls:", so it
			// appended no port and dialled "host" with none.
			in:          "tls://host/" + testPassword,
			wantAddress: "host:6379",
			wantPass:    testPassword,
			wantTLS:     true,
		},
		{
			name:        "TLSWithHostAndPort",
			in:          "tls://host:6380",
			wantAddress: "host:6380",
			wantTLS:     true,
		},
		{
			name: "HostWithNoPortAndNoPassword",
			// No slash at all, so no password is taken, and :34 appends the
			// default port.
			in:          "host",
			wantAddress: "host:6379",
			wantPass:    "",
		},
		{
			name: "APasswordContainingAnAt",
			// dsn.Redact reads this one as userinfo and renders it
			// "tls://host:***ss", which prints the tail of the password. This
			// parser reads it the incumbent's way and RedisLocation.String
			// prints none of it.
			in:          "tls://host:6379/pa@ss",
			wantAddress: "host:6379",
			wantPass:    "pa@ss",
			wantTLS:     true,
		},
		{
			name: "APasswordContainingASlash",
			// The format cannot express one: the password is whatever follows
			// the last slash, so only the tail survives. Recording what the
			// incumbent did with it is the point; it is not fixed here.
			in:          "tls://host:6379/pa/ss",
			wantAddress: "host:6379/pa",
			wantPass:    "ss",
			wantTLS:     true,
		},
		{
			name:        "NoPortWithAPassword",
			in:          "host/" + testPassword,
			wantAddress: "host:6379",
			wantPass:    testPassword,
		},
		{
			name: "Empty",
			// Q-24. The incumbent made this ":6379", which Go dials on this
			// machine; an unset variable is the usual way to write it.
			in:         "",
			wantNoHost: true,
		},
		{
			name:       "PortWithNoHost",
			in:         ":6379/" + testPassword,
			wantNoHost: true,
		},
		{
			name:       "TLSWithNothingAfterIt",
			in:         "tls://",
			wantNoHost: true,
		},
		{
			name:       "TLSWithAPortAndNoHost",
			in:         "tls://:6379/" + testPassword,
			wantNoHost: true,
		},
		// The slash at index zero was not a separator, so each of these came
		// back with the password in the address.
		{
			name:       "APasswordAndNothingBeforeIt",
			in:         "/" + testPassword,
			wantNoHost: true,
		},
		{
			name:       "TLSWithAPasswordAndNothingBeforeIt",
			in:         "tls:///" + testPassword,
			wantNoHost: true,
		},
		{
			name:       "APasswordWithASlashAndNothingBeforeIt",
			in:         "/" + testPassword + "/rest",
			wantNoHost: true,
		},
		{
			name:       "TLSWithAPasswordWithASlashAndNothingBeforeIt",
			in:         "tls:///" + testPassword + "/rest",
			wantNoHost: true,
		},
		{
			name:       "APasswordWithAColonAndNothingBeforeIt",
			in:         "/" + testPassword + ":6379",
			wantNoHost: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := legacy.ParseRedisLocation(tc.in)
			if tc.wantNoHost != errors.Is(err, legacy.ErrNoHost) {
				t.Errorf("ErrNoHost returned %v, want %v", !tc.wantNoHost, tc.wantNoHost)
			}
			if !tc.wantNoHost && err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			if got.Address != tc.wantAddress {
				t.Errorf("address is %q, want %q", got.Address, tc.wantAddress)
			}
			if got.Password != tc.wantPass {
				t.Errorf("password is %d bytes, want %d", len(got.Password), len(tc.wantPass))
			}
			if got.UseTLS != tc.wantTLS {
				t.Errorf("UseTLS is %v, want %v", got.UseTLS, tc.wantTLS)
			}

			// The redaction, on every row, including the rows whose password
			// is empty and the rows that are refused.
			assertRendersWithoutThePassword(t, got, err)
		})
	}
}

// TestATLSLocationAlwaysUsesTLS is Q-13 as a property rather than a row: every
// location that begins with "tls://" and names a host comes back with UseTLS
// set, including the two shapes the incumbent dialled without it or without a
// port.
func TestATLSLocationAlwaysUsesTLS(t *testing.T) {
	for _, in := range []string{
		"tls://host",
		"tls://host/" + testPassword,
		"tls://host/",
		"tls://host:6379",
		"tls://host:6379/",
		"tls://host:6379/" + testPassword,
		"tls://10.0.0.1",
		"tls://[::1]:6379",
	} {
		got, err := legacy.ParseRedisLocation(in)
		if err != nil {
			t.Errorf("a tls:// location of %d bytes was refused: %v", len(in), err)
			continue
		}
		if !got.UseTLS {
			t.Errorf("a tls:// location of %d bytes came back without TLS", len(in))
		}
		if strings.HasPrefix(got.Address, "tls:") {
			t.Errorf("a tls:// location of %d bytes kept part of its prefix in the address", len(in))
		}
	}
}

// TestARefusedLocationCarriesNothingFromIt: what is left of a location with
// no host can be its password, so the refusal is the fixed sentinel and the
// values are the zero ones.
func TestARefusedLocationCarriesNothingFromIt(t *testing.T) {
	for _, in := range []string{
		"tls://:6379/" + testPassword,
		"/" + testPassword,
		"tls:///" + testPassword,
		"/" + testPassword + "/rest",
	} {
		got, err := legacy.ParseRedisLocation(in)
		for what, text := range map[string]string{
			"error": fmt.Sprint(err), "String": got.String(), "GoString": got.GoString(),
		} {
			if strings.Contains(text, testPassword) {
				t.Errorf("the %s of a location of %d bytes holds the password", what, len(in))
			}
		}
		if !errors.Is(err, legacy.ErrNoHost) {
			t.Errorf("a location of %d bytes with no host was not refused with ErrNoHost", len(in))
			continue
		}
		if err.Error() != legacy.ErrNoHost.Error() {
			t.Error("the refusal is not the fixed sentinel, so it may carry the location")
		}
		if !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Error("ErrNoHost does not wrap iqkvs.ErrInvalidArgument")
		}
		if got != (legacy.RedisLocation{}) {
			t.Error("a refused location came back with values to dial")
		}
	}
}

// TestTheRedactionMarkerSaysNothingAboutThePassword: a length, a prefix or a
// hash in a rendering is a smaller secret rather than none.
func TestTheRedactionMarkerSaysNothingAboutThePassword(t *testing.T) {
	short, err := legacy.ParseRedisLocation("host:6379/a")
	if err != nil {
		t.Fatal(err)
	}
	long, err := legacy.ParseRedisLocation("host:6379/" + strings.Repeat("z", 64))
	if err != nil {
		t.Fatal(err)
	}
	if short.String() != long.String() {
		t.Errorf("two locations differing only in their password render differently: %q and %q",
			short.String(), long.String())
	}
	if short.GoString() != long.GoString() {
		t.Error("the GoString rendering of two locations differs with the password alone")
	}
}

// assertRendersWithoutThePassword checks every rendering of a location against
// the rendering of the same location with a different password.
//
// It asks the question this way round rather than searching each rendering for
// the password, because searching gives a wrong answer in both directions. A
// short password collides: "ss" is in the word "Password", so the %#v
// rendering of a correctly redacted location contains it and a search calls
// that a leak. And a rendering that printed half a password, which is what
// dsn.Redact does to this format, contains no copy of the whole one, so a
// search would call that clean. Two renderings that differ only where the
// password differs is the property that actually matters, and it is exact.
func assertRendersWithoutThePassword(t *testing.T, l legacy.RedisLocation, err error) {
	t.Helper()
	if l.Password == "" {
		return
	}

	other := l
	other.Password = "a completely different password, of a different length"

	for what, pair := range map[string][2]string{
		"String":         {l.String(), other.String()},
		"GoString":       {l.GoString(), other.GoString()},
		"%v":             {fmt.Sprintf("%v", l), fmt.Sprintf("%v", other)},
		"%+v":            {fmt.Sprintf("%+v", l), fmt.Sprintf("%+v", other)},
		"%s":             {fmt.Sprintf("%s", l), fmt.Sprintf("%s", other)},
		"%#v":            {fmt.Sprintf("%#v", l), fmt.Sprintf("%#v", other)},
		"%d":             {fmt.Sprintf("%d", l), fmt.Sprintf("%d", other)},
		"%v in a struct": {fmt.Sprintf("%+v", struct{ L legacy.RedisLocation }{l}), fmt.Sprintf("%+v", struct{ L legacy.RedisLocation }{other})},
		"encoding/json":  {marshalled(t, l), marshalled(t, other)},
		"slog JSON":      {slogJSON(l), slogJSON(other)},
	} {
		if pair[0] != pair[1] {
			t.Errorf("%s differs when only the password differs, so it carries some of it", what)
		}
	}
	// The error is checked by identity rather than by searching its text. It
	// can only be one of this package's fixed sentinels, so nothing derived
	// from the input reaches it, and a search would fail on a one-byte
	// password that happens to be a letter the sentence already contains.
	if err != nil && !errors.Is(err, legacy.ErrNoHost) {
		t.Errorf("the error is not one of this package's fixed sentinels, so it may carry the input: %v", err)
	}
}

// marshalled is a location as encoding/json writes it.
func marshalled(t *testing.T, l legacy.RedisLocation) string {
	t.Helper()
	b, err := json.Marshal(l)
	if err != nil {
		t.Fatalf("encoding a location: %v", err)
	}
	return string(b)
}

// slogJSON is a location as log/slog's JSON handler writes it, with the time
// left out so that two calls can be compared.
func slogJSON(l legacy.RedisLocation) string {
	var b bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&b, &slog.HandlerOptions{
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			if a.Key == slog.TimeKey {
				return slog.Attr{}
			}
			return a
		},
	}))
	logger.Info("opening", "location", l)
	return b.String()
}
