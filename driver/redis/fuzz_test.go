package redis

import (
	"net/url"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// FuzzDSN drives this driver's connection-string parsing.
//
// Two properties, and neither is "it parses". The first is that nothing panics:
// a connection string comes from a deployment's configuration, so it is
// attacker-adjacent in the ordinary case where somebody pastes the wrong thing
// into an environment variable. The second is that the password never reaches
// anything anybody reads, which is stated as the rendering being the same for
// two different passwords of the same length rather than as a search for one:
// a search has to skip whatever the skeleton already contains, and a threshold
// that skips short strings lets a short password through.
func FuzzDSN(f *testing.F) {
	f.Add("redis", "localhost:6379", "user", "0", "probe=false")
	f.Add("rediss", "a.example:6380,b.example:6380", "", "3", "")
	f.Add("redis-cluster", "a:6379,b:6379,c:6379", "acl-user", "", "scanbatch=64")
	f.Add("redis-sentinel", "s1:26379,s2:26379", "", "mymaster", "dialtimeout=2s")
	f.Add("rediss-sentinel", "s1.example:26380", "acl-user", "mymaster", "")
	f.Add("rediss-cluster", "a.example:6380,b.example:6380", "", "", "readfromreplicas=true")
	f.Add("redis", "", "", "", "shrads=256")
	f.Add("redis", "[::1]:6379", "u", "0", "allowemptykey=1&allowflush=yes")
	f.Add("redis", "localhost", "u", "notanumber", "")

	f.Fuzz(func(t *testing.T, scheme, host, user, path, query string) {
		const marker = "P4ssw0rd-that-must-not-appear"
		other := strings.Repeat("Z", len(marker))
		if strings.Contains(scheme+host+user+path+query, marker) ||
			strings.Contains(scheme+host+user+path+query, other) {
			// The property below is about the password and not about an input
			// that happens to be the same text.
			return
		}

		render := func(password string) (string, bool) {
			raw := scheme + "://"
			if user != "" || password != "" {
				raw += url.UserPassword(user, password).String() + "@"
			}
			raw += host
			if path != "" {
				raw += "/" + path
			}
			if query != "" {
				raw += "?" + query
			}

			u, err := dsn.Parse(raw)
			if err != nil {
				return "parse: " + err.Error(), false
			}
			cfg, err := ConfigFromDSN(u)
			if err != nil {
				return "config: " + err.Error() + " " + u.String(), false
			}
			return cfg.String() + " " + u.String(), true
		}

		withMarker, ok := render(marker)
		withOther, otherOK := render(other)
		if ok != otherOK {
			t.Fatalf("the password decided whether the connection string parsed: %v against %v", ok, otherOK)
		}
		if withMarker != withOther {
			// Neither rendering is printed. They differ because one of them is
			// a function of the password, so whichever of the two a reader
			// would want is the one that carries it, and the lengths are what
			// says whether the difference is the whole credential or one byte
			// of it.
			t.Fatalf("the rendering depends on the password: the two came out %d and %d bytes long and first differ at byte %d, and neither is printed here",
				len(withMarker), len(withOther), firstDifference(withMarker, withOther))
		}
		if strings.Contains(withMarker, marker) {
			t.Fatalf("the password reached text a caller reads; %s",
				describeRendering("the connection string and the configuration rendered together", withMarker))
		}
		if ok && !strings.Contains(withMarker, driverutil.RedactedText) {
			t.Fatalf("a password was set and nothing was redacted; %s",
				renderingFor("the connection string and the configuration rendered together", withMarker, marker))
		}
	})
}

// FuzzConfigRendering drives the rendering a program writes to its startup log.
//
// It is the same property as the connection string's, stated over the
// configuration a caller builds in Go: whatever is in the credential fields,
// the text is the same, so nothing in it is a function of what they hold.
func FuzzConfigRendering(f *testing.F) {
	f.Add("hunter2", "user", "redis.example:6379", 3, true)
	f.Add("", "", "", 0, false)
	f.Add("***", "Password", "a,b,c", -1, true)
	f.Add("\x00\xff", "\x00", "[::1]:6379", 1, false)

	f.Fuzz(func(t *testing.T, secret, username, addrs string, db int, cluster bool) {
		build := func(password string) string {
			return Config{
				Addrs:    strings.Split(addrs, ","),
				Username: username,
				Password: password,
				DB:       db,
				Cluster:  cluster,
				TLS: driverutil.TLS{
					Enabled:      true,
					ClientKeyPEM: []byte(password),
				},
			}.String()
		}

		replacement := []byte(secret)
		for i := range replacement {
			replacement[i] ^= 1
		}
		withSecret, withOther := build(secret), build(string(replacement))
		if withSecret != withOther {
			t.Fatalf("the rendering depends on the password: the two came out %d and %d bytes long and first differ at byte %d, and neither is printed here",
				len(withSecret), len(withOther), firstDifference(withSecret, withOther))
		}
		if secret != "" && !strings.Contains(withSecret, driverutil.RedactedText) {
			t.Fatalf("a password was set and nothing was redacted; %s",
				renderingFor("Config.String()", withSecret, secret))
		}
	})
}

// FuzzGlobEscape drives the one text transformation this driver owns.
//
// A prefix is a literal and MATCH takes a glob, so every prefix scan passes
// through this. Getting it wrong is not a formatting problem: an unescaped "*"
// in a prefix enumerates half the keyspace, and an unescaped "[" matches
// nothing, which reads as an empty namespace rather than as an error. The
// property is that escaping is reversible, which is what says no byte was lost
// and none was added that was not an escape.
func FuzzGlobEscape(f *testing.F) {
	f.Add("plain")
	f.Add("user:*")
	f.Add(`back\slash`)
	f.Add("[abc]?")
	f.Add("")
	f.Add("\x00\xff{tag}")

	f.Fuzz(func(t *testing.T, literal string) {
		escaped := globEscape(literal)
		if unescapeGlob(escaped) != literal {
			t.Fatalf("escaping %q gave %q, which unescapes to %q", literal, escaped, unescapeGlob(escaped))
		}
		if !strings.HasPrefix(matchPattern(literal), escaped) {
			t.Fatalf("the pattern for %q does not begin with the escaped literal", literal)
		}
	})
}

// unescapeGlob undoes globEscape, for the round trip the fuzz target states.
func unescapeGlob(escaped string) string {
	var b strings.Builder
	for i := 0; i < len(escaped); i++ {
		if escaped[i] == '\\' && i+1 < len(escaped) {
			i++
		}
		b.WriteByte(escaped[i])
	}
	return b.String()
}
