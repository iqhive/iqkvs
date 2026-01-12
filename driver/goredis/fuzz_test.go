package goredis

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/kvtest"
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
	f.Add("redis", "localhost:6379", "u", "0", "readtimeout=1s&minidle=2")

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

// FuzzErrorScrub drives the one text transformation this driver performs on
// somebody else's bytes.
//
// It matters more here than in the other Redis driver, and for a reason that is
// this client library's rather than this repository's. go-redis renders a failed
// command by printing the command and every one of its arguments, so an error
// from the handshake carries the arguments of the handshake, and the password is
// one of them. That error reaches a caller who logs it whether or not any server
// misbehaved.
//
// Two properties. The scrubbed text never contains the credential, at any
// truncation a server or a client might have applied to it, and an error that
// carried no credential comes back as the error it was, chain and all, because
// replacing one costs errors.As the client library's type and that price is
// only worth paying for the error that was about to leak.
func FuzzErrorScrub(f *testing.F) {
	f.Add("hunter2hunter2", "ERR unknown command 'HELLO', with args beginning with: 'AUTH'")
	f.Add("s3cret-p4ssword", "NOAUTH Authentication required")
	f.Add("", "dial tcp: connection refused")
	f.Add("short", "the password is short here")
	f.Add("\x00\xffbinary-credential", "wrote \x00\xffbinary-credential to the log")

	f.Fuzz(func(t *testing.T, password, text string) {
		cfg := Config{Password: password}
		original := errors.New(text)
		scrubbed := cfg.scrub(original)
		if scrubbed == nil {
			t.Fatal("scrubbing an error returned nothing")
		}

		// A credential at least as long as the floor, and every truncation a
		// server might quote back down to it.
		//
		// The floor is a condition on the property rather than a convenience.
		// Below it the scrub is not trying to hide anything, because a run of a
		// few characters occurs in text that is nobody's credential and
		// replacing it would destroy the message without hiding a secret that
		// was never recoverable from that much of it. The degenerate case says
		// the same thing from the other end: a password of "*" cannot be hidden
		// by a marker made of asterisks, and a check that demanded it would be
		// demanding something no redaction can do.
		if len(password) >= shortestCredentialRun {
			for length := len(password); length >= shortestCredentialRun; length-- {
				if strings.Contains(scrubbed.Error(), password[:length]) {
					// The scrubbed text is the one thing this failure must not
					// print: it fires exactly when that text still carries a
					// run of the credential. The run's length says how much of
					// it survived, which is the part that tells a truncation
					// the scrub missed from a whole password it never looked
					// for.
					t.Fatalf("a %d-character run of the credential survived the scrub; %s",
						length, describeRendering("the scrubbed error's message", scrubbed.Error()))
				}
			}
		}
		if !carriedARun(text, password) {
			// Nothing was replaced, so the caller must still be able to reach
			// what the client library returned. That price is paid only by the
			// error that was about to put a password in a log, and paying it on
			// any other error would cost errors.As the client library's type
			// for no reason.
			if !errors.Is(scrubbed, original) {
				// Safe to print, and deliberately so. This branch runs only
				// where the text carried no run of the credential, which is
				// the condition the line above establishes, so the error
				// quoted here is one the scrub had nothing to take out.
				t.Fatalf("an error that carried no credential lost its chain: %v", scrubbed)
			}
		}
	})
}

// carriedARun reports whether a text carries any run of a credential that the
// scrub looks for.
//
// It is the rule written out from the other side, which is what makes the
// property above a property rather than a restatement: the scrub searches for
// the whole credential and for every prefix of it down to the floor below which
// a run is not recoverable as a secret, so a text carrying only a truncation is
// a text the scrub has to act on.
func carriedARun(text, password string) bool {
	if password == "" {
		return false
	}
	for length := len(password); length >= 1; length-- {
		if length < shortestCredentialRun && length != len(password) {
			break
		}
		if strings.Contains(text, password[:length]) {
			return true
		}
	}
	return false
}

// FuzzErrorMapping drives this driver's seam between a native failure and the
// portable error model.
//
// Section 31 makes the harness shared and the target the driver's own,
// because the seam is the driver's: what a failure means is a judgement about
// this client library, and the rules a reader of an error depends on are the
// same for every driver. The rules the harness enforces are the error-classification contract's: the
// native error survives errors.As, a context failure still answers errors.Is, a
// validation failure is never retryable, a failure that was never sent is never
// ambiguous, and no message carries a key or a value.
//
// The native failures include this library's own sentinels beside the ones
// every network client produces, because those are the ones a driver over this
// library actually receives and the shared list cannot know about them.
func FuzzErrorMapping(f *testing.F) {
	cfg := Config{}
	store := &Store{cfg: driverutil.KeepConfig(cfg)}

	kvtest.FuzzErrorMapping(f, kvtest.ErrorMapping{
		Driver: driverName,
		Map: func(op iqkvs.Operation, _ string, _ []byte, native error, sent bool) error {
			if native == nil {
				return nil
			}
			// A read is not a write, and the harness varies the operation, so
			// the judgement this driver makes is reproduced rather than
			// approximated.
			isWrite := op != iqkvs.OpGet && op != iqkvs.OpGetMany && op != iqkvs.OpExists &&
				op != iqkvs.OpScan && op != iqkvs.OpLen && op != iqkvs.OpBytes
			return store.wrap(context.Background(), op, native, isWrite, sent)
		},
		Natives: append(kvtest.DefaultNativeErrors(),
			redis.ErrClosed,
			redis.ErrPoolTimeout,
			redis.ErrPoolExhausted,
			// The server's own replies, which arrive typed as this library's
			// error and are classified from their prefix.
			proto("LOADING Redis is loading the dataset in memory"),
			proto("BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE."),
			proto("MISCONF Errors writing to the AOF file: No space left on device"),
			proto("NOREPLICAS Not enough good replicas to write."),
			proto("BUSYKEY Target key name already exists."),
			proto("OOM command not allowed when used memory > 'maxmemory'"),
			proto("READONLY You can't write against a read only replica"),
			proto("WRONGTYPE Operation against a key holding the wrong kind of value"),
			proto("NOPERM this user has no permissions to run the 'set' command"),
		),
	})
}

// proto builds a server reply the client library's own type assertion accepts.
//
// The library's error type is a string type in an internal package, so a value
// of it cannot be constructed from here. What the classifier asserts is the
// library's exported interface rather than that type, so a value of this
// package's own type reaches exactly the branch a real server reply reaches,
// which is the branch worth fuzzing.
func proto(text string) error { return redisError(text) }

// redisError is a server reply, under this package's own name for it.
//
// It exists because the client library's own type is not constructible from
// outside it. The interface it satisfies is the library's, so a value of this
// type reaches exactly the branch a real server reply reaches.
type redisError string

// Error returns the server's text.
func (e redisError) Error() string { return string(e) }

// RedisError marks this as a reply the server sent rather than a failure of the
// transport, which is the distinction the library's interface exists to make.
func (redisError) RedisError() {}
