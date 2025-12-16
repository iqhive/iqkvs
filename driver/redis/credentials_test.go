package redis

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
)

// The credential every test in this file looks for.
//
// It is one value, written once, so that a test that forgot to look for it in
// one more place is a test that names the same string as the rest.
const (
	testUser     = "iqkvs-user"
	testPassword = "hunter2-correct-horse-battery-staple"
)

// describeRendering says what a rendering was and how long it came out,
// without printing it.
//
// It exists for one construction, which a reader found in about forty places in
// this tree:
//
//	if strings.Contains(got, secret) {
//		t.Errorf("... %q", got)
//	}
//
// The message fires exactly when the text under suspicion carries the
// credential, so quoting the text quotes a credential by construction. It is
// not a theoretical hole: disabling the redaction branch in
// internal/driverutil/render.go made four such messages print a whole
// configuration, each line carrying a password and a private key in clear. A
// test log is read by more people than a production log, so the telemetry contract's rule
// does not stop at production.
//
// What a reader needs instead of the text is which rendering it was, what
// produced it and how long it came out, which is enough to run the same line
// again under a debugger and look at the result themselves. The length is the
// part that tells a leak from an empty string, and it is the part a diff needs:
// a rendering that grew by the length of the credential is a redaction that did
// nothing.
func describeRendering(what, rendered string) string {
	return fmt.Sprintf("%s came out %d bytes long and is not printed here, because this failure fires exactly when it carries the credential", what, len(rendered))
}

// renderingFor quotes a rendering when it is safe to quote and describes it
// when it is not.
//
// It is the other half of [describeRendering], and it exists so that closing
// the leak does not cost every message its usefulness. Most of these checks
// have two failures behind one rendering: the credential survived, and a field
// an operator reads went missing. The second is an ordinary disagreement about
// text and a reader wants the text; the first must never print. So the text is
// searched for each credential the caller names, and it is quoted only when it
// carries none of them.
func renderingFor(what, rendered string, secrets ...string) string {
	for _, secret := range secrets {
		if secret != "" && strings.Contains(rendered, secret) {
			return describeRendering(what, rendered)
		}
	}
	return fmt.Sprintf("%s is %q", what, rendered)
}

// unknownCommand is the error a server sends for a command it does not have.
//
// It quotes the arguments it did not understand, truncated, which is what makes
// it the one shape that carries a credential back to the client: the handshake
// is the single exchange where the password is an argument. Redis sends exactly
// this, and so do several protocol proxies and managed services, which is why
// this driver already has a branch for the shape.
func unknownCommand(name string, args []string, truncate int) string {
	quoted := make([]string, 0, len(args))
	for _, arg := range args {
		if truncate > 0 && len(arg) > truncate {
			arg = arg[:truncate]
		}
		quoted = append(quoted, "'"+arg+"'")
	}
	return "ERR unknown command '" + name + "', with args beginning with: " + strings.Join(quoted, ", ") + ","
}

// quotesTheHandshake is a server that does not understand the commands the
// client library authenticates with and says so by quoting them.
func quotesTheHandshake(truncate int) func(*server.Peer, string, []string) bool {
	return func(c *server.Peer, cmd string, args []string) bool {
		switch strings.ToUpper(cmd) {
		case "HELLO", "AUTH":
			c.WriteError(unknownCommand(strings.ToUpper(cmd), args, truncate))
			return true
		}
		return false
	}
}

// TestOpenCarriesNoCredentialWhenTheServerQuotesTheHandshake is the leak this
// file exists for.
//
// The client library authenticates with HELLO and falls back to AUTH, so the
// password is an argument of the one command that can fail before anything else
// runs. A server that answers by quoting the arguments hands it to whoever logs
// the error, and Open used to put the client library's error into the returned
// one verbatim.
//
// The truncated row is the same defect one step further on: the real server
// cuts each quoted argument short, so the text can carry a prefix of the
// password rather than the whole of it, and a scrub that looked only for the
// whole would leave the prefix in the log.
func TestOpenCarriesNoCredentialWhenTheServerQuotesTheHandshake(t *testing.T) {
	for _, row := range []struct {
		name     string
		password string
		truncate int
	}{
		{name: "TheWholeCredential", password: testPassword},
		{name: "ACredentialTheServerTruncated", password: strings.Repeat(testPassword, 8), truncate: 128},
	} {
		t.Run(row.name, func(t *testing.T) {
			mr := miniredis.RunT(t)
			mr.Server().SetPreHook(func(c *server.Peer, cmd string, args ...string) bool {
				return quotesTheHandshake(row.truncate)(c, cmd, args)
			})

			store, err := Open(t.Context(), Config{
				Addrs:         []string{mr.Addr()},
				Username:      testUser,
				Password:      row.password,
				DialTimeout:   time.Second,
				HealthTimeout: time.Second,
			})
			if store != nil {
				_ = store.Close()
			}
			if err == nil {
				t.Fatal("the store opened against a server that refused the handshake")
			}
			assertNoCredential(t, err, row.password)
			// The error still says what happened, which is what stops the scrub
			// from being a way of losing the diagnosis.
			if !strings.Contains(err.Error(), "unknown command") {
				t.Errorf("the error no longer says what the server answered: %v", err)
			}
			var opErr *iqkvs.OpError
			if !errors.As(err, &opErr) || opErr.Operation != iqkvs.OpOpen {
				t.Errorf("the error is not an *OpError naming Open: %v", err)
			}
		})
	}
}

// TestAnOperationCarriesNoCredentialWhenTheServerQuotesTheHandshake covers the
// same reply reached through a call rather than through the constructor.
//
// The client library opens connections when it needs them and authenticates
// each one, so the handshake's own failure can arrive as the answer to an
// ordinary read long after Open returned. The scrub is therefore in the
// wrapping every operation shares rather than in the constructor alone.
func TestAnOperationCarriesNoCredentialWhenTheServerQuotesTheHandshake(t *testing.T) {
	mr := miniredis.RunT(t)
	mr.RequireUserAuth(testUser, testPassword)

	store, err := Open(t.Context(), Config{
		Addrs:               []string{mr.Addr()},
		Username:            testUser,
		Password:            testPassword,
		DialTimeout:         time.Second,
		HealthTimeout:       time.Second,
		PipelineConnections: 1,
	})
	if err != nil {
		t.Fatalf("opening against a server that wants the password: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	mr.Server().SetPreHook(func(c *server.Peer, cmd string, args ...string) bool {
		if strings.ToUpper(cmd) != "GET" {
			return false
		}
		// The server answers the read with the handshake's own refusal, which
		// is what a connection that re-authenticated under the call produces.
		c.WriteError(unknownCommand("AUTH", []string{testUser, testPassword}, 0))
		return true
	})

	_, _, err = store.Get(t.Context(), "k")
	if err == nil {
		t.Fatal("the read succeeded against a server that refused it")
	}
	assertNoCredential(t, err, testPassword)
}

// TestTheProbeReportCarriesNoCredential covers the third place the same reply
// can arrive.
//
// The probe's report is printed by operators, which is the whole reason it
// exists, so an error collected into it is an error about to be logged. The
// reply here is a failure rather than a refusal, because a refusal is recorded
// in the report by the name of the command and the server's text is dropped, so
// a refusal could not carry anything out; what reaches the report's errors is
// the diagnostic that failed for some other reason, and a proxy that answers a
// command it cannot forward by quoting the connection's traffic is one of them.
func TestTheProbeReportCarriesNoCredential(t *testing.T) {
	mr := miniredis.RunT(t)
	mr.RequireUserAuth(testUser, testPassword)
	mr.Server().SetPreHook(func(c *server.Peer, cmd string, args ...string) bool {
		if strings.ToUpper(cmd) != "CONFIG" {
			return false
		}
		c.WriteError("ERR Protocol error: cannot forward CONFIG on a connection that sent AUTH " +
			testUser + " " + testPassword)
		return true
	})

	store, err := Open(t.Context(), Config{
		Addrs:         []string{mr.Addr()},
		Username:      testUser,
		Password:      testPassword,
		DialTimeout:   time.Second,
		HealthTimeout: time.Second,
	})
	if err != nil {
		t.Fatalf("opening: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	report := store.ProbeReport()
	if len(report.Errors) == 0 {
		t.Fatalf("the probe collected no error, so this test decides nothing: %+v", report)
	}
	for _, reportErr := range report.Errors {
		assertNoCredential(t, reportErr, testPassword)
	}
	if rendered := fmt.Sprint(report); strings.Contains(rendered, testPassword) {
		t.Error("printing the probe report writes the password; " +
			describeRendering("the report printed with fmt.Sprint", rendered))
	}
}

// TestAnErrorThatCarriesNoCredentialKeepsItsChain is the limit of the scrub.
//
// Replacing an error rather than wrapping it is what keeps the credential out
// of a chain somebody unwraps, and it would be a poor trade if it happened to
// every error: the error-classification contract requires that errors.As still reach the client
// library's own type. So the text is compared before anything is replaced, and
// an error that carried no credential is returned exactly as it was, which is
// every error this driver produces except the one shape above.
func TestAnErrorThatCarriesNoCredentialKeepsItsChain(t *testing.T) {
	mr := miniredis.RunT(t)
	mr.RequireUserAuth(testUser, testPassword)

	store, err := Open(t.Context(), Config{
		Addrs:         []string{mr.Addr()},
		Username:      testUser,
		Password:      testPassword,
		DialTimeout:   time.Second,
		HealthTimeout: time.Second,
	})
	if err != nil {
		t.Fatalf("opening: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	ctx := t.Context()
	if err := store.Set(ctx, "counter", []byte("not a number")); err != nil {
		t.Fatal(err)
	}
	_, err = store.Increment(ctx, "counter", 1, 0)
	if !errors.Is(err, iqkvs.ErrNotAnInteger) {
		t.Fatalf("incrementing a value that is not a number returned %v", err)
	}
	if !errors.As(err, new(*rueidis.RedisError)) {
		t.Errorf("the server's own error did not survive a store that has a password configured: %v", err)
	}
}

// TestScrubbedTextReplacesEveryRunItFinds is the unit the three tests above
// depend on.
//
// Each row is a shape the text can carry the credential in, and the last two
// are the reason the search is for runs rather than for the whole: a server
// truncates what it quotes, and a reply can quote it twice at two lengths.
func TestScrubbedTextReplacesEveryRunItFinds(t *testing.T) {
	secret := "0123456789abcdef"
	for _, row := range []struct {
		name    string
		text    string
		want    string
		changed bool
	}{
		{
			name: "NothingToDo",
			text: "ERR unknown command 'PING'",
			want: "ERR unknown command 'PING'",
		},
		{
			name:    "TheWholeCredential",
			text:    "args beginning with: 'u', '0123456789abcdef',",
			want:    "args beginning with: 'u', '***',",
			changed: true,
		},
		{
			name:    "APrefixTheServerTruncated",
			text:    "args beginning with: 'u', '0123456789ab',",
			want:    "args beginning with: 'u', '***',",
			changed: true,
		},
		{
			name:    "TwoQuotationsOfDifferentLengths",
			text:    "'0123456789abcdef' and later '0123456789ab'",
			want:    "'***' and later '***'",
			changed: true,
		},
		{
			name: "ARunTooShortToBeWorthMatching",
			text: "the reply began with 0123",
			want: "the reply began with 0123",
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			got, changed := scrubText(row.text, []string{secret})
			switch {
			case got == row.want:
			case strings.Contains(got, secret):
				// The one branch that must not quote what it found. A scrubbed
				// text still carrying the credential is exactly the failure
				// this row exists to catch, so printing it would write the
				// credential into the log of the test that caught it. The row
				// name says which shape was fed in and the expectation is two
				// lines up, so a reader has everything but the leak itself.
				t.Errorf("the scrub left the credential in the text; %s",
					describeRendering("the scrubbed text", got))
			default:
				// Safe to quote: the credential is not in it, so this is an
				// ordinary disagreement about how a scrubbed text should read.
				t.Errorf("the text became %q, want %q", got, row.want)
			}
			if changed != row.changed {
				t.Errorf("the scrub reported changed=%v, want %v", changed, row.changed)
			}
		})
	}

	// A configuration with no password scrubs nothing, which is what keeps the
	// cost of this off every driver that does not authenticate.
	if err := (Config{}).scrub(errors.New("ERR something")); err == nil || err.Error() != "ERR something" {
		t.Errorf("a configuration with no password changed an error: %v", err)
	}
}

// leakedRun is the length of a piece of a credential that this file counts as a
// leak.
//
// Looking for the whole password is the check that cannot fail: a server
// truncates what it quotes, so the text carries a piece of the credential and a
// test comparing against the whole of it passes over the leak it was written to
// find. The number is written here rather than taken from the driver, so that a
// change to the driver's own floor does not quietly change what this asserts;
// it is longer than that floor, which makes this a lower bound on the rule
// rather than a restatement of it.
const leakedRun = 16

// assertNoCredential fails when any recognisable piece of the password appears
// in an error or in anything it can be unwrapped to.
//
// The whole chain rather than the outermost message, because an error that can
// be unwrapped is an error somebody prints: a handler that logs err.Error() and
// one that logs the cause it reached with errors.As are both ordinary, and the
// rule this repository makes is about the error rather than about one rendering
// of it.
func assertNoCredential(tb testing.TB, err error, password string) {
	tb.Helper()
	carries := func(text string) bool {
		if len(password) <= leakedRun {
			return strings.Contains(text, password)
		}
		for at := 0; at+leakedRun <= len(password); at++ {
			if strings.Contains(text, password[at:at+leakedRun]) {
				return true
			}
		}
		return false
	}
	var walk func(error, int)
	walk = func(err error, depth int) {
		if err == nil || depth > 16 {
			return
		}
		if carries(err.Error()) {
			tb.Errorf("an error at depth %d carries a piece of the password: %T", depth, err)
		}
		// The chain is walked by hand rather than with errors.As, because what
		// is wanted is every error in it rather than one of a known type, and
		// an error can join two chains at once.
		if single, ok := err.(interface{ Unwrap() error }); ok {
			walk(single.Unwrap(), depth+1)
		}
		if several, ok := err.(interface{ Unwrap() []error }); ok {
			for _, each := range several.Unwrap() {
				walk(each, depth+1)
			}
		}
	}
	walk(err, 0)
}
