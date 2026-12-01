package main

import (
	"bytes"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/drivers/standard"
	"github.com/iqhive/iqkvs/dsn"
)

// The credential every test drives, distinctive enough that finding it in
// output is not a parsing question.
const (
	testPassword = "hunter2andthensome"
	testDSN      = "redis://app:" + testPassword + "@127.0.0.1:1/0"
)

// memoryDSN is a store that needs nothing started, which is what lets every
// verb be exercised inside make verify.
const memoryDSN = "memory://readmostly?entries=64"

// invoke runs the tool with its output captured, which is what makes the
// credential assertions possible at all: a program whose output went straight
// to the process's own descriptors could not be asked what it printed.
func invoke(t *testing.T, env map[string]string, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	for k, v := range env {
		t.Setenv(k, v)
	}
	if _, ok := env[dsnEnv]; !ok {
		t.Setenv(dsnEnv, "")
	}
	var out, errs bytes.Buffer
	code = run(t.Context(), args, &out, &errs)
	return code, out.String(), errs.String()
}

// TestTheVerbsAreSectionFourteensAndCarryNoConformanceVerb keeps the prior
// question answered after the people who answered it have gone.
//
// The tool cannot run kvtest.Conformance and no amount of care makes it
// possible: the entry point takes a concrete *testing.T, testing.TB carries an
// unexported method no package outside testing can implement, and
// testing.MainStart's first parameter is an unexported interface naming an
// unexported type. Inverting the suite into a reporter-driven engine is a
// rewrite of the suite rather than a wrapper around it.
//
// The prior question is whether such a check belongs here, and it does not:
// the API contract's verb list has none and the design asks for none from this
// tool anywhere else. So the tool ships none, and the word does not appear in
// its verbs or its help.
func TestTheVerbsAreSectionFourteensAndCarryNoConformanceVerb(t *testing.T) {
	want := []string{"bench-smoke", "delete", "describe", "exists", "get", "ping", "scan", "set"}
	got := verbNames()
	sort.Strings(got)
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Errorf("the verbs are %v, and section 36's are %v", got, want)
	}

	_, _, help := invoke(t, nil, "-h")
	if strings.Contains(strings.ToLower(help), "conformance") {
		t.Errorf("the help mentions conformance:\n%s", help)
	}
	for _, verb := range want {
		if !strings.Contains(help, verb) {
			t.Errorf("the help does not list %q:\n%s", verb, help)
		}
	}
}

// TestTheHelpSaysWhatTheToolWillNotDo, because a refusal a user meets without
// warning reads as a defect.
func TestTheHelpSaysWhatTheToolWillNotDo(t *testing.T) {
	_, _, help := invoke(t, nil, "-h")
	for _, want := range []string{
		"never empties",
		"provisions nothing",
		"native client",
		"-allow-nonlocal",
		"shell history",
	} {
		if !strings.Contains(help, want) {
			t.Errorf("the help does not mention %q:\n%s", want, help)
		}
	}
}

// TestEveryVerbAgainstAStoreThatNeedsNothing exercises each subcommand against
// a store that keeps its state between invocations, so that the sequence is the
// one an operator actually types.
//
// The file driver rather than a memory engine, because each invocation opens
// its own store and an in-process map would be empty every time: get would miss
// what set had just written and scan would have nothing to enumerate, which
// would make the whole table assert that the tool starts up.
func TestEveryVerbAgainstAStoreThatNeedsNothing(t *testing.T) {
	env := map[string]string{dsnEnv: fileDSN(t.TempDir())}

	steps := []struct {
		name  string
		args  []string
		wants string
	}{
		{name: "ping", args: []string{"ping"}, wants: "ok"},
		{name: "describe", args: []string{"describe"}, wants: `"driver"`},
		{name: "get-miss", args: []string{"get", "k"}, wants: "(miss)"},
		{name: "exists-false", args: []string{"exists", "k"}, wants: "false"},
		{name: "set", args: []string{"set", "k", "v"}, wants: "ok"},
		{name: "get-hit", args: []string{"get", "k"}, wants: "v"},
		{name: "exists-true", args: []string{"exists", "k"}, wants: "true"},
		{name: "scan", args: []string{"scan"}, wants: "k"},
		{name: "scan-values", args: []string{"-values", "scan"}, wants: "v"},
		{name: "set-ttl", args: []string{"-ttl", "1h", "set", "t", "v"}, wants: "ok"},
		{name: "bench-smoke", args: []string{"-limit", "8", "bench-smoke"}, wants: "per pair"},
		{name: "delete", args: []string{"delete", "k"}, wants: "ok"},
		{name: "get-after-delete", args: []string{"get", "k"}, wants: "(miss)"},
	}
	for _, step := range steps {
		code, out, errs := invoke(t, env, step.args...)
		if code != exitOK {
			t.Fatalf("%s exited %d: %s", step.name, code, errs)
		}
		if !strings.Contains(out, step.wants) {
			t.Errorf("%s printed %q, which does not contain %q", step.name, out, step.wants)
		}
	}
}

// TestDescribePrintsEveryFieldDriverReportsSixthItemNames, and prints it through
// the rendering the capability matrix is generated from rather than one of its
// own.
//
// The two are the same shape of answer about different deployments: the matrix
// says what a named backend answered on a named day, and this says what the
// cluster in front of an operator answers under their own configuration, which
// is what a backend-configured retention or an unknown durability depends on.
func TestDescribePrintsEveryFieldDriverReportsSixthItemNames(t *testing.T) {
	env := map[string]string{dsnEnv: fileDSN(t.TempDir())}
	code, out, errs := invoke(t, env, "describe")
	if code != exitOK {
		t.Fatalf("describe exited %d: %s", code, errs)
	}
	for _, want := range []string{
		`"driver"`, `"implementation"`, `"profile"`, `"probed"`, `"capabilities"`,
		`"retention"`, `"durability"`, `"consistency"`, `"atomicity"`, `"ordering"`,
		`"expiration"`, `"counter_encoding"`, `"txn_isolation"`,
		`"ttl"`, `"scan"`, `"watch"`, `"limits"`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("describe does not print %s:\n%s", want, out)
		}
	}
	// Every capability carries its support level rather than a bare presence,
	// which is the half of item 6 a boolean would lose.
	if !strings.Contains(out, "native") && !strings.Contains(out, "emulated") {
		t.Errorf("no capability carries a support level:\n%s", out)
	}
}

// TestAWriteAgainstAnAddressThatIsNotOnThisMachineIsRefused, and the same call
// against loopback is not, so that the refusal is known to be about the address
// rather than about the verb.
func TestAWriteAgainstAnAddressThatIsNotOnThisMachineIsRefused(t *testing.T) {
	// A store that is distributed and unreachable. What is being decided is
	// which branch the tool takes before it writes, so the address never has to
	// answer.
	remote := map[string]string{dsnEnv: "redis://cache.example:6379/0?dialtimeout=50ms&healthtimeout=50ms"}
	loopback := map[string]string{dsnEnv: "redis://127.0.0.1:1/0?dialtimeout=50ms&healthtimeout=50ms"}

	for name, args := range map[string][]string{
		"set":         {"set", "k", "v"},
		"delete":      {"delete", "k"},
		"bench-smoke": {"-limit", "1", "bench-smoke"},
	} {
		t.Run(name, func(t *testing.T) {
			code, _, errs := invoke(t, remote, args...)
			if code != exitMisused {
				t.Errorf("a write against an address that is not on this machine exited %d: %s", code, errs)
			}
			if !strings.Contains(errs, "-allow-nonlocal") {
				t.Errorf("the refusal does not say what to do about it: %s", errs)
			}

			// The same call against loopback reaches the store, which is not
			// listening, so it fails for the store's reason rather than this
			// tool's. That is what makes the refusal above about the address.
			_, _, errs = invoke(t, loopback, args...)
			if strings.Contains(errs, "-allow-nonlocal") {
				t.Errorf("a write against loopback was refused as non-local: %s", errs)
			}
		})
	}
}

// TestAStoreWhoseCallsDoNotLeaveTheProcessIsAlwaysLocal, which is what makes
// the tool usable against memory, null and a file with no flag.
func TestAStoreWhoseCallsDoNotLeaveTheProcessIsAlwaysLocal(t *testing.T) {
	for name, raw := range map[string]string{
		"memory": memoryDSN,
		"null":   "null://",
		"file":   fileDSN(t.TempDir()),
	} {
		t.Run(name, func(t *testing.T) {
			code, _, errs := invoke(t, map[string]string{dsnEnv: raw}, "set", "k", "v")
			if code != exitOK {
				t.Errorf("writing to %s exited %d: %s", name, code, errs)
			}
		})
	}
}

// TestThereIsNoVerbThatEmptiesAStore. No clear, no flush, no drop, whatever
// flags might guard one.
func TestThereIsNoVerbThatEmptiesAStore(t *testing.T) {
	for _, name := range verbNames() {
		for _, forbidden := range []string{"clear", "flush", "drop", "truncate", "flushall", "flushdb"} {
			if strings.Contains(name, forbidden) {
				t.Errorf("the tool has a verb named %q", name)
			}
		}
	}
	for _, name := range []string{"clear", "flush", "drop"} {
		code, _, _ := invoke(t, map[string]string{dsnEnv: memoryDSN}, name)
		if code != exitMisused {
			t.Errorf("the verb %q did something", name)
		}
	}
}

// TestNoVerbAndNoFailurePathPrintsACredential extends to a whole process's
// output the discipline each driver's Config is held to over one value.
func TestNoVerbAndNoFailurePathPrintsACredential(t *testing.T) {
	// The second string carries its credential as a userinfo with no password,
	// which is how a NATS token is written and which some schemes read as the
	// credential itself; the redaction every error goes through removes it
	// whole.
	for name, raw := range map[string]string{
		"APasswordInTheUserinfo":  testDSN,
		"AUserinfoWithNoPassword": "redis://" + testPassword + "@127.0.0.1:1/0",
	} {
		t.Run(name, func(t *testing.T) { noVerbPrints(t, raw) })
	}
}

// noVerbPrints runs every verb against a connection string carrying
// testPassword and searches what the tool printed for it.
func noVerbPrints(t *testing.T, raw string) {
	env := map[string]string{dsnEnv: raw}
	for name, args := range map[string][]string{
		// Every verb, against an address nothing is listening on, so that each
		// of them fails and the failure is what is searched.
		"get":         {"get", "k"},
		"set":         {"set", "k", "v", "-allow-nonlocal"},
		"delete":      {"delete", "k", "-allow-nonlocal"},
		"exists":      {"exists", "k"},
		"scan":        {"scan"},
		"ping":        {"ping"},
		"describe":    {"describe"},
		"bench-smoke": {"bench-smoke", "-limit", "1", "-allow-nonlocal"},
		// And the paths that fail before anything is opened.
		"unknown-verb":  {"nosuchverb"},
		"bad-arguments": {"get"},
	} {
		t.Run(name, func(t *testing.T) {
			_, out, errs := invoke(t, env, reorder(args)...)
			for stream, text := range map[string]string{"stdout": out, "stderr": errs} {
				// The text is not printed. This assertion fires exactly when
				// it holds a credential, so quoting it would be quoting a
				// credential by construction, and a test log is read by more
				// people than a production log. What is reported instead is
				// the stream, the verb and how long the text was.
				if strings.Contains(text, testPassword) {
					t.Errorf("the credential reached %s under %s, in %d bytes of output",
						stream, name, len(text))
				}
				if strings.Contains(text, raw) {
					t.Errorf("the whole connection string reached %s under %s, in %d bytes of output",
						stream, name, len(text))
				}
			}
		})
	}
}

// reorder puts the flags in front of the verb, which is what the flag package
// requires and what a table of verbs-with-flags would otherwise get wrong.
func reorder(args []string) []string {
	var flags, rest []string
	for i := range args {
		if strings.HasPrefix(args[i], "-") {
			flags = append(flags, args[i])
			continue
		}
		rest = append(rest, args[i])
	}
	return append(flags, rest...)
}

// TestAConnectionStringOnTheCommandLineNeedsTheAcknowledgement.
func TestAConnectionStringOnTheCommandLineNeedsTheAcknowledgement(t *testing.T) {
	code, _, errs := invoke(t, nil, "-dsn", memoryDSN, "get", "k")
	if code != exitMisused {
		t.Errorf("a connection string on the command line was accepted without the acknowledgement: %d %s", code, errs)
	}
	if !strings.Contains(errs, "process table") {
		t.Errorf("the refusal does not say why: %s", errs)
	}

	code, _, errs = invoke(t, nil, "-dsn", memoryDSN, "-dsn-on-command-line", "get", "k")
	if code != exitOK {
		t.Errorf("the acknowledged form was refused: %d %s", code, errs)
	}
}

// TestTheConnectionStringCanComeFromAFile, which is the form that leaves
// nothing in the shell history and nothing in the process table.
func TestTheConnectionStringCanComeFromAFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dsn")
	if err := os.WriteFile(path, []byte(memoryDSN+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	code, _, errs := invoke(t, nil, "-dsn-file", path, "ping")
	if code != exitOK {
		t.Errorf("a connection string from a file was refused: %d %s", code, errs)
	}
}

// TestWithNoConnectionStringAtAllTheToolSaysWhereToPutOne.
func TestWithNoConnectionStringAtAllTheToolSaysWhereToPutOne(t *testing.T) {
	code, _, errs := invoke(t, nil, "get", "k")
	if code != exitMisused {
		t.Errorf("the tool ran with no connection string: %d", code)
	}
	if !strings.Contains(errs, dsnEnv) {
		t.Errorf("the refusal does not name the environment variable: %s", errs)
	}
}

// TestEverySchemeTheBundleClaimsIsClassified makes a driver joining the bundle
// a decision here rather than a default.
//
// The locality rule reads the scheme, because the host position means different
// things — an address for a remote driver, a selector for memory, the first
// segment of a relative path for a file. A scheme this tool has never heard of
// is treated as remote, which is the direction to fail in; this is what stops
// that default from being how a new in-process store gets classified.
func TestEverySchemeTheBundleClaimsIsClassified(t *testing.T) {
	remote := map[string]bool{
		"redis": true, "rediss": true, "redis-sentinel": true, "rediss-sentinel": true,
		"redis-cluster": true, "rediss-cluster": true,
		"memcached": true, "memcacheds": true, "etcd": true, "etcds": true,
	}
	for _, scheme := range standard.Schemes() {
		switch {
		case inProcess()[scheme] && remote[scheme]:
			t.Errorf("the scheme %q is classified both ways", scheme)
		case inProcess()[scheme], remote[scheme]:
		default:
			t.Errorf("the bundle claims %q and this tool classifies it as neither in-process nor "+
				"remote; decide which it is, because the locality rule reads the scheme", scheme)
		}
	}
}

// TestAnUnknownSchemeIsTreatedAsRemote, which is the direction to fail in.
func TestAnUnknownSchemeIsTreatedAsRemote(t *testing.T) {
	u, err := dsn.Parse("nosuchscheme://somewhere.example")
	if err != nil {
		t.Fatal(err)
	}
	if isLocal(u) {
		t.Error("a scheme this tool has never heard of was treated as local")
	}
}

// TestALoopbackAddressIsLocalAndAColleaguesIsNot, over the shapes an address
// takes.
func TestALoopbackAddressIsLocalAndAColleaguesIsNot(t *testing.T) {
	for raw, want := range map[string]bool{
		"redis://127.0.0.1:6379/0":                true,
		"redis://localhost:6379/0":                true,
		"redis://[::1]:6379/0":                    true,
		"redis://cache.example:6379/0":            false,
		"redis://10.0.0.1:6379/0":                 false,
		"redis-cluster://127.0.0.1:1,127.0.0.2:2": true,
		// One loopback and one somebody else's is a string that reaches
		// somebody else's.
		"redis-cluster://127.0.0.1:1,cache.example:2": false,
	} {
		u, err := dsn.Parse(raw)
		if err != nil {
			t.Fatalf("parsing %q: %v", raw, err)
		}
		if got := isLocal(u); got != want {
			t.Errorf("%q is reported local=%v", raw, got)
		}
	}
}

// fileDSN is the connection string of a file store in dir. A Windows path
// such as C:\Users\x goes in as file:///C:/Users/x, the form driver/file
// reads: pasted after file:// as it stands, its backslashes and drive letter
// make a string no URL parser takes.
func fileDSN(dir string) string {
	p := filepath.ToSlash(dir)
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	return "file://" + p
}
