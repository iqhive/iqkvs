package redis

import (
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2/server"

	"github.com/iqhive/iqkvs"
)

// TestEveryScriptReadsOnlyKeysAndArgv is the telemetry contract's control rather than a
// style check.
//
// A program that built a command out of a caller's bytes would be this
// repository's version of an injection: a key or a value that happened to spell
// a command would become one. The two rules below make that impossible to write
// by accident. Every command name is a literal in the source, so nothing a
// caller sends can become one, and the only things the program indexes are KEYS
// and ARGV, so nothing reaches it except through the two the protocol separates.
func TestEveryScriptReadsOnlyKeysAndArgv(t *testing.T) {
	for _, rep := range []casRepresentation{repPlain, repEnvelope, repSidecar} {
		for _, script := range scriptsFor(rep).all() {
			t.Run(script.name, func(t *testing.T) {
				for _, at := range callSites(script.source) {
					rest := strings.TrimLeft(script.source[at:], " \t\n")
					if !strings.HasPrefix(rest, "'") {
						t.Errorf("a redis.call at byte %d names its command with something other than a literal: %.40q", at, rest)
					}
				}
				for _, name := range indexedNames(script.source) {
					if name != "KEYS" && name != "ARGV" {
						t.Errorf("the program indexes %q, and the only inputs a script may read are KEYS and ARGV", name)
					}
				}
			})
		}
	}
}

// callSites returns the byte offsets just after each redis.call's opening
// bracket.
func callSites(source string) []int {
	var out []int
	for at := 0; ; {
		found := strings.Index(source[at:], "redis.call(")
		if found < 0 {
			return out
		}
		at += found + len("redis.call(")
		out = append(out, at)
	}
}

// indexedNames returns every identifier the source indexes with a bracket.
func indexedNames(source string) []string {
	var out []string
	for at, c := range source {
		if c != '[' {
			continue
		}
		end := at
		for end > 0 && isIdentifierByte(source[end-1]) {
			end--
		}
		if end == at {
			continue
		}
		out = append(out, source[end:at])
	}
	return out
}

// isIdentifierByte reports a byte that can be part of a Lua name.
func isIdentifierByte(c byte) bool {
	return c == '_' ||
		(c >= 'a' && c <= 'z') ||
		(c >= 'A' && c <= 'Z') ||
		(c >= '0' && c <= '9')
}

// TestTheScannerCanFail is the check that the two rules above can catch
// anything.
//
// A static check written over source that already passes proves nothing until
// it has been shown to fail, and the two defects it exists for are written out
// here rather than left to a reader's imagination.
func TestTheScannerCanFail(t *testing.T) {
	built := "redis.call(ARGV[1], KEYS[1])"
	switch sites := callSites(built); {
	case len(sites) != 1:
		t.Fatalf("the scanner found %d call sites in a program that has one", len(sites))
	default:
		if strings.HasPrefix(strings.TrimLeft(built[sites[0]:], " "), "'") {
			t.Error("the scanner accepted a command name taken from an argument")
		}
	}
	if names := indexedNames("local v = somewhere[1]"); !slices.Contains(names, "somewhere") {
		t.Errorf("the scanner missed an index of %v, so a program reading a global would pass", names)
	}
}

// TestEveryScriptIsSentWithItsDeclaredKeyCount holds the wire to the
// declaration.
//
// The key count is what separates keys from arguments in the protocol, and a
// call that sent the wrong one would read a key as an argument and, in a
// cluster, would send the command to whichever node the first key happened to
// name. Reading it back off the server is the only way to know what was sent.
func TestEveryScriptIsSentWithItsDeclaredKeyCount(t *testing.T) {
	for _, subject := range []casSubject{
		{mode: CASEnvelope, versioning: true},
		{mode: CASSidecar, versioning: true},
		{mode: CASEnvelope},
	} {
		t.Run(subject.name(), func(t *testing.T) {
			h := newHarness(t, configAnswers, defaultSettings())
			store := subject.openCAS(t, h)
			ctx := t.Context()
			// A first pass over every operation, so that the script cache is
			// warm and the record below is the steady state rather than the
			// loading of the programs.
			exerciseEveryScript(t, store)

			sent := h.record(t)
			exerciseEveryScript(t, store)
			counts := map[string]int{}
			for _, script := range scriptsFor(representationOf(subject)).all() {
				counts[script.sha] = script.keys
				counts[script.source] = script.keys
			}

			evaluations := 0
			for _, cmd := range sent.take() {
				if cmd[0] != "EVALSHA" && cmd[0] != "EVAL" {
					continue
				}
				evaluations++
				declared, known := counts[cmd[1]]
				if !known {
					t.Errorf("a program this store did not declare was evaluated")
					continue
				}
				numkeys, err := strconv.Atoi(cmd[2])
				if err != nil {
					t.Errorf("the key count on the wire is %q", cmd[2])
					continue
				}
				if declared != variableKeys && numkeys != declared {
					t.Errorf("a program declaring %d keys was sent with %d", declared, numkeys)
				}
				if len(cmd) < 3+numkeys {
					t.Errorf("the command carries %d arguments and claims %d keys", len(cmd)-3, numkeys)
				}
			}
			if evaluations == 0 {
				t.Fatal("no program was evaluated, so this test decided nothing")
			}
			_ = ctx
		})
	}
}

// representationOf is what a subject stores, which is what decides its
// programs.
func representationOf(s casSubject) casRepresentation {
	switch {
	case !s.versioning:
		return repPlain
	case s.mode == CASEnvelope:
		return repEnvelope
	default:
		return repSidecar
	}
}

// exerciseEveryScript drives one operation of each kind, so that every program
// a candidate has is sent.
func exerciseEveryScript(tb testing.TB, store CASStore) {
	tb.Helper()
	ctx := tb.Context()
	if err := store.Set(ctx, "script-key", []byte("one")); err != nil {
		tb.Fatalf("the set program: %v", err)
	}
	if err := store.(iqkvs.BatchWriter).SetMany(ctx, []iqkvs.SetItem{
		{Key: "script-key", Value: []byte("two")},
	}); err != nil {
		tb.Fatalf("the batch program: %v", err)
	}
	if _, err := store.CompareAndSwapValue(ctx, "script-key", []byte("two"), []byte("three"), iqkvs.WriteOptions{}); err != nil {
		tb.Fatalf("the swap program: %v", err)
	}
	versioned, ok := store.(iqkvs.CompareAndSwapper)
	if !ok {
		return
	}
	reader, _ := store.(iqkvs.VersionedReader)
	current, found, err := reader.GetVersioned(ctx, "script-key")
	if err != nil || !found {
		tb.Fatalf("reading a version: found=%v err=%v", found, err)
	}
	if _, err := versioned.CompareAndDelete(ctx, "script-key", current.Version); err != nil {
		tb.Fatalf("the drop program: %v", err)
	}
}

// TestAScriptedCandidateSurvivesAScriptFlush is the injector the checkpoint
// asks for: SCRIPT FLUSH between two calls.
//
// It is an injector rather than an assertion because the recovery path is the
// one that is never taken in a test that does not force it, and it is the one
// that runs in production the first time a server is restarted underneath a
// running process. What it must do is answer the caller correctly, with one
// extra round trip and no error at all.
func TestAScriptedCandidateSurvivesAScriptFlush(t *testing.T) {
	for _, subject := range casSubjects() {
		t.Run(subject.name(), func(t *testing.T) {
			h := newHarness(t, configAnswers, defaultSettings())
			doubled := subject.drive(t, h)
			store := subject.openCAS(t, h)
			ctx := t.Context()
			if err := store.Set(ctx, "flushed", []byte("before")); err != nil {
				t.Fatal(err)
			}
			if _, err := store.CompareAndSwapValue(ctx, "flushed", []byte("before"), []byte("between"), iqkvs.WriteOptions{}); err != nil {
				t.Fatal(err)
			}
			reloads := store.Metrics().ScriptReloads

			// The injection: every program the server has cached goes, between
			// one call and the next, exactly as a restart or an operator's
			// SCRIPT FLUSH does.
			if err := store.Client().Do(ctx, store.Client().B().ScriptFlush().Build()).Error(); err != nil {
				t.Fatalf("flushing the script cache: %v", err)
			}

			sent := casRecord(t, h, doubled)
			swapped, err := store.CompareAndSwapValue(ctx, "flushed", []byte("between"), []byte("after"), iqkvs.WriteOptions{})
			if err != nil {
				t.Fatalf("the call after the flush failed rather than recovering: %v", err)
			}
			if !swapped {
				t.Fatal("the call after the flush refused a comparison that held")
			}
			value, _, err := store.Get(ctx, "flushed")
			if err != nil || string(value) != "after" {
				t.Fatalf("the value after the recovery is %q: %v", value, err)
			}

			recovered := store.Metrics().ScriptReloads - reloads
			commands := commandNames(sent.take())
			scripted := slices.Contains(commands, "EVALSHA")
			switch {
			case !scripted:
				// The transaction and the native candidates run no cached
				// program at all, and a function is not in the script cache a
				// flush empties, so for those three there is nothing for the
				// flush to lose. They are here to prove that rather than to be
				// excused from it: the call after the flush had to answer
				// correctly, which is asserted above for all five.
				if recovered != 0 {
					t.Errorf("a candidate with no cached programs reported %d reloads", recovered)
				}
			case recovered != 1:
				t.Errorf("the call after the flush reported %d reloads, want one", recovered)
			case !slices.Contains(commands, "EVAL"):
				t.Errorf("the recovery did not send the program's source: %v", commands)
			}
		})
	}
}

// TestTheFunctionModeReportsAMissingLibraryRatherThanLoadingIt decides the rule
// the read-only diagnostics rule makes of candidate (c).
//
// Loading a library is provisioning, and a driver that loaded one at the first
// failed call would be changing a server it was asked to talk to. What it does
// instead is report what the server said and name the step an operator has to
// perform. The library's absence here is the emulator's rather than a fixture:
// it has no Redis Functions at all.
func TestTheFunctionModeReportsAMissingLibraryRatherThanLoadingIt(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	sent := functionsLoaded(t, h)
	store := casSubject{mode: CASFunction}.openCAS(t, h)
	sent.take()

	_, err := store.CompareAndSwapValue(t.Context(), "absent", []byte("old"), []byte("new"), iqkvs.WriteOptions{})
	if err == nil {
		t.Fatal("a call against a server with no function answered as though it had one")
	}
	recorded := sent.take()
	commands := make([]string, 0, len(recorded))
	var calls [][]string
	for _, cmd := range recorded {
		commands = append(commands, cmd[0])
		if cmd[0] == "FCALL" {
			calls = append(calls, cmd)
		}
	}
	if slices.Contains(commands, "FUNCTION") {
		t.Errorf("the driver issued a FUNCTION command after a failed call, which is the provisioning principle 16 forbids: %v", commands)
	}
	if len(calls) != 1 {
		t.Fatalf("the call sent %d FCALLs: %v", len(calls), commands)
	}
	if calls[0][1] != scriptsFor(repPlain).swap.name {
		t.Errorf("the call named the function %q", calls[0][1])
	}
	if calls[0][2] != "1" {
		t.Errorf("the call declared %q keys, want one", calls[0][2])
	}
}

// TestTheFunctionModeNeedsTheProbe holds the mode to section 4's rule that an
// unprobed fact is unknown.
//
// A store that assumed the library was there would advertise a capability on an
// assumption, which is the defect this phase is mostly about.
func TestTheFunctionModeNeedsTheProbe(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	functionsLoaded(t, h)
	_, err := OpenCAS(t.Context(), h.config(), WithCAS(CASFunction), WithProbe(false))
	if !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Fatalf("opening the function mode without a probe gave %v, want a refusal naming the probe", err)
	}
	if !strings.Contains(err.Error(), "probe") {
		t.Errorf("the refusal does not say what is missing: %v", err)
	}
}

// TestTheFunctionModeRefusesAServerWithoutTheLibrary is the other half: a
// server that answered and does not have it.
func TestTheFunctionModeRefusesAServerWithoutTheLibrary(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	_, err := OpenCAS(t.Context(), h.config(), WithCAS(CASFunction))
	if !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Fatalf("opening against a server with no library gave %v, want a refusal", err)
	}
	if !strings.Contains(err.Error(), "FUNCTION LOAD") {
		t.Errorf("the refusal does not name the step an operator has to perform: %v", err)
	}
}

// TestTheFunctionModeRefusesALibraryFromAnEarlierRelease decides what a server
// nobody has loaded this release's library onto does.
//
// The functions there have the names this store calls and would answer, with the
// version rules that library was written with. Opening over it would state a
// version's promise and leave somebody else's program to keep it.
func TestTheFunctionModeRefusesALibraryFromAnEarlierRelease(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	h.recordAnswering(t, func(peer *server.Peer, cmd string, _ []string) bool {
		if cmd != "FUNCTION" {
			return false
		}
		peer.WriteLen(1)
		writeFunctionLibrary(peer, "")
		return true
	})
	_, err := OpenCAS(t.Context(), h.config(), WithCAS(CASFunction), WithVersioning())
	if !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Fatalf("opening over an earlier release's library gave %v, want a refusal", err)
	}
	if !strings.Contains(err.Error(), "FUNCTION LOAD REPLACE") {
		t.Errorf("the refusal does not name the step an operator has to perform: %v", err)
	}
}

// TestTheFunctionLibraryIsTheSameProgramsAsTheScripts is what makes candidate
// (c) a comparison of delivery rather than of algorithm.
//
// If the library carried its own copy of the logic, the two rows of B-RD-03
// would differ by whatever the two copies had drifted into. It carries the same
// bytes, and this is what holds it to that.
func TestTheFunctionLibraryIsTheSameProgramsAsTheScripts(t *testing.T) {
	library := FunctionLibrary()
	if !strings.HasPrefix(library, "#!lua name="+functionLibraryName) {
		t.Error("the library does not declare its name in the shebang the loader requires")
	}
	scripts := append(scriptsFor(repSidecar).all(), scriptsFor(repPlain).all()...)
	for _, script := range scripts {
		if !strings.Contains(library, script.source) {
			t.Errorf("the library does not carry %s byte for byte, so the function mode runs different code from the script mode", script.name)
		}
		if !strings.Contains(library, "redis.register_function{function_name='"+script.name+"'") {
			t.Errorf("the library does not register %s, so the function mode would call something that is not there", script.name)
		}
	}
}
