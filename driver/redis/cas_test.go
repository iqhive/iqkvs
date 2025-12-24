package redis

import (
	"errors"
	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// TestCASConformance is the fairness clause: one conformance run drives all
// five candidates, for the capabilities each of them claims.
//
// One run rather than five suites is the whole point. The capabilities differ
// between the candidates, and the suite already tests exactly what a store
// advertises, so a candidate that keeps no version runs the value comparison
// and not the version cases, and a candidate that keeps a version runs both and
// does not run the counter. A defect in the code above the seam fails every
// row, which is what makes a difference between two rows a difference between
// the strategies.
func TestCASConformance(t *testing.T) {
	for _, subject := range casSubjects() {
		t.Run(subject.name(), func(t *testing.T) {
			h := newHarness(t, configAnswers, defaultSettings())
			subject.drive(t, h)
			if owed := subject.owed(); owed != "" {
				// The candidate runs, and what this run is not evidence about
				// is said here rather than being left for a reader of the
				// summary line to assume.
				t.Log("driven against a double: " + owed)
			}
			kvtest.Conformance(t, subject.factory(h), kvtest.WithClock(clock{server: h.server}))
		})
	}
}

// TestCASCapabilitiesAreWhatTheStrategyCanHonour holds each candidate's
// descriptor to the shape of the store it produced.
//
// It is the check the three rounds of review on this driver's first half asked
// for: a capability advertised that the store cannot honour is the defect, and
// the only way to be sure is to compare what the descriptor says with what the
// method set does, both ways round, for every candidate.
func TestCASCapabilitiesAreWhatTheStrategyCanHonour(t *testing.T) {
	for _, subject := range casSubjects() {
		t.Run(subject.name(), func(t *testing.T) {
			h := newHarness(t, configAnswers, defaultSettings())
			subject.drive(t, h)
			store := subject.openCAS(t, h)

			if err := iqkvs.CheckDescriptorConsistency(store); err != nil {
				t.Errorf("the descriptor and the method set disagree: %v", err)
			}
			desc := store.Descriptor()
			if !desc.Capabilities.Has(iqkvs.CapValueCAS) {
				t.Error("a compare-and-swap store does not advertise the value comparison")
			}
			if got := desc.Capabilities.Has(iqkvs.CapVersion); got != subject.versioning {
				t.Errorf("the version capability is %v and versioning is %v", got, subject.versioning)
			}
			if subject.versioning && desc.Capabilities.Has(iqkvs.CapCounter) {
				t.Error("a versioned store advertises the counter, which no version can be moved on by")
			}
			if !subject.versioning && !desc.Capabilities.Has(iqkvs.CapCounter) {
				t.Error("a store that keeps no version has dropped the counter, which nothing about it prevents")
			}
		})
	}
}

// TestNativeModeRefusesVersioning decides the first of the two things the
// design left open here.
//
// The native comparison exposes no version, so a store that offered one would
// be inventing it. The refusal is at construction and names the field, rather
// than being a method that fails later.
func TestNativeModeRefusesVersioning(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	_, err := OpenCAS(t.Context(), h.config(), WithCAS(CASNative), WithVersioning())
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Fatalf("opening the native mode with versioning gave %v, want a refusal naming the combination", err)
	}
}

// TestOpenCASWithoutAStrategyRefuses holds the constructor to naming what is
// missing rather than choosing a default.
//
// No default is promoted here: criterion 34 is not settled, and a driver that chose
// one quietly would settle it for every caller who did not read this.
func TestOpenCASWithoutAStrategyRefuses(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	_, err := OpenCAS(t.Context(), h.config())
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Fatalf("opening with no strategy gave %v, want a refusal naming WithCAS", err)
	}
}

// TestNestedCASConformance runs the suite over a versioned candidate under the
// wrappers.
//
// A store with a compare-and-swap is the first in this repository to reach the
// wrappers with a version, and a wrapper that dropped the capability, or kept
// the method and lost the descriptor bit, would be found here rather than by a
// caller. The three nestings are the ones that need no option: the typed
// wrapper's is in the driver report, where the reason it needs one is
// written down.
func TestNestedCASConformance(t *testing.T) {
	subject := casSubject{mode: CASEnvelope, versioning: true}
	h := newHarness(t, configAnswers, defaultSettings())
	clocked := kvtest.WithClock(clock{server: h.server})
	factory := subject.factory(h)

	t.Run("Prefix", func(t *testing.T) {
		kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
			return namespace.Prefix(factory(tb), "nested")
		}, clocked)
	})

	t.Run("Emulate", func(t *testing.T) {
		kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
			return emulate.Wrap(factory(tb))
		}, clocked)
	})

	t.Run("Faulty", func(t *testing.T) {
		kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
			return kvtest.NewFaulty(factory(tb), kvtest.FaultConfig{Seed: 1})
		}, clocked)
	})
}

// casDouble answers the two things the in-process server has no answer for, so
// that the function and the native candidates are driven by the same
// conformance run, the same contention generator and the same suite as the
// other three.
//
// It is a double and is named one, because what it decides and what it does not
// are different questions and the difference is the whole reason this comment
// is long.
//
// It decides this driver's half of both exchanges. For the function candidate:
// that the probe asks for the library by name and that the store refuses to
// open without it, that a call goes out as FCALL naming the function and its
// declared key count, that the keys and the arguments arrive where the program
// reads them, and that the reply is read the way this driver reads it. For the
// native candidate: that the comparison sent is the value the caller last saw,
// that an expiry and a kept expiry travel with it, and that a refusal is an
// outcome rather than an error. Those are properties of this code and a defect
// in any of them fails here.
//
// It decides nothing about the server's half. The function candidate's program
// runs here as an EVAL of the same source, which is the same bytes and is not
// the same delivery: whether a real server's function runtime loads the
// library, what it answers when the library is replaced underneath a running
// store, and what FCALL costs beside EVALSHA are decided by a Redis 7 or later
// and by nothing here. The native candidate's IFEQ is implemented below from
// the command's own documentation, so a server whose modifier differs from that
// reading would disagree with this double and nothing here would notice. Both
// are in the mapping document's table of what is not yet decided, beside the
// server that would decide each.
type casDouble struct {
	server *miniredis.Miniredis

	mu sync.Mutex
	// cmds is what arrived, once a test has asked for it, and peers is which
	// connection each of them arrived on. Recording is off until a test asks
	// because a benchmark cell issues millions of commands and a record of them
	// is memory nobody reads.
	//
	// The peer is kept because the in-process server runs a program's own
	// redis.call by dispatching it as though it had arrived, on a peer of its
	// own. A record taken over a scripted operation therefore carries the
	// program's body beside the call that ran it, and the two are told apart by
	// which connection they came in on rather than by guessing from the names.
	cmds      [][]string
	peers     []*server.Peer
	recording bool
	// inside counts the substitutions a peer is in the middle of. A command
	// this double dispatched in place of the one that arrived reaches the hook
	// again, and it is neither answered again nor recorded: what a test reads
	// is what this driver sent.
	inside map[*server.Peer]int
}

// double installs the double on the harness's server for the rest of the test.
func (h *harness) double(tb testing.TB) *casDouble {
	tb.Helper()
	return newCASDouble(tb, h.server)
}

// newCASDouble installs the double on one in-process server.
//
// It takes the server rather than the harness because the credential checks
// build their own, with authentication on, and the double has to reach that one
// too.
func newCASDouble(tb testing.TB, mr *miniredis.Miniredis) *casDouble {
	tb.Helper()
	d := &casDouble{server: mr, inside: map[*server.Peer]int{}}
	mr.Server().SetPreHook(d.hook)
	tb.Cleanup(func() { mr.Server().SetPreHook(nil) })
	return d
}

// record starts recording what arrives, and stops at the end of the test.
func (d *casDouble) record(tb testing.TB) *casDouble {
	tb.Helper()
	d.mu.Lock()
	d.recording = true
	d.cmds, d.peers = nil, nil
	d.mu.Unlock()
	tb.Cleanup(func() {
		d.mu.Lock()
		d.recording = false
		d.cmds, d.peers = nil, nil
		d.mu.Unlock()
	})
	return d
}

// take returns everything recorded so far and empties the record.
func (d *casDouble) take() [][]string {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := d.cmds
	d.cmds, d.peers = nil, nil
	return out
}

// takeOutermost returns the commands this driver sent, without the ones a
// program issued from inside itself, and empties the record.
//
// The call reaches the server before anything the program it runs does, and it
// arrives on the connection this store holds, so the commands that share a peer
// with the first one are this driver's and the rest are the program running.
// Telling them apart by name could not work: a program that sets a key and a
// driver that sets a key both send SET.
func (d *casDouble) takeOutermost() [][]string {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out [][]string
	if len(d.cmds) > 0 {
		connection := d.peers[0]
		for i, cmd := range d.cmds {
			if d.peers[i] == connection {
				out = append(out, cmd)
			}
		}
	}
	d.cmds, d.peers = nil, nil
	return out
}

// hook is the server's pre-dispatch hook: it records what arrived and answers
// what the emulator cannot.
func (d *casDouble) hook(peer *server.Peer, cmd string, args ...string) bool {
	if d.substituting(peer) {
		return false
	}
	d.mu.Lock()
	if d.recording {
		d.cmds = append(d.cmds, append([]string{cmd}, args...))
		d.peers = append(d.peers, peer)
	}
	d.mu.Unlock()
	return d.answer(peer, cmd, args)
}

// substituting reports whether this peer is in the middle of a substitution.
func (d *casDouble) substituting(peer *server.Peer) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.inside[peer] > 0
}

// substitute dispatches a command in place of the one that arrived.
func (d *casDouble) substitute(peer *server.Peer, args []string) {
	d.mu.Lock()
	d.inside[peer]++
	d.mu.Unlock()
	defer func() {
		d.mu.Lock()
		d.inside[peer]--
		if d.inside[peer] == 0 {
			delete(d.inside, peer)
		}
		d.mu.Unlock()
	}()
	d.server.Server().Dispatch(peer, args)
}

// answer handles one command, reporting whether it did.
func (d *casDouble) answer(peer *server.Peer, cmd string, args []string) bool {
	switch {
	case cmd == "FUNCTION" && len(args) > 0 && strings.EqualFold(args[0], "LIST"):
		// The probe asks whether the library is there rather than what is in
		// it, so one library with its name is the whole of the answer.
		peer.WriteLen(1)
		peer.WriteLen(2)
		peer.WriteBulk("library_name")
		peer.WriteBulk(functionLibraryName)
		return true
	case cmd == "COMMAND" && len(args) > 0 && strings.EqualFold(args[0], "DOCS"):
		// The probe reads the server's own documentation of SET and looks for
		// the modifier in it, so this answers with a reply that names it. The
		// shape is not a real server's, and it does not need to be: the probe
		// looks for the word anywhere in the reply precisely because the shape
		// changes between versions and between forks.
		peer.WriteLen(2)
		peer.WriteBulk("SET")
		peer.WriteLen(1)
		peer.WriteBulk(nativeCompareToken)
		return true
	case cmd == "FCALL":
		d.call(peer, args)
		return true
	case cmd == "SET":
		return d.compareAndSet(peer, args)
	default:
		return false
	}
}

// call runs a function of this driver's library as the script it was built
// from.
//
// The library's functions are the script mode's programs wrapped in a name, so
// running the program is running the function's body against the same keys and
// arguments. What it is not is the server's own function runtime, which is why
// the type's comment says so and the mapping document records it as owed.
func (d *casDouble) call(peer *server.Peer, args []string) {
	if len(args) < 2 {
		peer.WriteError("ERR wrong number of arguments for 'fcall' command")
		return
	}
	source, known := libraryFunction(args[0])
	if !known {
		// A library that is not loaded is what a server whose operator never
		// loaded it answers, and this driver has to report it rather than load
		// anything.
		peer.WriteError("ERR Function not found")
		return
	}
	d.substitute(peer, append([]string{"EVAL", source}, args[1:]...))
}

// libraryFunction is the source of one of the library's functions.
func libraryFunction(name string) (string, bool) {
	for _, script := range append(scriptsFor(repSidecar).all(), scriptsFor(repPlain).all()...) {
		if script.name == name {
			return script.source, true
		}
	}
	return "", false
}

// luaNativeCompareDouble is the program the double performs the native
// comparison with.
//
// It is a program rather than a read followed by a write because the command it
// stands for is indivisible and a read followed by a write is not. The
// in-process server runs a whole program under one lock, so two comparisons
// against one key cannot interleave, which is the property the candidate exists
// for: written the other way round, this double loses updates, and the
// contention generator in cascontention_test.go reports it.
//
// A refusal is the null reply, because that is what a conditional SET answers
// when it wrote nothing and what this driver reads as a comparison that did not
// hold.
const luaNativeCompareDouble = `local cur = redis.call('GET', KEYS[1])
if not cur then return false end
if cur ~= ARGV[1] then return false end
local px = tonumber(ARGV[3])
if px > 0 then
  redis.call('SET', KEYS[1], ARGV[2], 'PX', px)
elseif px < 0 then
  redis.call('SET', KEYS[1], ARGV[2], 'KEEPTTL')
else
  redis.call('SET', KEYS[1], ARGV[2])
end
return redis.status_reply('OK')
`

// compareAndSet performs the comparison the native candidate's SET carries, and
// declines every other SET.
//
// The semantics are the command's documentation read literally: the value is
// written when the value already stored is the one the caller passed, and
// nothing is written otherwise. An absent key matches nothing, including the
// empty value, because there is nothing there to compare with.
func (d *casDouble) compareAndSet(peer *server.Peer, args []string) bool {
	at := -1
	for i, arg := range args {
		if strings.EqualFold(arg, nativeCompareToken) {
			at = i
			break
		}
	}
	// The modifier cannot be the value: a caller who stores the word IFEQ
	// writes it as the second argument of SET, and a double that read that as a
	// comparison would answer a plain write with a comparison nobody asked for.
	// Every SET the native candidate sends carries the modifier after the
	// value, so anything earlier is a value.
	if at < 2 || at+1 >= len(args) {
		return false
	}
	expiry, ok := doubleExpiry(args[at+2:])
	if !ok {
		peer.WriteError("ERR syntax error")
		return true
	}
	d.substitute(peer, []string{
		"EVAL", luaNativeCompareDouble, "1", args[0], args[at+1], args[1], expiry,
	})
	return true
}

// doubleExpiry reads what is left of a SET after the comparison, which is the
// expiry this driver sends with it and nothing else.
//
// Anything else is a syntax error rather than a silently ignored word: a double
// that accepted more than the command does would let this driver send a SET a
// real server refuses.
func doubleExpiry(rest []string) (string, bool) {
	switch {
	case len(rest) == 0:
		return "0", true
	case len(rest) == 1 && strings.EqualFold(rest[0], "KEEPTTL"):
		return "-1", true
	case len(rest) == 2 && strings.EqualFold(rest[0], "PX"):
		if _, err := strconv.ParseInt(rest[1], 10, 64); err != nil {
			return "", false
		}
		return rest[1], true
	default:
		return "", false
	}
}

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

// TestTheFunctionLibraryIsTheSameProgramsAsTheScripts is what makes candidate
// (c) a comparison of delivery rather than of algorithm.
//
// If the library carried its own copy of the logic, the two rows of Redis compare-and-swap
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
		if !strings.Contains(library, "redis.register_function('"+script.name+"'") {
			t.Errorf("the library does not register %s, so the function mode would call something that is not there", script.name)
		}
	}
}

// TestABoundedEnumerationYieldsTheCallersBound is the defect a strategy that
// keeps keys of its own invites.
//
// The store underneath yields the caller's keys and this driver's version keys
// together, so a bound applied down there is spent partly on keys that are then
// thrown away: a bounded enumeration returns fewer keys than it was asked for,
// and on a keyspace whose version keys are reached first it returns none.
// The keys are all present throughout, so the scan descriptor's MayMiss does
// not cover it and nothing in the toolkit would report it.
//
// Both key shapes are driven because the in-process server's enumeration is in
// the order of the keys, which decides how many of the wrong kind a bound is
// spent on before the right kind is reached: a key that sorts after the brace a
// version key begins with is the shape that returns nothing at all.
func TestABoundedEnumerationYieldsTheCallersBound(t *testing.T) {
	for _, shape := range []struct {
		name   string
		prefix string
	}{
		{"KeysBeforeTheVersionKeys", "k"},
		{"KeysAfterTheVersionKeys", "~k"},
	} {
		for _, subject := range []casSubject{
			{mode: CASSidecar, versioning: true},
			{mode: CASEnvelope, versioning: true},
		} {
			t.Run(shape.name+"/"+subject.name(), func(t *testing.T) {
				h := newHarness(t, configAnswers, defaultSettings())
				store := subject.openCAS(t, h)
				scanner, ok := store.(iqkvs.Scanner)
				if !ok {
					t.Fatal("a compare-and-swap store cannot be enumerated")
				}
				ctx := t.Context()
				const written = 20
				for i := range written {
					key := shape.prefix + strconv.Itoa(i)
					if err := store.Set(ctx, key, []byte("v")); err != nil {
						t.Fatal(err)
					}
				}

				const bound = 10
				var keys []string
				for key, err := range scanner.Keys(ctx, iqkvs.ScanOptions{Limit: bound}) {
					if err != nil {
						t.Fatalf("enumerating: %v", err)
					}
					if isCompanionKey(key) {
						t.Fatalf("the enumeration yielded this driver's own key %q", key)
					}
					keys = append(keys, key)
				}
				if len(keys) != bound {
					t.Errorf("a scan bounded at %d yielded %d keys of the %d written: %v", bound, len(keys), written, keys)
				}

				var entries int
				for entry, err := range scanner.Scan(ctx, iqkvs.ScanOptions{Limit: bound, Values: true}) {
					if err != nil {
						t.Fatalf("enumerating with values: %v", err)
					}
					if string(entry.Value) != "v" {
						t.Errorf("the entry for %q carries %q", entry.Key, entry.Value)
					}
					entries++
				}
				if entries != bound {
					t.Errorf("a scan with values bounded at %d yielded %d entries", bound, entries)
				}
			})
		}
	}
}

// TestAnUnboundedEnumerationStillYieldsEverything is the other half of the
// bound.
//
// A store that kept the caller's count itself could have stopped early on an
// enumeration that was never bounded, which is the mistake the fix invites, so
// the unbounded walk is held to returning every key that was written and none
// of this driver's.
func TestAnUnboundedEnumerationStillYieldsEverything(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := casSubject{mode: CASSidecar, versioning: true}.openCAS(t, h)
	scanner, _ := store.(iqkvs.Scanner)
	ctx := t.Context()
	const written = 20
	for i := range written {
		if err := store.Set(ctx, "k"+strconv.Itoa(i), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}

	seen := 0
	for key, err := range scanner.Keys(ctx, iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			t.Fatalf("enumerating: %v", err)
		}
		if isCompanionKey(key) {
			t.Fatalf("the enumeration yielded this driver's own key %q", key)
		}
		seen++
	}
	if seen != written {
		t.Errorf("an unbounded enumeration yielded %d keys of the %d written", seen, written)
	}
}

// TestAnEnumerationWithNoBoundAtAllIsStillRefused holds the rewriting of the
// caller's options to the option it rewrites.
//
// The bound is moved above the strategy's filter, and an enumeration that is
// neither bounded nor explicitly unbounded must still be refused rather than
// quietly becoming the unbounded walk this store now performs underneath.
func TestAnEnumerationWithNoBoundAtAllIsStillRefused(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := casSubject{mode: CASSidecar, versioning: true}.openCAS(t, h)

	scanner, _ := store.(iqkvs.Scanner)
	var refusal error
	for _, err := range scanner.Keys(t.Context(), iqkvs.ScanOptions{}) {
		refusal = err
		break
	}
	if !errors.Is(refusal, iqkvs.ErrInvalidArgument) {
		t.Fatalf("an enumeration with no bound gave %v, want the refusal every store makes", refusal)
	}
	iterators, ok := store.(iqkvs.IteratorScanner)
	if !ok {
		t.Fatal("a compare-and-swap store has no iterator")
	}
	if _, err := iterators.NewIterator(t.Context(), iqkvs.ScanOptions{}); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Fatalf("an iterator with no bound gave %v, want the same refusal", err)
	}
}

// TestAKeyInTheReservedSpaceIsRefusedByName is what a sidecar store owes a
// caller who names one of its own keys.
//
// A key of that shape is this driver's: the strategy writes its bookkeeping
// there, no enumeration yields it back, and a value stored under one is
// invisible to everything but a direct read. Worse, a key that happens to be
// another key's version key makes that other key unswappable at the version its
// holder read, for ever and with no error. So it is refused by name and before
// anything is sent, which is the same answer this store gives a key whose
// version key would land on another node.
func TestAKeyInTheReservedSpaceIsRefusedByName(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := casSubject{mode: CASSidecar, versioning: true}.openCAS(t, h)
	ctx := t.Context()
	if err := store.Set(ctx, "foo", []byte("v1")); err != nil {
		t.Fatal(err)
	}
	reserved := companionKey("foo")

	sent := h.record(t)
	for _, call := range []struct {
		name string
		run  func() error
	}{
		{"Set", func() error { return store.Set(ctx, reserved, []byte("not a number")) }},
		{"Get", func() error {
			_, _, err := store.Get(ctx, reserved)
			return err
		}},
		{"Delete", func() error { return store.Delete(ctx, reserved) }},
		{"Exists", func() error {
			exister, ok := store.(iqkvs.Exister)
			if !ok {
				t.Fatal("a compare-and-swap store has no Exists")
			}
			_, err := exister.Exists(ctx, reserved)
			return err
		}},
		{"CompareAndSwapValue", func() error {
			_, err := store.CompareAndSwapValue(ctx, reserved, []byte("1"), []byte("2"), iqkvs.WriteOptions{})
			return err
		}},
		{"SetMany", func() error {
			writer, ok := store.(iqkvs.BatchWriter)
			if !ok {
				t.Fatal("a sidecar store has no batch writer")
			}
			return writer.SetMany(ctx, []iqkvs.SetItem{{Key: reserved, Value: []byte("v")}})
		}},
	} {
		t.Run(call.name, func(t *testing.T) {
			if err := call.run(); !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Fatalf("%s of a reserved key gave %v, want a refusal naming the space", call.name, err)
			}
		})
	}
	if commands := commandNames(sent.take()); len(commands) != 0 {
		t.Errorf("a refused key reached the server as %v, and a key this driver refuses is refused before anything is sent", commands)
	}

	// The version the holder read still works, which is what the refusal
	// protects: the key it belongs to is swappable at the version it reports.
	reader, _ := store.(iqkvs.VersionedReader)
	current, found, err := reader.GetVersioned(ctx, "foo")
	if err != nil || !found {
		t.Fatalf("reading the version back: found=%v err=%v", found, err)
	}
	swapper, _ := store.(iqkvs.CompareAndSwapper)
	applied, _, err := swapper.CompareAndSwap(ctx, "foo", current.Version, []byte("v2"), iqkvs.WriteOptions{})
	if err != nil || !applied {
		t.Fatalf("the swap at the version just read gave applied=%v err=%v", applied, err)
	}
}

// TestAModeThatReservesNothingAcceptsTheSameKey is the control.
//
// The refusal above is the strategy's rather than this driver's idea of a
// well-formed key, so a mode that keeps no key of its own stores a key of that
// shape exactly as it stores any other. A refusal written at the wrong level
// would fail here.
func TestAModeThatReservesNothingAcceptsTheSameKey(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := casSubject{mode: CASEnvelope, versioning: true}.openCAS(t, h)
	ctx := t.Context()

	key := companionKey("foo")
	if err := store.Set(ctx, key, []byte("mine")); err != nil {
		t.Fatalf("a store that reserves nothing refused a key of that shape: %v", err)
	}
	value, found, err := store.Get(ctx, key)
	if err != nil || !found || string(value) != "mine" {
		t.Fatalf("reading it back gave %q found=%v err=%v", value, found, err)
	}
}
