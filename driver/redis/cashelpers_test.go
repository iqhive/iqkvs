package redis

import (
	"context"
	"errors"
	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode"
)

// casSubject is one of criterion 34's candidates as the fairness harness drives it.
//
// The five modes and the versioning switch are two axes rather than one,
// because versioning is what changes the representation: a mode with no version
// to keep stores what the caller gave, and the same mode with one does not. A
// comparison that ran only the versioned half would say nothing about what the
// swap itself costs.
type casSubject struct {
	mode       CASMode
	versioning bool
}

// name is what a subtest and a benchmark cell are called.
func (s casSubject) name() string {
	if s.versioning {
		return s.mode.String() + "/versioned"
	}
	return s.mode.String() + "/values"
}

// casSubjects are every candidate the harness drives, in the order criterion 34 lists
// them.
//
// The native mode appears once rather than twice: it exposes no version and
// refuses to be opened with one, which is the capability difference the
// descriptor states and not a gap in this list.
func casSubjects() []casSubject {
	var out []casSubject
	for _, mode := range CASModes() {
		out = append(out, casSubject{mode: mode})
		if mode != CASNative {
			out = append(out, casSubject{mode: mode, versioning: true})
		}
	}
	return out
}

// options are what a store of this subject is opened with.
func (s casSubject) options() []Option {
	opts := []Option{WithCAS(s.mode)}
	if s.versioning {
		opts = append(opts, WithVersioning())
	}
	return opts
}

// needsDouble reports whether this candidate needs the double of
// [casDouble] to be driven in process.
//
// Two of the five ask something of the server that the in-process one does not
// have: the function candidate needs a function runtime and the native
// candidate needs a SET that compares. Both are answered by a double rather
// than skipped, because a candidate that runs in none of the checks is a
// candidate the comparison says nothing about; what the double cannot decide is
// in [casSubject.owed].
func (s casSubject) needsDouble() bool {
	return s.mode == CASFunction || s.mode == CASNative
}

// owed says what this candidate still owes a real backend, or is empty when it
// owes nothing.
//
// It is a sentence rather than a boolean because it is a result: the comparison
// criterion 34 makes is between the strategies that pass conformance everywhere, and a
// candidate that was driven against a double here has to name the server that
// would decide it rather than quietly appearing in the table as though it had
// been.
func (s casSubject) owed() string {
	switch s.mode {
	case CASFunction:
		return "the in-process server has no Redis Functions, so the call is answered here by a double that runs the library's own program as a script; a Redis 7 or later with the library from redis.FunctionLibrary loaded decides the delivery"
	case CASNative:
		return "the in-process server's SET has no IFEQ modifier, so the comparison is performed here by a double built from the command's documentation; a server whose own command documentation names the modifier decides the command"
	default:
		return ""
	}
}

// drive prepares the harness for this candidate, installing the double where
// the candidate needs one.
//
// Every caller of it drives all five candidates, which is the fairness clause:
// one run, five strategies, and the two that need something of the server
// answered rather than left out.
func (s casSubject) drive(tb testing.TB, h *harness) *casDouble {
	tb.Helper()
	if !s.needsDouble() {
		return nil
	}
	return h.double(tb)
}

// openCAS opens a store for this subject against the harness, and closes it
// when the test ends.
func (s casSubject) openCAS(tb testing.TB, h *harness) CASStore {
	tb.Helper()
	return s.openCASWith(tb, h)
}

// openCASWith is [casSubject.openCAS] with more of the configuration than the
// candidate itself decides.
//
// It exists because a descriptor is built from the whole configuration rather
// than from the strategy alone, so a check that opened every candidate one way
// would decide the notes and the capabilities of one configuration and call it
// the driver's.
func (s casSubject) openCASWith(tb testing.TB, h *harness, extra ...Option) CASStore {
	tb.Helper()
	store, err := OpenCAS(tb.Context(), h.config(), append(s.options(), extra...)...)
	if err != nil {
		tb.Fatalf("opening the %s store: %v", s.name(), err)
	}
	tb.Cleanup(func() {
		if err := store.Close(); err != nil {
			tb.Errorf("closing the %s store: %v", s.name(), err)
		}
	})
	return store
}

// factory is the conformance suite's store factory for this subject.
func (s casSubject) factory(h *harness) kvtest.Factory {
	return func(tb testing.TB) iqkvs.Store {
		tb.Helper()
		h.server.FlushAll()
		return s.openCAS(tb, h)
	}
}

// functionsLoaded makes the scripted server report that this driver's function
// library is loaded.
//
// It decides what this driver does with the answer and nothing about what a
// server does with the call: the emulator has no Redis Functions, so a test
// that went on to assert the result of an FCALL would be asserting its own
// double. What it is used for is the shape of the call and the refusal to load
// anything, both of which are this driver's own behaviour.
func functionsLoaded(tb testing.TB, h *harness) *recorder {
	tb.Helper()
	return h.recordAnswering(tb, func(peer *server.Peer, cmd string, args []string) bool {
		switch {
		case cmd == "FUNCTION" && len(args) > 0 && strings.EqualFold(args[0], "LIST"):
			// One library, with no detail in it: the probe asks whether the
			// library is there rather than what is in it.
			peer.WriteLen(1)
			peer.WriteLen(2)
			peer.WriteBulk("library_name")
			peer.WriteBulk(functionLibraryName)
			return true
		case cmd == "FCALL":
			// The emulator cannot run a function, and this answers as a server
			// whose library was removed after the probe found it would: the
			// point of the test is that this driver reports it rather than
			// loading anything.
			peer.WriteError("ERR Function not found")
			return true
		}
		return false
	})
}

// TestTheCompareAndSwapPathsCarryNoCredential is the leak check over the code
// this checkpoint added.
//
// This tree has had three credential leaks, each in a place somebody had
// already thought about, and the shape is always the same: a connection
// authenticates lazily, the server answers some later command with the
// handshake's own refusal, and the refusal quotes the password back. Every
// strategy adds commands that can arrive at that moment, so each of them is
// driven through a server that answers exactly that way and every error it
// produces is walked.
//
// Every method of the shape is driven rather than the handful a swap is built
// from. The ones a strategy changed are the obvious places to look and are not
// the only ones: the sidecar modes added commands to Touch, to Persist and to
// GetAndTouch, and a walk that stopped at the swap would have looked at none of
// them. What keeps the list complete is the gate below it.
func TestTheCompareAndSwapPathsCarryNoCredential(t *testing.T) {
	for _, subject := range casSubjects() {
		t.Run(subject.name(), func(t *testing.T) {
			mr := miniredis.RunT(t)
			mr.RequireUserAuth(testUser, testPassword)
			if subject.needsDouble() {
				// The double answers the probe and the seeding below; the
				// refusal this test installs afterwards replaces it, which is
				// what the errors being walked have to come from.
				newCASDouble(t, mr)
			}
			store, err := OpenCAS(t.Context(), Config{
				Addrs:               []string{mr.Addr()},
				Username:            testUser,
				Password:            testPassword,
				DialTimeout:         time.Second,
				HealthTimeout:       time.Second,
				PipelineConnections: 1,
			}, subject.options()...)
			if err != nil {
				t.Fatalf("opening against a server that wants the password: %v", err)
			}
			t.Cleanup(func() { _ = store.Close() })

			// Something has to be there for the read paths to read, and the
			// refusal below is installed afterwards so that the seeding is not
			// refused too.
			ctx := t.Context()
			if err := store.Set(ctx, "leaky", []byte("value")); err != nil {
				t.Fatalf("seeding: %v", err)
			}
			var held iqkvs.Version
			if reader, ok := store.(iqkvs.VersionedReader); ok {
				read, _, err := reader.GetVersioned(ctx, "leaky")
				if err != nil {
					t.Fatalf("reading a version: %v", err)
				}
				held = read.Version
			}

			mr.Server().SetPreHook(func(c *server.Peer, cmd string, args ...string) bool {
				switch strings.ToUpper(cmd) {
				case "HELLO", "AUTH", "SELECT", "CLIENT", "PING":
					return false
				}
				// Every command this driver sends after the handshake answers
				// with the handshake's own refusal, quoting what it did not
				// understand, which is what a server, a proxy and several
				// managed services all do.
				c.WriteError(unknownCommand("AUTH", []string{testUser, testPassword}, 0))
				return true
			})
			t.Cleanup(func() { mr.Server().SetPreHook(nil) })

			calls := casCallsUnder(store, held)
			assertEveryServerReachingMethodIsWalked(t, store, calls)
			for _, call := range calls {
				t.Run(call.name, func(t *testing.T) {
					err := call.run(ctx)
					if err == nil {
						t.Fatal("the call succeeded against a server that refused everything")
					}
					assertNoCredential(t, err, testPassword)
				})
			}
		})
	}
}

// casCall is one operation the leak check drives.
type casCall struct {
	name string
	run  func(ctx context.Context) error
}

// casCallsUnder is every operation of a compare-and-swap store that can reach
// the server, for whichever shape the store has.
//
// It is a list, and what makes it the store's own rather than one somebody
// remembered is [assertEveryServerReachingMethodIsWalked]: it reads the method
// set of the shape in front of it and fails for a method with neither a row
// here nor a reason beside it, so a shape that gains a method gains one or the
// other rather than gaining neither.
func casCallsUnder(store CASStore, held iqkvs.Version) []casCall {
	calls := []casCall{
		{"Get", func(ctx context.Context) error {
			_, _, err := store.Get(ctx, "leaky")
			return err
		}},
		{"Set", func(ctx context.Context) error { return store.Set(ctx, "leaky", []byte("again")) }},
		{"Delete", func(ctx context.Context) error { return store.Delete(ctx, "leaky") }},
		{"CompareAndSwapValue", func(ctx context.Context) error {
			_, err := store.CompareAndSwapValue(ctx, "leaky", []byte("value"), []byte("next"), iqkvs.WriteOptions{})
			return err
		}},
		{"Append", func(ctx context.Context) error {
			_, _, err := store.(iqkvs.AppendReader).Append(ctx, "leaky", make([]byte, 0, 8))
			return err
		}},
		{"SetTTL", func(ctx context.Context) error {
			return store.(iqkvs.TTLWriter).SetTTL(ctx, "leaky", []byte("again"), time.Minute)
		}},
		{"Touch", func(ctx context.Context) error {
			_, err := store.(iqkvs.Toucher).Touch(ctx, "leaky", time.Minute)
			return err
		}},
		{"Persist", func(ctx context.Context) error {
			_, err := store.(iqkvs.Persister).Persist(ctx, "leaky")
			return err
		}},
		{"GetAndTouch", func(ctx context.Context) error {
			_, _, err := store.(iqkvs.GetToucher).GetAndTouch(ctx, "leaky", time.Minute)
			return err
		}},
		{"Expiration", func(ctx context.Context) error {
			_, err := store.(iqkvs.ExpirationReader).Expiration(ctx, "leaky")
			return err
		}},
		{"Create", func(ctx context.Context) error {
			_, err := store.(iqkvs.ConditionalWriter).Create(ctx, "fresh", []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
		{"Replace", func(ctx context.Context) error {
			_, err := store.(iqkvs.ConditionalWriter).Replace(ctx, "leaky", []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
		{"Swap", func(ctx context.Context) error {
			_, _, err := store.(iqkvs.Swapper).Swap(ctx, "leaky", []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
		{"Exists", func(ctx context.Context) error {
			_, err := store.(iqkvs.Exister).Exists(ctx, "leaky")
			return err
		}},
		{"GetMany", func(ctx context.Context) error {
			_, err := store.(iqkvs.BatchReader).GetMany(ctx, []string{"leaky"}, nil)
			return err
		}},
		{"DeleteMany", func(ctx context.Context) error {
			return store.(iqkvs.BatchWriter).DeleteMany(ctx, []string{"leaky"})
		}},
		{"AtomicSetMany", func(ctx context.Context) error {
			return store.(iqkvs.AtomicBatcher).AtomicSetMany(ctx, []iqkvs.SetItem{{Key: "leaky", Value: []byte("v")}})
		}},
		{"AtomicDeleteMany", func(ctx context.Context) error {
			return store.(iqkvs.AtomicBatcher).AtomicDeleteMany(ctx, []string{"leaky"})
		}},
		{"DeletePrefix", func(ctx context.Context) error {
			return store.(iqkvs.PrefixDeleter).DeletePrefix(ctx, "leak")
		}},
		{"Scan", func(ctx context.Context) error {
			for _, err := range store.(iqkvs.Scanner).Scan(ctx, iqkvs.ScanOptions{Limit: 4}) {
				if err != nil {
					return err
				}
			}
			// A sequence that yielded nothing reached no server, and the
			// caller of this row fails a call that returned no error.
			return nil
		}},
		{"Keys", func(ctx context.Context) error {
			for _, err := range store.(iqkvs.Scanner).Keys(ctx, iqkvs.ScanOptions{Limit: 4}) {
				if err != nil {
					return err
				}
			}
			// A sequence that yielded nothing reached no server, and the
			// caller of this row fails a call that returned no error.
			return nil
		}},
		{"NewIterator", func(ctx context.Context) error {
			it, err := store.(iqkvs.IteratorScanner).NewIterator(ctx, iqkvs.ScanOptions{Limit: 4})
			if err != nil {
				return err
			}
			defer func() { _ = it.Close() }()
			for it.Next(ctx) {
			}
			return it.Err()
		}},
	}
	if writer, ok := store.(iqkvs.BatchWriter); ok {
		calls = append(calls, casCall{"SetMany", func(ctx context.Context) error {
			return writer.SetMany(ctx, []iqkvs.SetItem{{Key: "leaky", Value: []byte("batched")}})
		}})
	}
	if sizer, ok := store.(iqkvs.Sizer); ok {
		calls = append(calls, casCall{"Len", func(ctx context.Context) error {
			_, err := sizer.Len(ctx)
			return err
		}})
	}
	if counter, ok := store.(iqkvs.Counter); ok {
		calls = append(calls, casCall{"Increment", func(ctx context.Context) error {
			_, err := counter.Increment(ctx, "counted", 1, 0)
			return err
		}})
	}
	if reader, ok := store.(iqkvs.VersionedReader); ok {
		calls = append(calls, casCall{"GetVersioned", func(ctx context.Context) error {
			_, _, err := reader.GetVersioned(ctx, "leaky")
			return err
		}})
	}
	if numbers, ok := store.(iqkvs.NumericVersion); ok {
		calls = append(calls, casCall{"Revision", func(ctx context.Context) error {
			_, _, err := numbers.Revision(ctx, "leaky")
			return err
		}})
	}
	if swapper, ok := store.(iqkvs.CompareAndSwapper); ok {
		calls = append(calls,
			casCall{"CompareAndSwap", func(ctx context.Context) error {
				_, _, err := swapper.CompareAndSwap(ctx, "leaky", held, []byte("next"), iqkvs.WriteOptions{})
				return err
			}},
			casCall{"CompareAndDelete", func(ctx context.Context) error {
				_, err := swapper.CompareAndDelete(ctx, "leaky", held)
				return err
			}})
	}
	return calls
}

// casMethodsThatReachNoServer are the methods of a compare-and-swap store that
// the leak check does not drive, and why each of them is not driven.
//
// A reason rather than a name, because the question a reader of this list asks
// is whether the exemption is honest. The first four answer from what the store
// already holds, the next three hand back something the caller then owns, and
// the last two would end the store the rows after them need.
func casMethodsThatReachNoServer() map[string]string {
	return map[string]string{
		"Descriptor":      "answers from the value settled at Open and reads nothing",
		"Mode":            "answers which strategy this is, from the store itself",
		"Metrics":         "reads this store's own counters",
		"ProbeReport":     "reports what the probe at Open found, which is a value this store holds",
		"OpenConnections": "counts connections at the dial function, without asking the server",
		"Client":          "hands back the client, after which what is sent through it is the caller's",
		"Unwrap":          "the same client under the other name",
		"NativeClient":    "the same client with its type erased",
		"Bytes":           "answers the documented unknown without sending anything",
		"Ping":            "sends the one command this test's server still answers, so it cannot produce the refusal; the ping's own scrub is decided in credentials_test.go against a server that refuses it",
		"Close":           "releases the store, which would leave every row after it with nothing to drive",
	}
}

// assertEveryServerReachingMethodIsWalked holds the list of calls to the shape
// it is a list for.
//
// The comment above casCallsUnder used to say it was built from the store's own
// interfaces, and it was not: it was eight calls, and the three methods this
// checkpoint's sidecar work added commands to were none of them. This is what
// makes the claim true. A method added to one of the three shapes appears here
// as a name with no row and no reason, and the check that reads this file for
// credentials fails until somebody decides which it is.
func assertEveryServerReachingMethodIsWalked(t *testing.T, store CASStore, calls []casCall) {
	t.Helper()
	walked := map[string]bool{}
	for _, call := range calls {
		walked[call.name] = true
	}
	exempt := casMethodsThatReachNoServer()

	shape := reflect.TypeOf(store)
	for methodIndex := 0; methodIndex < shape.NumMethod(); methodIndex++ {
		method := shape.Method(methodIndex)
		name := method.Name
		if walked[name] {
			continue
		}
		if reason, ok := exempt[name]; ok {
			if reason == "" {
				t.Errorf("%s is exempt from the credential walk and no reason is given", name)
			}
			continue
		}
		t.Errorf("%s is a method of %s and the credential walk neither drives it nor says why it does not", name, shape)
	}
	for name := range walked {
		if _, ok := shape.MethodByName(name); !ok {
			t.Errorf("the credential walk drives %s, which %s does not have", name, shape)
		}
	}
}

// clusterCAS opens a compare-and-swap store against the in-process server
// addressed as a cluster.
func clusterCAS(tb testing.TB, subject casSubject) (*harness, CASStore) {
	tb.Helper()
	h := newHarness(tb, configAnswers, defaultSettings())
	cfg := h.config()
	cfg.Cluster = true
	store, err := OpenCAS(tb.Context(), cfg, subject.options()...)
	if err != nil {
		tb.Fatalf("opening the %s store in cluster mode: %v", subject.name(), err)
	}
	tb.Cleanup(func() {
		if err := store.Close(); err != nil {
			tb.Errorf("closing the store: %v", err)
		}
	})
	return h, store
}

// TestTheSidecarRefusesAKeyItCannotKeepAVersionFor is the rule a cluster forces
// on candidates (b), (c) and (d).
//
// The version key has to be in the value's hash slot, because the program reads
// both and a command reaches one node. A key with no hash tag is hashed whole,
// so the version key takes the key as its tag and lands in the same slot; a key
// whose own braces do not form a tag cannot be wrapped that way, and is refused
// by name with nothing sent rather than being written to a node that does not
// own its version.
func TestTheSidecarRefusesAKeyItCannotKeepAVersionFor(t *testing.T) {
	h, store := clusterCAS(t, casSubject{mode: CASSidecar, versioning: true})
	ctx := t.Context()
	h.warm(t, store.(*casSidecarStore).base)

	if err := store.Set(ctx, "ordinary", []byte("v")); err != nil {
		t.Fatalf("a key with no braces at all was refused: %v", err)
	}
	if err := store.Set(ctx, "{tagged}one", []byte("v")); err != nil {
		t.Fatalf("a key with a hash tag was refused: %v", err)
	}

	sent := h.record(t)
	err := store.Set(ctx, "{}odd", []byte("v"))
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Fatalf("a key whose version would be on another node gave %v, want a refusal", err)
	}
	if commands := commandNames(sent.take()); len(commands) != 0 {
		t.Errorf("the refusal sent %v, and a key refused by the published rules must reach nothing", commands)
	}
}

// TestTheEnvelopeKeepsEveryKeyInACluster is the other side of the same trade.
//
// Candidate (a) carries the version inside the value, so there is no second key
// to place and no key it cannot version. That is the difference between the two
// candidates on a cluster, and it is worth a test rather than a sentence.
func TestTheEnvelopeKeepsEveryKeyInACluster(t *testing.T) {
	_, store := clusterCAS(t, casSubject{mode: CASEnvelope, versioning: true})
	if err := store.Set(t.Context(), "{}odd", []byte("v")); err != nil {
		t.Errorf("the envelope mode refused a key it has no second key for: %v", err)
	}
}

// TestAVersionedBatchIsOneCommandPerSlot holds the batch to the grouping the
// store it wraps performs.
//
// A program reaches the node that owns its keys, so a batch of versioned writes
// is one program per slot, with each value and its version key in the same
// group. A batch that sent one program for keys on two nodes would reach
// neither.
func TestAVersionedBatchIsOneCommandPerSlot(t *testing.T) {
	h, store := clusterCAS(t, casSubject{mode: CASSidecar, versioning: true})
	ctx := t.Context()
	h.warm(t, store.(*casSidecarStore).base)
	// A first pass so that the script cache is warm and the record below is the
	// steady state.
	items := []iqkvs.SetItem{{Key: "one", Value: []byte("1")}, {Key: "two", Value: []byte("2")}}
	if slotOf("one") == slotOf("two") {
		t.Fatal("the two keys are in one slot, so this test decides nothing")
	}
	if err := store.(iqkvs.BatchWriter).SetMany(ctx, items); err != nil {
		t.Fatal(err)
	}

	sent := h.record(t)
	if err := store.(iqkvs.BatchWriter).SetMany(ctx, items); err != nil {
		t.Fatal(err)
	}
	// The emulator runs a program by dispatching its commands through the same
	// server, so the record carries what the program did as well as the call
	// that made it. What this counts is the calls, which is what costs a round
	// trip and what the grouping decides.
	commands := commandNames(sent.take())
	programs := 0
	for _, name := range commands {
		if name == "EVALSHA" || name == "EVAL" {
			programs++
		}
	}
	if programs != 2 {
		t.Errorf("a batch over two slots evaluated %d programs, want one per slot: %v", programs, commands)
	}
}

// casPortableTable reads the table of portable operations under a
// compare-and-swap store out of the mapping document.
//
// It is keyed by the operation cell and the representation cell together,
// because one operation becomes different commands under the two
// representations and a table keyed by the operation alone could only describe
// one of them.
//
// The table is found by its heading and ends at the first line that is not one
// of its rows, rather than being every row of three cells in the file. A
// document is prose with tables in it and an author may write another table of
// three columns for something else entirely; reading those as operations makes
// the next person's paragraph fail this test with a message about a row that
// decides nothing, which is a gate that punishes writing rather than one that
// checks the mapping.
func casPortableTable(tb testing.TB) map[string]string {
	tb.Helper()
	data, err := os.ReadFile("MAPPING.md")
	if err != nil {
		tb.Fatalf("reading the mapping document: %v", err)
	}
	out := map[string]string{}
	inside := false
	for line := range strings.SplitSeq(string(data), "\n") {
		if !strings.HasPrefix(line, "|") {
			inside = false
			continue
		}
		cells := strings.Split(strings.Trim(line, "|"), "|")
		if len(cells) != 3 {
			continue
		}
		for i := range cells {
			cells[i] = strings.TrimSpace(cells[i])
		}
		if cells[0] == "Operation" && cells[1] == "Representation" {
			inside = true
			continue
		}
		if !inside || strings.HasPrefix(cells[0], "-") {
			continue
		}
		out[cells[0]+"/"+cells[1]] = cells[2]
	}
	if len(out) == 0 {
		tb.Fatal("the mapping document has no table of portable operations under a compare-and-swap store, so this test decides nothing")
	}
	return out
}

// TestThePortableRowsOfACASStoreAreWhatArrives is the gate the compare-and-swap
// half of the mapping was missing.
//
// The table of portable operations is true of the store Open returns, and the
// gate in kvtest.CheckMapping and the check in mapping_test.go both run against
// that store. A versioned compare-and-swap store sends different commands for
// several of those rows, and until this existed nothing held the document to
// them: seven rows could be wrong about a store a caller opens with one line,
// and every check in the package would pass.
//
// Each row is driven both ways round. What arrived must be exactly what the row
// expects, and the document's cell must name each of them, so a change to the
// code that is not made in the document fails here and so does the reverse.
func TestThePortableRowsOfACASStoreAreWhatArrives(t *testing.T) {
	table := casPortableTable(t)
	covered := map[string]bool{}

	for _, representation := range []struct {
		name    string
		subject casSubject
	}{
		{"envelope", casSubject{mode: CASEnvelope, versioning: true}},
		{"sidecar", casSubject{mode: CASSidecar, versioning: true}},
	} {
		h := newHarness(t, configAnswers, defaultSettings())
		recorder := h.double(t).record(t)
		store := representation.subject.openCAS(t, h)
		ctx := t.Context()

		keys := []string{"a", "b"}
		seed := func(tb testing.TB) {
			tb.Helper()
			for _, key := range keys {
				if err := store.Set(ctx, key, []byte(key)); err != nil {
					tb.Fatal(err)
				}
			}
			for _, key := range []string{"{s}a", "{s}b"} {
				if err := store.Set(ctx, key, []byte(key)); err != nil {
					tb.Fatal(err)
				}
			}
		}

		for _, row := range casPortableRows(t, store, ctx, keys, representation.name) {
			t.Run(representation.name+"/"+row.name, func(t *testing.T) {
				if row.sidecarOnly && representation.name != "sidecar" {
					// The envelope keeps no key of its own, so these operations
					// are the ones the store underneath sends and the table of
					// portable operations already describes them.
					return
				}
				// A first call warms the server's script cache, so that what
				// is recorded is the steady state rather than a program being
				// loaded. The recovery is the other table's row and is decided
				// beside it.
				seed(t)
				row.call()
				seed(t)
				recorder.takeOutermost()
				row.call()
				arrived := commandNames(recorder.takeOutermost())

				if !slices.Equal(arrived, row.want) {
					t.Errorf("the server received %v, and the document says %v", arrived, row.want)
				}
				for _, forbidden := range row.never {
					if slices.Contains(arrived, forbidden) {
						t.Errorf("the server received %s, which this row exists to refuse: %v", forbidden, arrived)
					}
				}

				key := row.documented + "/" + representation.name
				cell, ok := table[key]
				if !ok {
					t.Fatalf("the document has no %q row", key)
				}
				covered[key] = true
				for _, token := range append(slices.Clone(row.want), row.alsoNamed...) {
					if !namesCommand(cell, token) {
						t.Errorf("the document's %q row does not name %s: %q", key, token, cell)
					}
				}

				// The other way round. A cell that names a command this driver
				// never sends reads exactly like a mapping and is not one, and
				// until this was here the whole of that direction was missing
				// from this table: a cell could gain a MULTI, a WATCH or a
				// GETSET and every check in the package would still pass.
				//
				// The call is repeated with the server's script cache emptied
				// first, because a cell that names the recovery is naming a
				// command the steady state does not send and would otherwise be
				// read as over-claiming.
				seed(t)
				flushScripts(t, store, ctx)
				recorder.take()
				row.call()
				// The recovery is read from the whole record rather than from
				// the connection the call went out on, because the client
				// library answers a lost script on whichever connection it has
				// and the reload arrives on a fresh one often enough that a
				// per-connection window would miss it. Only the words that tell
				// one strategy from another are read from it, and a program
				// running inside the server issues none of them.
				recovery := tokensIn(recorder.take())
				for _, token := range portableCommands() {
					if !namesCommandInCapitals(cell, token) {
						continue
					}
					if slices.Contains(arrived, token) || slices.Contains(recovery, token) || slices.Contains(row.alsoNamed, token) {
						continue
					}
					t.Errorf("the document's %q row names %s and no call sent it, in the steady state or after a script flush: %q sent %v and then %v",
						key, token, cell, arrived, recovery)
				}
			})
		}

		if representation.name == "sidecar" {
			t.Run("TheVersionKeyTravelsWithTheValue", func(t *testing.T) {
				// The rows above decide which commands are sent and this
				// decides what they carry, which is the half of the sidecar
				// that the command names cannot show: a PEXPIRE for the value
				// and a PEXPIRE for something else would look the same here.
				seed(t)
				companion := companionKey("a")
				for _, call := range []struct {
					name string
					run  func()
				}{
					{"Touch", func() { _, _ = store.(iqkvs.Toucher).Touch(ctx, "a", time.Minute) }},
					{"Persist", func() { _, _ = store.(iqkvs.Persister).Persist(ctx, "a") }},
					{"GetAndTouch", func() { _, _, _ = store.(iqkvs.GetToucher).GetAndTouch(ctx, "a", time.Minute) }},
					{"Delete", func() { _ = store.Delete(ctx, "a") }},
				} {
					seed(t)
					recorder.takeOutermost()
					call.run()
					if !carriesKey(recorder.takeOutermost(), companion) {
						t.Errorf("%s sent nothing carrying the version key, so the pair can drift apart", call.name)
					}
				}
			})
		}
	}

	for key := range table {
		if !covered[key] {
			t.Errorf("the document's %q row is driven by nothing, so it decides nothing", key)
		}
	}
}

// casPortableRow is one operation of a compare-and-swap store, the commands it
// must send and the row of the document that must name them.
type casPortableRow struct {
	// name is what the subtest is called.
	name string
	// documented is the document's spelling of the operation, which is one cell
	// for several operations that become the same commands.
	documented string
	// sidecarOnly marks an operation the envelope leaves exactly as the store
	// underneath sends it, which the other table already describes.
	sidecarOnly bool
	call        func()
	// want is the commands this driver must send, in order, without the ones a
	// program issues once the server is running it.
	want []string
	// alsoNamed are words the cell must carry beside the commands, where the
	// modifier is what makes the mapping right.
	alsoNamed []string
	// never are commands this operation must not send.
	never []string
}

// carriesKey reports whether any recorded command carries this key.
func carriesKey(recorded [][]string, key string) bool {
	for _, cmd := range recorded {
		if slices.Contains(cmd[1:], key) {
			return true
		}
	}
	return false
}

// casPortableRows are the operations whose commands a versioned store changes.
//
// An operation that is not here sends what the store underneath sends, which
// the other table describes and mapping_test.go decides. Putting one here that
// does not change would be a row that passes because two tables agree rather
// than because either is right.
func casPortableRows(tb testing.TB, store CASStore, ctx context.Context, keys []string, representation string) []casPortableRow {
	tb.Helper()
	const set = "Set, SetTTL, Create, Replace and Swap"
	const many = "SetMany and AtomicSetMany"
	const versioned = "GetVersioned and Revision"
	const removals = "Delete, DeleteMany and AtomicDeleteMany"

	writer, _ := store.(iqkvs.BatchWriter)
	batcher, _ := store.(iqkvs.AtomicBatcher)
	reader, _ := store.(iqkvs.VersionedReader)
	numbers, _ := store.(iqkvs.NumericVersion)
	swapper, _ := store.(iqkvs.CompareAndSwapper)

	// The versioned read is the one row whose commands differ between the two
	// representations rather than being absent from one of them: the envelope
	// carries the version in the value, so one GET answers both halves, and the
	// sidecar keeps it in a key of its own, which one MGET reads beside the
	// value so that no write can land between them.
	read := []string{"MGET"}
	forbidden := []string{"GET"}
	if representation == "envelope" {
		read, forbidden = []string{"GET"}, []string{"MGET"}
	}

	return []casPortableRow{
		{
			name: "Set", documented: set,
			call: func() { _ = store.Set(ctx, "a", []byte("v")) },
			want: []string{"EVALSHA"}, never: []string{"SET"},
		},
		{
			name: "SetTTL", documented: set,
			call: func() { _ = store.(iqkvs.TTLWriter).SetTTL(ctx, "a", []byte("v"), time.Minute) },
			want: []string{"EVALSHA"}, never: []string{"SET"},
		},
		{
			name: "Create", documented: set,
			call: func() { _, _ = store.(iqkvs.ConditionalWriter).Create(ctx, "fresh", []byte("v"), iqkvs.WriteOptions{}) },
			want: []string{"EVALSHA"},
		},
		{
			name: "Replace", documented: set,
			call: func() { _, _ = store.(iqkvs.ConditionalWriter).Replace(ctx, "a", []byte("v"), iqkvs.WriteOptions{}) },
			want: []string{"EVALSHA"},
		},
		{
			name: "Swap", documented: set,
			call: func() { _, _, _ = store.(iqkvs.Swapper).Swap(ctx, "a", []byte("v"), iqkvs.WriteOptions{}) },
			want: []string{"EVALSHA"}, never: []string{"GETSET"},
		},
		{
			name: "SetMany", documented: many,
			call: func() {
				_ = writer.SetMany(ctx, []iqkvs.SetItem{{Key: "a", Value: []byte("1")}, {Key: "b", Value: []byte("2")}})
			},
			want: []string{"EVALSHA"}, never: []string{"MSET"},
		},
		{
			name: "AtomicSetMany", documented: many,
			call: func() {
				_ = batcher.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: "{s}a", Value: []byte("1")}, {Key: "{s}b", Value: []byte("2")}})
			},
			want: []string{"EVALSHA"}, never: []string{"MSET", "MULTI"},
		},
		{
			name: "CompareAndDelete", documented: "CompareAndDelete",
			call: func() { _, _ = swapper.CompareAndDelete(ctx, "a", iqkvs.Version{}) },
			want: []string{"EVALSHA"}, never: []string{"UNLINK", "DEL"},
		},
		{
			name: "Touch", documented: "Touch", sidecarOnly: true,
			call: func() { _, _ = store.(iqkvs.Toucher).Touch(ctx, "a", time.Minute) },
			want: []string{"PEXPIRE", "PEXPIRE"},
			// The count is in the cell because naming the command is not enough
			// here: one PEXPIRE and two are the difference between a version key
			// that expires with its value and one that outlives it, and a cell
			// that named the command once would describe both.
			alsoNamed: []string{"two"},
		},
		{
			name: "Persist", documented: "Persist", sidecarOnly: true,
			call: func() { _, _ = store.(iqkvs.Persister).Persist(ctx, "a") },
			want: []string{"PERSIST", "EXISTS", "PERSIST"},
		},
		{
			name: "GetAndTouch", documented: "GetAndTouch", sidecarOnly: true,
			call: func() { _, _, _ = store.(iqkvs.GetToucher).GetAndTouch(ctx, "a", time.Minute) },
			want: []string{"GETEX", "PEXPIRE"}, never: []string{"GET"},
		},
		{
			name: "Delete", documented: removals, sidecarOnly: true,
			call: func() { _ = store.Delete(ctx, "a") },
			want: []string{"UNLINK"}, never: []string{"DEL"},
		},
		{
			name: "DeleteMany", documented: removals, sidecarOnly: true,
			call: func() { _ = writer.DeleteMany(ctx, keys) },
			want: []string{"UNLINK"}, never: []string{"DEL"},
		},
		{
			name: "AtomicDeleteMany", documented: removals, sidecarOnly: true,
			call: func() { _ = batcher.AtomicDeleteMany(ctx, []string{"{s}a", "{s}b"}) },
			want: []string{"UNLINK"}, never: []string{"DEL"},
		},
		{
			name: "GetVersioned", documented: versioned,
			call: func() { _, _, _ = reader.GetVersioned(ctx, "a") },
			want: read, never: append([]string{"EVALSHA"}, forbidden...),
		},
		{
			name: "Revision", documented: versioned,
			call: func() { _, _, _ = numbers.Revision(ctx, "a") },
			want: read, never: append([]string{"EVALSHA"}, forbidden...),
		},
	}
}

// portableCommands is the vocabulary the over-claiming half of the gate reads a
// cell with.
//
// It is the commands this driver has any way of sending for a portable
// operation, so that a cell naming one of them is making a claim a run can
// refute. A modifier such as PX or IFEQ is not here: what arrives is recorded
// by its command name, so a modifier would be demanded of a record that cannot
// carry it, and the cells that turn on one name it through the row's alsoNamed
// instead.
func portableCommands() []string {
	return []string{
		"EVALSHA", "EVAL", "FCALL", "SET", "MSET", "GET", "MGET", "GETSET", "GETEX", "GETDEL",
		"PEXPIRE", "PERSIST", "EXISTS", "PTTL", "UNLINK", "DEL", "INCRBY", "APPEND",
		"MULTI", "EXEC", "WATCH", "SCAN", "DBSIZE", "FLUSHDB",
	}
}

// namesCommandInCapitals reports whether a cell names a command as a command.
//
// It is [namesCommand] without the case folding, because these cells are prose
// and the prose has words in it that are also command names: "EVALSHA of the
// set program" names one command rather than two, and a fold would read the
// English "set" as a SET this driver never sent.
func namesCommandInCapitals(cell, command string) bool {
	words := strings.FieldsFunc(cell, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
	return slices.Contains(words, command)
}

// flushScripts empties the server's script cache, which is what a restart, a
// failover and an operator all look like from a store that caches a program by
// its hash.
func flushScripts(tb testing.TB, store CASStore, ctx context.Context) {
	tb.Helper()
	client := store.Client()
	if err := client.Do(ctx, client.B().ScriptFlush().Build()).Error(); err != nil {
		tb.Fatalf("flushing the script cache: %v", err)
	}
}
