package redis

import (
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2/server"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/rediswire"
	"github.com/iqhive/iqkvs/kvtest"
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

// writeFunctionLibrary writes FUNCTION LIST's description of a library holding
// one function, registered with the description given.
func writeFunctionLibrary(peer *server.Peer, description string) {
	peer.WriteLen(4)
	peer.WriteBulk("library_name")
	peer.WriteBulk(functionLibraryName)
	peer.WriteBulk("functions")
	peer.WriteLen(1)
	peer.WriteLen(4)
	peer.WriteBulk("name")
	peer.WriteBulk(scriptsFor(repPlain).swap.name)
	peer.WriteBulk("description")
	peer.WriteBulk(description)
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
			peer.WriteLen(1)
			writeFunctionLibrary(peer, rediswire.FunctionLibraryRevision)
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
