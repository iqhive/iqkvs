package redis

import (
	"errors"
	"testing"

	"github.com/iqhive/iqkvs"
)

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
