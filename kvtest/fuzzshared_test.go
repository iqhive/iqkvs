package kvtest

import (
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// A differential that cannot report a difference is four independent model
// checks wearing a comparison's name, so the comparison is shown finding one.
//
// The two cases are the two kinds of difference it exists for. The first is a
// key whose value differs, which a reader expects. The second is a key outside
// the compared keyspace: nothing in the per-key comparison can see it, and the
// count is what catches it, which is why the count is there.
func TestTheDifferentialComparisonFindsADifference(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	first := NewFake(FakeOptions{Clock: NewClock()})
	second := NewFake(FakeOptions{Clock: NewClock()})
	defer func() { _ = iqkvs.Close(first) }()
	defer func() { _ = iqkvs.Close(second) }()

	support := supportedByEveryStore([]iqkvs.Store{first, second})
	if !support.exists || !support.exactLen {
		t.Fatal("two fakes should share every operation this comparison reads")
	}

	observe := func(store iqkvs.Store) differentialObservation {
		t.Helper()
		o, err := observeStore(ctx, store, support)
		if err != nil {
			t.Fatalf("observing the store: %v", err)
		}
		return o
	}

	for _, store := range []iqkvs.Store{first, second} {
		if err := store.Set(ctx, "a", []byte("one")); err != nil {
			t.Fatal(err)
		}
	}
	if diff := compareObservations(observe(first), observe(second)); diff != "" {
		t.Fatalf("two stores given the same program were reported as differing: %s", diff)
	}

	if err := second.Set(ctx, "a", []byte("two")); err != nil {
		t.Fatal(err)
	}
	diff := compareObservations(observe(first), observe(second))
	if !strings.Contains(diff, `"a"`) {
		t.Errorf("a key holding a different value was reported as %q", diff)
	}

	if err := second.Set(ctx, "a", []byte("one")); err != nil {
		t.Fatal(err)
	}
	// A key nobody compares, which only the count can see.
	if err := second.Set(ctx, "a-ghost", []byte("nobody asked for this")); err != nil {
		t.Fatal(err)
	}
	diff = compareObservations(observe(first), observe(second))
	if !strings.Contains(diff, "entries") {
		t.Errorf("a store holding one more entry than the other was reported as %q", diff)
	}
}

// The arms are given the operations they all share, so that the same program
// means the same work everywhere. A store missing one must take it away from
// every arm rather than run a program of its own.
func TestTheDifferentialAsksOnlyWhatEveryArmCanDo(t *testing.T) {
	full := NewFake(FakeOptions{Clock: NewClock()})
	restricted := NewFake(FakeOptions{Clock: NewClock(), Withhold: iqkvs.CapCounter})
	defer func() { _ = iqkvs.Close(full) }()
	defer func() { _ = iqkvs.Close(restricted) }()

	support := supportedByEveryStore([]iqkvs.Store{full, restricted})
	if support.counter {
		t.Error("one arm has no counter and the shared support set still claims one")
	}
	if !support.swap || !support.conditional || !support.ttl {
		t.Errorf("the shared support set dropped more than the counter: %+v", support)
	}
	if alone := supportedByEveryStore([]iqkvs.Store{full}); !alone.counter {
		t.Error("a store with a counter was read as having none")
	}
}

// The program is decoded once, from a fixed number of bytes per step, because a
// program decoded per store is a different program per store.
func TestADifferentialProgramDecodesTheSameWayForEveryArm(t *testing.T) {
	program := []byte{diffSet, 0, 4, 0, diffIncrement, 1, 131, 0, diffGet, 2, 0, 0, diffAdvance, 0, 0, 3}
	steps := decodeDifferentialProgram(program)
	if len(steps) != 4 {
		t.Fatalf("sixteen bytes decoded to %d steps", len(steps))
	}
	if steps[0].op != diffSet || steps[1].op != diffIncrement || steps[3].op != diffAdvance {
		t.Errorf("the steps decoded as %+v", steps)
	}
	// A trailing part of a step is not a step, so two programs that differ
	// only in a tail shorter than a step decode alike.
	withTail := make([]byte, 0, len(program)+2)
	withTail = append(withTail, program...)
	withTail = append(withTail, 1, 2)
	if len(decodeDifferentialProgram(withTail)) != len(steps) {
		t.Error("two bytes that cannot make a step were decoded as one")
	}
	for _, step := range steps {
		if step.op < 0 || step.op >= diffOpCount {
			t.Errorf("a step decoded to operation %d, which is not one", step.op)
		}
	}
}

// Every seed of this target is in this target's encoding, which is the one
// mistake that would make the seed corpus a handful of single steps.
func TestTheDifferentialSeedsAreWholeSteps(t *testing.T) {
	for i, seed := range differentialSeeds() {
		if len(seed)%4 != 0 {
			t.Errorf("seed %d is %d bytes, which is not a whole number of steps", i, len(seed))
		}
	}
	longest := 0
	for _, seed := range differentialSeeds() {
		if steps := len(decodeDifferentialProgram(seed)); steps > longest {
			longest = steps
		}
	}
	if longest < 3 {
		t.Errorf("the longest seed is %d steps, which is not a program", longest)
	}
}
