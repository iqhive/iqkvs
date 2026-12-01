package legacy_test

import (
	"testing"

	"github.com/iqhive/iqkvs/legacy"
	"github.com/iqhive/iqkvs/memory"
)

// the legacy adapter scope says the adapter never touches hot paths. That is a constraint and
// not a measurement, so it is checked by a gate rather than reported as a
// figure: an absolute allocation count for a load and for a save, stated here,
// failing if it rises.
//
// Absolute rather than comparative on purpose. A comparison needs a reference
// machine and a noise gate before it means anything, and this
// question does not: either the adapter allocates per call or it does not, and
// the count does not move with the machine. What the numbers below are is the
// store's own cost plus whatever the adapter adds, and what the gate holds is
// that the second part stays at zero.
//
// How the adapter compares with the incumbent is a different question and is
// deliberately not answered anywhere in a document. go-cache is pinned in the
// v0.3.0 competitors lock, so if that comparison is ever wanted it is a cell in
// the in-process bake-off, rendered by benchtables into a marked region with
// its label, its date and its machine.
const (
	// allowedLoadAllocations is one: the value the store returns belongs to
	// the caller, so the store copies it out. Measured against a wrapper that
	// only forwards, the adapter adds none of it.
	allowedLoadAllocations = 1

	// allowedSaveAllocations is two: the store copies the value it is given,
	// because it must own what it keeps, and records the entry. Measured the
	// same way, the adapter adds none of it either.
	//
	// Both counts are the store's and not the adapter's, which is exactly what
	// a gate on an adapter that must not touch hot paths should read: the
	// numbers move when memory.Balanced changes and never when this package
	// does, and a rise here is the signal that this package started allocating.
	allowedSaveAllocations = 2
)

// TestAllocationsPerLoadAndSave is the gate.
func TestAllocationsPerLoadAndSave(t *testing.T) {
	if raceDetector {
		t.Skip("under the race detector an operation is charged the detector's own bookkeeping; " +
			"make gates runs this in a plain build")
	}

	g := legacy.Adapt(memory.NewBalanced(memory.Config{}))
	value := []byte("a value of an ordinary size")
	if err := g.StorageSave("k", value); err != nil {
		t.Fatal(err)
	}

	if got := testing.AllocsPerRun(200, func() {
		if _, err := g.StorageLoad("k"); err != nil {
			t.Fatal(err)
		}
	}); got > allowedLoadAllocations {
		t.Errorf("StorageLoad allocates %.0f times, and the gate is %d", got, allowedLoadAllocations)
	}

	if got := testing.AllocsPerRun(200, func() {
		if err := g.StorageSave("k", value); err != nil {
			t.Fatal(err)
		}
	}); got > allowedSaveAllocations {
		t.Errorf("StorageSave allocates %.0f times, and the gate is %d", got, allowedSaveAllocations)
	}
}

// TestAllocationsOnAMiss is the other half of the read path, and the one an
// adapter is most likely to get wrong: a miss that builds an error allocates on
// every miss, and a cache's misses are not rare.
func TestAllocationsOnAMiss(t *testing.T) {
	if raceDetector {
		t.Skip("under the race detector an operation is charged the detector's own bookkeeping; " +
			"make gates runs this in a plain build")
	}

	// With the Redis semantics a miss is (nil, nil) and costs nothing at all,
	// which is the case worth pinning: the default returns a sentinel, which is
	// also free because it is one value and not one per call.
	for name, g := range map[string]legacy.GenericKVStore{
		"default":        legacy.Adapt(memory.NewBalanced(memory.Config{})),
		"redisSemantics": legacy.Adapt(memory.NewBalanced(memory.Config{}), legacy.WithRedisMissSemantics()),
	} {
		t.Run(name, func(t *testing.T) {
			if got := testing.AllocsPerRun(200, func() {
				_, _ = g.StorageLoad("absent")
			}); got != 0 {
				t.Errorf("a miss allocates %.0f times; the miss error is one value, not one per call", got)
			}
		})
	}
}
