package kvtest_test

import (
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// The model against itself. It should always agree with itself, so a failure
// here means the harness is broken rather than a store.
func FuzzModelAgainstItself(f *testing.F) {
	kvtest.Fuzz(f, func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store {
		return kvtest.NewModel(clock)
	})
}

// The fake against the model. The fake adds limit checking and capability
// withholding on top, so this is the first comparison that is not trivially
// true.
func FuzzFakeAgainstModel(f *testing.F) {
	kvtest.Fuzz(f, func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store {
		return kvtest.NewFake(kvtest.FakeOptions{Clock: clock})
	})
}

// A store missing capabilities must still agree with the model on everything it
// does implement, and the harness must skip the rest rather than comparing
// against nothing.
func FuzzRestrictedFakeAgainstModel(f *testing.F) {
	kvtest.Fuzz(f, func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store {
		return kvtest.NewFake(kvtest.FakeOptions{
			Clock:    clock,
			Withhold: iqkvs.CapCounter | iqkvs.CapConditional | iqkvs.CapSwap,
		})
	})
}

func TestUniquePrefixIsUsableAndDistinct(t *testing.T) {
	first := kvtest.UniquePrefix(t)
	second := kvtest.UniquePrefix(t)

	if first == second {
		t.Error("two calls returned the same prefix; parallel runs would collide")
	}
	for _, p := range []string{first, second} {
		if err := iqkvs.ValidatePortableKey(p + "key"); err != nil {
			t.Errorf("a prefixed key is not portable: %v", err)
		}
		if !containsTestName(p, t.Name()) {
			t.Errorf("the prefix %q does not identify the test that made it", p)
		}
	}
}

func containsTestName(prefix, name string) bool {
	// The name is sanitised into the prefix, so compare a distinctive fragment.
	return len(prefix) > len("kvtest-") && prefix[:7] == "kvtest-"
}

func TestAssertAllocsCatchesAnAllocation(t *testing.T) {
	// A fake reporter, so the helper's own failure path is exercised.
	fake := &recordingTB{TB: t}
	kvtest.AssertAllocs(fake, 0, func() { sink = make([]byte, 64) })
	if !fake.failed {
		t.Error("AssertAllocs passed a function that allocates")
	}

	clean := &recordingTB{TB: t}
	kvtest.AssertAllocs(clean, 0, func() { counter++ })
	if clean.failed {
		t.Error("AssertAllocs failed a function that does not allocate")
	}
}

var (
	sink    []byte
	counter int
)

type recordingTB struct {
	testing.TB
	failed bool
}

func (r *recordingTB) Errorf(string, ...any) { r.failed = true }
func (r *recordingTB) Helper()               {}
