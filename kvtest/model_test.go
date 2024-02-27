package kvtest_test

import (
	"errors"
	"go/build"
	"slices"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sliceutil"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
)

// The model must pass the suite it exists to support. If the oracle does not
// satisfy the contract, every differential comparison against it is measuring
// the wrong thing.
func TestModelConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return kvtest.NewModel(clock)
	}, kvtest.WithClock(clock))
}

// An oracle that shares code with the implementation it checks agrees with it
// about the bugs too. This is the check that keeps them independent.
func TestModelDoesNotImportAnEngine(t *testing.T) {
	pkg, err := build.Import("github.com/iqhive/iqkvs/kvtest", "", 0)
	if err != nil {
		t.Fatal(err)
	}

	forbidden := []string{
		"github.com/iqhive/iqkvs/memory",
		"github.com/iqhive/iqkvs/driver",
	}
	for _, imp := range pkg.Imports {
		for _, bad := range forbidden {
			if strings.HasPrefix(imp, bad) {
				t.Errorf("kvtest imports %q; the reference model must be independent of what it checks", imp)
			}
		}
	}
}

// A driver author who depends on this package must not thereby acquire a
// dependency, which was the reason for keeping it standard-library-only.
func TestKvtestUsesOnlyTheStandardLibrary(t *testing.T) {
	pkg, err := build.Import("github.com/iqhive/iqkvs/kvtest", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, imp := range pkg.Imports {
		if strings.HasPrefix(imp, "github.com/iqhive/iqkvs") {
			continue
		}
		if strings.Contains(strings.SplitN(imp, "/", 2)[0], ".") {
			t.Errorf("kvtest imports the third-party package %q", imp)
		}
	}
}

func TestModelExpirySweepEmitsExpiryEvents(t *testing.T) {
	clock := kvtest.NewClock()
	m := kvtest.NewModel(clock)
	t.Cleanup(func() { _ = m.Close() })

	ctx := testutil.CleanupContext(t)
	if err := m.SetTTL(ctx, "temporary", []byte("v"), 60_000_000_000); err != nil { // one minute
		t.Fatal(err)
	}
	if err := m.Set(ctx, "permanent", []byte("v")); err != nil {
		t.Fatal(err)
	}

	if n := m.Sweep(); n != 0 {
		t.Errorf("swept %d entries before anything expired", n)
	}

	clock.Advance(120_000_000_000) // two minutes
	if n := m.Sweep(); n != 1 {
		t.Errorf("swept %d entries, want 1", n)
	}
	if _, found, _ := m.Get(ctx, "permanent"); !found {
		t.Error("the sweep removed an entry that had no expiry")
	}
}

func TestModelVersionTokensAreNotPortableBetweenInstances(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	a := kvtest.NewModel(nil)
	b := kvtest.NewModel(nil)
	t.Cleanup(func() { _ = a.Close(); _ = b.Close() })

	if err := a.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := b.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}

	vv, _, err := a.GetVersioned(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}

	// Accepting this would let a compare-and-swap succeed against a store the
	// caller never read.
	swapped, _, err := b.CompareAndSwap(ctx, "k", vv.Version, []byte("x"), iqkvs.WriteOptions{})
	if swapped {
		t.Fatal("a version token from another store was accepted")
	}
	if err == nil {
		t.Error("a foreign token was silently treated as a mismatch rather than rejected")
	}
}

func TestModelDumpReportsLiveEntriesOnly(t *testing.T) {
	clock := kvtest.NewClock()
	m := kvtest.NewModel(clock)
	t.Cleanup(func() { _ = m.Close() })
	ctx := testutil.CleanupContext(t)

	if err := m.Set(ctx, "keeps", []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := m.SetTTL(ctx, "goes", []byte("2"), 60_000_000_000); err != nil {
		t.Fatal(err)
	}
	clock.Advance(120_000_000_000)

	got := sliceutil.Sorted(func(yield func(string) bool) {
		for k := range m.Dump() {
			if !yield(k) {
				return
			}
		}
	})
	if !slices.Equal(got, []string{"keeps"}) {
		t.Errorf("Dump returned %v; an expired entry is not live", got)
	}
}

// A fake that withholds a capability must be consistent about it: the
// descriptor, the feature set and the method must agree, or code tested against
// it is being told three different things.
func TestFakeWithholdsConsistently(t *testing.T) {
	f := kvtest.NewFake(kvtest.FakeOptions{
		Withhold: iqkvs.CapCounter | iqkvs.CapWatch | iqkvs.CapTxn,
	})
	t.Cleanup(func() { _ = f.Close() })

	if err := iqkvs.CheckDescriptorConsistency(f); err != nil {
		t.Errorf("a fake's own views of itself disagree: %v", err)
	}

	d := iqkvs.Inspect(f)
	for _, c := range []iqkvs.Capability{iqkvs.CapCounter, iqkvs.CapWatch, iqkvs.CapTxn} {
		if d.Capabilities.HasAny(c) {
			t.Errorf("%v is still advertised", c)
		}
	}
	if !d.Capabilities.Has(iqkvs.CapTTL) {
		t.Error("an unrelated capability was withheld")
	}

	features := iqkvs.FeaturesOf(f)
	if _, ok := features.Counter(); ok {
		t.Error("the feature set still reports counters")
	}
	if _, ok := features.TTLWriter(); !ok {
		t.Error("the feature set lost an unrelated capability")
	}

	// The method exists, because Go interfaces are static, so it must refuse.
	if _, err := f.Increment(testutil.CleanupContext(t), "k", 1, 0); !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Errorf("a withheld method returned %v, want ErrUnsupported", err)
	}
}

func TestFakeConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return kvtest.NewFake(kvtest.FakeOptions{Clock: clock})
	}, kvtest.WithClock(clock))
}

// A store missing several capabilities must still pass every case that applies
// to it, and the suite must skip the rest rather than failing them.
func TestFakeWithWithheldCapabilitiesConformance(t *testing.T) {
	clock := kvtest.NewClock()
	withhold := iqkvs.CapWatch | iqkvs.CapTxn | iqkvs.CapImage |
		iqkvs.CapAtomicBatch | iqkvs.CapValueCAS | iqkvs.CapView

	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return kvtest.NewFake(kvtest.FakeOptions{Clock: clock, Withhold: withhold})
	}, kvtest.WithClock(clock))
}

func TestFakeEnforcesItsLimits(t *testing.T) {
	f := kvtest.NewFake(kvtest.FakeOptions{
		Limits: &iqkvs.Limits{MaxKeyBytes: 8, MaxValueBytes: 16},
	})
	t.Cleanup(func() { _ = f.Close() })
	ctx := testutil.CleanupContext(t)

	if err := f.Set(ctx, "short", []byte("small")); err != nil {
		t.Fatalf("a value within the limits was rejected: %v", err)
	}
	if err := f.Set(ctx, "a-much-longer-key", []byte("v")); !errors.Is(err, iqkvs.ErrKeyTooLarge) {
		t.Errorf("an oversized key returned %v", err)
	}
	if err := f.Set(ctx, "k", []byte("a value that is definitely too long")); !errors.Is(err, iqkvs.ErrValueTooLarge) {
		t.Errorf("an oversized value returned %v", err)
	}
}

func TestFakeCanFailRequirements(t *testing.T) {
	// The fake exists so that a caller's requirements checking can be tested
	// against a store that falls short, without needing such a backend.
	f := kvtest.NewFake(kvtest.FakeOptions{
		Consistency: iqkvs.Eventual,
		Durability:  iqkvs.Volatile,
		Retention:   iqkvs.MayEvict,
	})
	t.Cleanup(func() { _ = f.Close() })

	err := iqkvs.Require(f, iqkvs.Requirements{
		MinConsistency: iqkvs.Linearizable,
		MinDurability:  iqkvs.Fsynced,
		NoEviction:     true,
	})
	if err == nil {
		t.Fatal("a store falling short of every requirement passed the check")
	}
}
