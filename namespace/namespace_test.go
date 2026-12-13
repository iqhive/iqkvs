package namespace_test

import (
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/namespace"
)

// A composed Clear adds a capability instead of downgrading one. The wrapper
// must preserve that distinction when the inner store can enumerate and batch
// delete but has no Clear to weaken.
func TestClearIsComposedOverAStoreThatCannotClear(t *testing.T) {
	inner := kvtest.NewFake(kvtest.FakeOptions{Withhold: iqkvs.CapClear | iqkvs.CapPrefixDelete})
	s := namespace.Prefix(inner, "ns")

	d := iqkvs.Inspect(s)
	if !d.Capabilities.Has(iqkvs.CapClear) {
		t.Fatal("the namespace does not claim the Clear it composes")
	}
	if got := d.Support[iqkvs.CapClear]; got != iqkvs.EmulatedWeak {
		t.Errorf("the composed Clear is %v; an enumeration and a batch delete is emulated-weak", got)
	}
	clearer, ok := iqkvs.FeaturesOf(s).Clearer()
	if !ok {
		t.Fatal("the descriptor claims Clear and the feature set does not offer it")
	}

	ctx := t.Context()
	for _, k := range []string{"a", "b"} {
		if err := s.Set(ctx, k, []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	if err := inner.Set(ctx, "outside", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := clearer.Clear(ctx); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"a", "b"} {
		if _, found, err := s.Get(ctx, k); err != nil || found {
			t.Errorf("%s survived Clear: %v, %v", k, found, err)
		}
	}
	if _, found, _ := inner.Get(ctx, "outside"); !found {
		t.Error("Clear removed a key outside the namespace")
	}
}

// Over a store that can clear, the composed Clear is still a downgrade, and
// the level the inner store had is replaced by the weaker one.
func TestClearIsDowngradedOverAStoreThatClears(t *testing.T) {
	s := namespace.Prefix(kvtest.NewFake(kvtest.FakeOptions{Withhold: iqkvs.CapPrefixDelete}), "ns")
	if got := iqkvs.Inspect(s).Support[iqkvs.CapClear]; got != iqkvs.EmulatedWeak {
		t.Errorf("Clear over a store that clears is %v, want emulated-weak", got)
	}
}

// Bytes is always -1 here, so a caller who insists on a native size must be
// refused even where the store underneath has one.
func TestAStrictRequirementForBytesFails(t *testing.T) {
	inner := kvtest.NewFake(kvtest.FakeOptions{})
	want := iqkvs.Requirements{Capabilities: iqkvs.CapBytes, MinSupport: iqkvs.Native, Strict: true}
	if err := iqkvs.Require(inner, want); err != nil {
		t.Fatalf("the store underneath has no native size, so this test would prove nothing: %v", err)
	}
	s := namespace.Prefix(inner, "ns")
	if err := iqkvs.Require(s, want); err == nil {
		t.Error("a namespace that cannot weigh itself met a strict requirement for a native size")
	}
	if got, was := s.Descriptor().SupportFor(iqkvs.CapLen), inner.Descriptor().SupportFor(iqkvs.CapLen); got != was {
		t.Errorf("the count went from %v to %v with the size", was, got)
	}
}

// Results are appended, so a caller's earlier results in the buffer survive
// and are not mistaken for this namespace's.
func TestABatchReadAppendsToTheCallersSlice(t *testing.T) {
	s := namespace.Prefix(kvtest.NewFake(kvtest.FakeOptions{}), "ns")
	dst := make([]iqkvs.GetResult, 1, 8)
	dst[0].Key = "ns:earlier"
	got, err := s.GetMany(t.Context(), []string{"a", "b"}, dst)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || got[0].Key != "ns:earlier" || got[1].Key != "a" || got[2].Key != "b" {
		t.Errorf("the batch returned %v", got)
	}
}
