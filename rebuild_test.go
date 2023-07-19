package iqkvs_test

import (
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
)

func innerStore(caps iqkvs.Capability, level iqkvs.SupportLevel) *minimal {
	d := descriptorWith(caps, level)
	d.Driver = "inner"
	d.Implementation = "engine"
	d.Consistency = iqkvs.Linearizable
	d.Durability = iqkvs.Fsynced
	d.CounterEncoding = iqkvs.DecimalASCII
	d.Limits = iqkvs.Limits{MaxKeyBytes: 250, MaxValueBytes: 1 << 20}
	return &minimal{d}
}

func TestRebuildDropsAndNames(t *testing.T) {
	inner := innerStore(iqkvs.CapTTL|iqkvs.CapCounter|iqkvs.CapScan, iqkvs.Native)

	// This is the encryption case: an atomic increment of ciphertext is
	// nonsense, so the capability must go rather than be forwarded.
	d := iqkvs.RebuildDescriptor(inner, iqkvs.Rebuild{
		Wrapper: "aead",
		Drop:    iqkvs.CapCounter,
	})

	if d.Capabilities.HasAny(iqkvs.CapCounter) {
		t.Error("the counter capability survived a value-transforming wrapper")
	}
	if _, ok := d.Support[iqkvs.CapCounter]; ok {
		t.Error("the support entry survived after the capability was dropped")
	}
	if !d.Capabilities.Has(iqkvs.CapTTL | iqkvs.CapScan) {
		t.Error("unrelated capabilities were dropped")
	}
	if d.Implementation != "aead(engine)" {
		t.Errorf("Implementation = %q; the stack should be visible", d.Implementation)
	}
}

func TestRebuildDowngradesButNeverStrengthens(t *testing.T) {
	inner := innerStore(iqkvs.CapTTL|iqkvs.CapExists, iqkvs.Native)

	d := iqkvs.RebuildDescriptor(inner, iqkvs.Rebuild{
		Wrapper:   "slow",
		Downgrade: map[iqkvs.Capability]iqkvs.SupportLevel{iqkvs.CapExists: iqkvs.EmulatedWeak},
	})
	if got := d.SupportFor(iqkvs.CapExists); got != iqkvs.EmulatedWeak {
		t.Errorf("SupportFor = %v after downgrade", got)
	}

	weak := innerStore(iqkvs.CapExists, iqkvs.EmulatedWeak)
	assertPanics(t, "raising a support level", func() {
		iqkvs.RebuildDescriptor(weak, iqkvs.Rebuild{
			Wrapper:   "optimistic",
			Downgrade: map[iqkvs.Capability]iqkvs.SupportLevel{iqkvs.CapExists: iqkvs.Native},
		})
	})
}

func TestRebuildRejectsDowngradingWhatIsNotThere(t *testing.T) {
	inner := innerStore(iqkvs.CapTTL, iqkvs.Native)
	// A wrapper that downgrades a capability the inner store lacks is wrapping
	// something other than what it thinks it is.
	assertPanics(t, "downgrading an absent capability", func() {
		iqkvs.RebuildDescriptor(inner, iqkvs.Rebuild{
			Wrapper:   "confused",
			Downgrade: map[iqkvs.Capability]iqkvs.SupportLevel{iqkvs.CapWatch: iqkvs.EmulatedWeak},
		})
	})
}

func TestRebuildAddsOnlyEmulation(t *testing.T) {
	inner := innerStore(iqkvs.CapTTL, iqkvs.Native)

	d := iqkvs.RebuildDescriptor(inner, iqkvs.Rebuild{
		Wrapper: "emulate",
		Add:     map[iqkvs.Capability]iqkvs.SupportLevel{iqkvs.CapExists: iqkvs.EmulatedWeak},
	})
	if got := d.SupportFor(iqkvs.CapExists); got != iqkvs.EmulatedWeak {
		t.Errorf("an added capability is %v", got)
	}

	assertPanics(t, "adding a capability as native", func() {
		iqkvs.RebuildDescriptor(inner, iqkvs.Rebuild{
			Wrapper: "pretender",
			Add:     map[iqkvs.Capability]iqkvs.SupportLevel{iqkvs.CapExists: iqkvs.Native},
		})
	})
}

// A wrapper that shortens the usable key or value length must say so, or a
// caller validating against the inner limit validates against the wrong number.
func TestRebuildTransformsLimits(t *testing.T) {
	inner := innerStore(iqkvs.CapTTL, iqkvs.Native)
	const prefix = "tenant-42:"

	d := iqkvs.RebuildDescriptor(inner, iqkvs.Rebuild{
		Wrapper: "namespace",
		Limits: func(l iqkvs.Limits) iqkvs.Limits {
			l.MaxKeyBytes -= len(prefix)
			return l
		},
	})
	if want := 250 - len(prefix); d.Limits.MaxKeyBytes != want {
		t.Errorf("MaxKeyBytes = %d, want %d", d.Limits.MaxKeyBytes, want)
	}
}

func TestRebuildDoesNotMutateTheInnerDescriptor(t *testing.T) {
	inner := innerStore(iqkvs.CapTTL|iqkvs.CapCounter, iqkvs.Native)
	before := inner.Descriptor()

	iqkvs.RebuildDescriptor(inner, iqkvs.Rebuild{Wrapper: "w", Drop: iqkvs.CapCounter})

	after := inner.Descriptor()
	if !after.Capabilities.Has(iqkvs.CapCounter) {
		t.Fatal("rebuilding a wrapper's descriptor changed the wrapped store's own")
	}
	if len(before.Support) != len(after.Support) {
		t.Error("the inner support map was modified")
	}
}

func TestRebuildRejectsAnInconsistentResult(t *testing.T) {
	inner := innerStore(iqkvs.CapTTL, iqkvs.Native)
	assertPanics(t, "adding a capability bit without a support level", func() {
		iqkvs.RebuildDescriptor(inner, iqkvs.Rebuild{
			Wrapper: "sloppy",
			Mutate:  func(d *iqkvs.Descriptor) { d.Capabilities |= iqkvs.CapScan },
		})
	})
}

func TestIntersectTakesTheWeakestOfEverything(t *testing.T) {
	strong := innerStore(iqkvs.CapTTL|iqkvs.CapScan|iqkvs.CapCounter, iqkvs.Native).Descriptor()

	weak := descriptorWith(iqkvs.CapTTL|iqkvs.CapScan, iqkvs.EmulatedWeak)
	weak.Driver = "other"
	weak.Consistency = iqkvs.Eventual
	weak.Durability = iqkvs.Volatile
	weak.CounterEncoding = iqkvs.DecimalASCII
	weak.Limits = iqkvs.Limits{MaxKeyBytes: 64, MaxValueBytes: 0}
	weak.Scan = iqkvs.ScanDescriptor{MayDuplicate: true}

	d := iqkvs.IntersectDescriptors(strong, weak)

	if d.Capabilities.HasAny(iqkvs.CapCounter) {
		t.Error("a capability only one member has survived the intersection")
	}
	if got := d.SupportFor(iqkvs.CapTTL); got != iqkvs.EmulatedWeak {
		t.Errorf("support = %v, want the weaker of the two", got)
	}
	if d.Consistency != iqkvs.Eventual {
		t.Errorf("consistency = %v, want the weaker", d.Consistency)
	}
	if d.Durability != iqkvs.Volatile {
		t.Errorf("durability = %v, want the weaker", d.Durability)
	}
	if !d.Scan.MayDuplicate {
		t.Error("a scan hazard present in one member was dropped")
	}
	if d.Limits.MaxKeyBytes != 64 {
		t.Errorf("MaxKeyBytes = %d, want the smaller", d.Limits.MaxKeyBytes)
	}
	// Zero means "no known limit", not "zero bytes", so it must not win.
	if d.Limits.MaxValueBytes != 1<<20 {
		t.Errorf("MaxValueBytes = %d; an unknown limit should not override a known one", d.Limits.MaxValueBytes)
	}
}

// Members that encode counters differently cannot share them, so the
// combination has no counters at all.
func TestIntersectDropsCountersWhenEncodingsDiffer(t *testing.T) {
	a := descriptorWith(iqkvs.CapCounter, iqkvs.Native)
	a.CounterEncoding = iqkvs.DecimalASCII
	b := descriptorWith(iqkvs.CapCounter, iqkvs.Native)
	b.CounterEncoding = iqkvs.CounterEncodingNative

	d := iqkvs.IntersectDescriptors(a, b)
	if d.Capabilities.HasAny(iqkvs.CapCounter) {
		t.Error("counters survived across incompatible encodings")
	}
	if d.CounterEncoding != iqkvs.CounterEncodingNone {
		t.Errorf("CounterEncoding = %v", d.CounterEncoding)
	}
}

func TestIntersectOfNothing(t *testing.T) {
	d := iqkvs.IntersectDescriptors()
	if d.Capabilities != 0 {
		t.Error("an empty intersection has capabilities")
	}
}

func assertPanics(t *testing.T, what string, fn func()) {
	t.Helper()
	defer func() {
		r := recover()
		if r == nil {
			t.Errorf("%s did not panic; it is a programming error and must be found at construction", what)
			return
		}
		if msg, ok := r.(string); ok && !strings.Contains(msg, "iqkvs:") {
			t.Errorf("the panic message does not identify the package: %v", r)
		}
	}()
	fn()
}
