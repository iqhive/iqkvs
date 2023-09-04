package iqkvs_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// minimal implements only the portable interface.
type minimal struct{ desc iqkvs.Descriptor }

func (m *minimal) Get(context.Context, string) ([]byte, bool, error) { return nil, false, nil }
func (m *minimal) Set(context.Context, string, []byte) error         { return nil }
func (m *minimal) Delete(context.Context, string) error              { return nil }
func (m *minimal) Descriptor() iqkvs.Descriptor                      { return m.desc }

// capable implements a handful of optional interfaces, so that the descriptor
// and the method set can be compared for real.
type capable struct {
	minimal
}

func (c *capable) SetTTL(context.Context, string, []byte, time.Duration) error { return nil }
func (c *capable) Exists(context.Context, string) (bool, error)                { return false, nil }
func (c *capable) Increment(context.Context, string, int64, time.Duration) (int64, error) {
	return 0, nil
}

func descriptorWith(caps iqkvs.Capability, level iqkvs.SupportLevel) iqkvs.Descriptor {
	d := iqkvs.Descriptor{
		Driver:       "test",
		Capabilities: caps,
		Support:      map[iqkvs.Capability]iqkvs.SupportLevel{},
	}
	// Every bit that is set gets a level. A descriptor advertising a capability
	// without one is malformed, and RebuildDescriptor rejects it, which is how
	// this helper's earlier fixed list of bits was found to be incomplete.
	for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
		if caps&bit != 0 {
			d.Support[bit] = level
		}
	}
	return d
}

func TestCapabilitySetOperations(t *testing.T) {
	c := iqkvs.CapTTL | iqkvs.CapScan | iqkvs.CapWatch

	if !c.Has(iqkvs.CapTTL | iqkvs.CapScan) {
		t.Error("Has should be true when every requested capability is present")
	}
	if c.Has(iqkvs.CapTTL | iqkvs.CapCounter) {
		t.Error("Has should be false when one requested capability is absent")
	}
	if !c.HasAny(iqkvs.CapTTL | iqkvs.CapCounter) {
		t.Error("HasAny should be true when one requested capability is present")
	}
	if iqkvs.Capability(0).HasAny(iqkvs.CapTTL) {
		t.Error("the empty set has nothing")
	}
}

func TestCapabilityStringNamesEveryBit(t *testing.T) {
	if got := iqkvs.Capability(0).String(); got != "none" {
		t.Errorf("empty set rendered as %q", got)
	}
	got := (iqkvs.CapTTL | iqkvs.CapCounter).String()
	if !strings.Contains(got, "ttl") || !strings.Contains(got, "counter") {
		t.Errorf("rendered as %q", got)
	}
	// A bit nobody named must be visible, or adding a capability and forgetting
	// its name makes it silently invisible in every diagnostic.
	if got := iqkvs.Capability(1 << 62).String(); !strings.Contains(got, "unnamed") {
		t.Errorf("an unnamed capability rendered as %q", got)
	}
}

func TestSupportLevelsAreOrdered(t *testing.T) {
	levels := []iqkvs.SupportLevel{
		iqkvs.Unsupported, iqkvs.Unknown, iqkvs.EmulatedWeak, iqkvs.EmulatedStrong, iqkvs.Native,
	}

	count := len(levels) - 1
	for i := 0; i < count; i++ {

		if !levels[i+1].AtLeast(levels[i]) {
			t.Errorf("%v should be at least %v", levels[i+1], levels[i])
		}
		if levels[i].AtLeast(levels[i+1]) {
			t.Errorf("%v should not be at least %v", levels[i], levels[i+1])
		}

	}

	if got := iqkvs.WeakerSupport(iqkvs.Native, iqkvs.EmulatedWeak); got != iqkvs.EmulatedWeak {
		t.Errorf("WeakerSupport = %v", got)
	}
}

// An advertised capability with no support level must read as Unknown, not as
// Native. Guessing would let an unverified claim satisfy a strict requirement.
func TestUnstatedSupportLevelIsUnknownNotNative(t *testing.T) {
	d := iqkvs.Descriptor{
		Capabilities: iqkvs.CapTTL,
		Support:      map[iqkvs.Capability]iqkvs.SupportLevel{},
	}
	if got := d.SupportFor(iqkvs.CapTTL); got != iqkvs.Unknown {
		t.Errorf("SupportFor = %v, want unknown", got)
	}
	if got := d.SupportFor(iqkvs.CapScan); got != iqkvs.Unsupported {
		t.Errorf("an absent capability reported %v", got)
	}
}

// This is the check that makes five views of one fact safe to have.
func TestDescriptorAndInterfacesMustAgree(t *testing.T) {
	honest := &capable{minimal{descriptorWith(iqkvs.CapTTL|iqkvs.CapExists|iqkvs.CapCounter, iqkvs.Native)}}
	if err := iqkvs.CheckDescriptorConsistency(honest); err != nil {
		t.Errorf("an honest store failed the check: %v", err)
	}

	// Advertises expiry it cannot perform: a caller checks, proceeds, and fails
	// at the call.
	overclaiming := &minimal{descriptorWith(iqkvs.CapTTL, iqkvs.Native)}
	err := iqkvs.CheckDescriptorConsistency(overclaiming)
	if err == nil || !strings.Contains(err.Error(), "no method for it") {
		t.Errorf("an overclaiming store passed the check: %v", err)
	}

	// Provides expiry but does not advertise it: a caller takes a slower path
	// forever, and a wrapper that dropped the capability while still forwarding
	// the method has made its own descriptor a lie.
	underclaiming := &capable{minimal{descriptorWith(iqkvs.CapExists|iqkvs.CapCounter, iqkvs.Native)}}
	err = iqkvs.CheckDescriptorConsistency(underclaiming)
	if err == nil || !strings.Contains(err.Error(), "missing from the descriptor") {
		t.Errorf("an underclaiming store passed the check: %v", err)
	}
}

func TestFeaturesOfBuildsFromTypeAssertions(t *testing.T) {
	f := iqkvs.FeaturesOf(&capable{minimal{descriptorWith(0, iqkvs.Native)}})

	if _, ok := f.TTLWriter(); !ok {
		t.Error("TTLWriter was not detected")
	}
	if _, ok := f.Exister(); !ok {
		t.Error("Exister was not detected")
	}
	if _, ok := f.Counter(); !ok {
		t.Error("Counter was not detected")
	}
	if _, ok := f.Scanner(); ok {
		t.Error("Scanner was detected on a store that has none")
	}
	if _, ok := f.ManagedStore(); ok {
		t.Error("ManagedStore was detected on a store that owns nothing")
	}

	want := iqkvs.CapTTL | iqkvs.CapExists | iqkvs.CapCounter
	if got := f.Capabilities(); got != want {
		t.Errorf("Capabilities = %v, want %v", got, want)
	}
}

func TestInspectOfAStoreWithoutADescriptor(t *testing.T) {
	type bare struct{ iqkvs.Store }
	d := iqkvs.Inspect(bare{})

	if d.Capabilities != 0 {
		t.Error("a store that says nothing about itself was credited with capabilities")
	}
	if err := iqkvs.Require(bare{}, iqkvs.Requirements{Capabilities: iqkvs.CapTTL}); err == nil {
		t.Error("a silent store satisfied a requirement")
	}
}

func TestRequireReportsEveryUnmetRequirement(t *testing.T) {
	store := &capable{minimal{func() iqkvs.Descriptor {
		d := descriptorWith(iqkvs.CapTTL|iqkvs.CapExists|iqkvs.CapCounter, iqkvs.EmulatedWeak)
		d.Consistency = iqkvs.Eventual
		d.Durability = iqkvs.Volatile
		d.Retention = iqkvs.MayEvict
		d.Limits = iqkvs.Limits{MaxValueBytes: 1024}
		return d
	}()}}

	err := iqkvs.Require(store, iqkvs.Requirements{
		Capabilities:   iqkvs.CapTTL | iqkvs.CapCounter | iqkvs.CapScan,
		MinSupport:     iqkvs.Native,
		MinConsistency: iqkvs.Linearizable,
		MinDurability:  iqkvs.Fsynced,
		NoEviction:     true,
		MaxValueBytes:  1 << 20,
	})
	if err == nil {
		t.Fatal("a store meeting none of these requirements passed")
	}
	if !errors.Is(err, iqkvs.ErrRequirementsNotMet) {
		t.Error("the error does not wrap ErrRequirementsNotMet")
	}

	msg := err.Error()
	// Every failure is reported, not just the first, so a misconfiguration is
	// fixed in one pass rather than one restart at a time.
	for _, want := range []string{
		"scan is not supported", "ttl is emulated-weak", "counter is emulated-weak",
		"read consistency is eventual", "durability is volatile", "may evict", "1024 bytes",
	} {
		if !strings.Contains(msg, want) {
			t.Errorf("the error does not mention %q:\n%s", want, msg)
		}
	}
}

func TestRequireAcceptsWeakEmulationWhenAllowed(t *testing.T) {
	store := &capable{minimal{descriptorWith(iqkvs.CapTTL|iqkvs.CapExists|iqkvs.CapCounter, iqkvs.EmulatedWeak)}}

	req := iqkvs.Requirements{
		Capabilities: iqkvs.CapExists | iqkvs.CapCounter,
		MinSupport:   iqkvs.Native,
	}
	if err := iqkvs.Require(store, req); err == nil {
		t.Fatal("weak emulation satisfied a demand for native support")
	}

	// A caller may accept a slow existence check while still insisting that
	// counters are atomic.
	req.AllowEmulatedWeak = iqkvs.CapExists
	err := iqkvs.Require(store, req)
	if err == nil {
		t.Fatal("the counter requirement was dropped along with the exists one")
	}
	if strings.Contains(err.Error(), "exists is") {
		t.Errorf("the permitted weak capability was still reported: %v", err)
	}
	if !strings.Contains(err.Error(), "counter is emulated-weak") {
		t.Errorf("the counter requirement was not enforced: %v", err)
	}
}

// An unverified capability is not a capability.
func TestStrictRequireRejectsUnknownSupport(t *testing.T) {
	store := &capable{minimal{descriptorWith(iqkvs.CapTTL|iqkvs.CapExists|iqkvs.CapCounter, iqkvs.Unknown)}}
	req := iqkvs.Requirements{Capabilities: iqkvs.CapTTL}

	if err := iqkvs.Require(store, req); err != nil {
		t.Errorf("a non-strict check rejected unknown support: %v", err)
	}
	req.Strict = true
	err := iqkvs.Require(store, req)
	if err == nil || !strings.Contains(err.Error(), "unknown") {
		t.Errorf("a strict check accepted unknown support: %v", err)
	}
}

func TestRequireIsAllocationConsciousOnSuccess(t *testing.T) {
	// Startup-time check, so this is about not being wasteful rather than a
	// hot path; the assertion exists so a future implementation cannot make it
	// quadratic without noticing.
	store := &capable{minimal{descriptorWith(iqkvs.CapTTL|iqkvs.CapExists|iqkvs.CapCounter, iqkvs.Native)}}
	req := iqkvs.Requirements{Capabilities: iqkvs.CapTTL | iqkvs.CapCounter}
	if n := testing.AllocsPerRun(50, func() {
		if err := iqkvs.Require(store, req); err != nil {
			t.Fatal(err)
		}
	}); n > 4 {
		t.Errorf("Require allocated %.1f times on the success path", n)
	}
}
