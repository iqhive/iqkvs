package iqkvs_test

import (
	"errors"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/errutil"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// jsonish is a minimal transforming codec, so this file need not import the
// codec package and create a cycle.
type jsonish struct{}

func (jsonish) Encode(dst []byte, v int) ([]byte, error) {
	return append(dst, byte('a'+v%26)), nil
}

func (jsonish) Decode(src []byte) (int, error) {
	if len(src) != 1 {
		return 0, errors.New("bad length")
	}
	return int(src[0] - 'a'), nil
}

// passthrough is an identity codec.
type passthrough struct{}

func (passthrough) Encode(dst, v []byte) ([]byte, error) { return append(dst, v...), nil }
func (passthrough) Decode(src []byte) ([]byte, error)    { return append([]byte(nil), src...), nil }
func (passthrough) Identity() bool                       { return true }

func fullFeaturedStore() *mapStore {
	m := newMapStore()
	d := descriptorWith(
		iqkvs.CapBatch|iqkvs.CapVersion|iqkvs.CapCounter|iqkvs.CapValueCAS|
			iqkvs.CapView|iqkvs.CapImage|iqkvs.CapScan|iqkvs.CapTTL,
		iqkvs.Native)
	d.Driver = "mapstore"
	d.Limits = iqkvs.Limits{MaxValueBytes: 1024}
	m.desc = d
	return m
}

// A wrapper that changes what the backend sees invalidates the operations the
// backend performs on those bytes. This is the rule stated as a test.
func TestTypedDropsWhatEncodingInvalidates(t *testing.T) {
	inner := fullFeaturedStore()
	typed := iqkvs.Typed[int](inner, jsonish{})
	d := typed.Descriptor()

	for _, c := range []iqkvs.Capability{
		iqkvs.CapCounter,  // an atomic increment of an encoded value is not an increment
		iqkvs.CapValueCAS, // two encodings of one value need not be identical
		iqkvs.CapView,     // there is nothing stored to borrow, only bytes to decode
		iqkvs.CapImage,    // an image of encoded bytes restored elsewhere is nonsense
	} {
		if d.Capabilities.HasAny(c) {
			t.Errorf("%v survived a transforming codec", c)
		}
	}

	// Version-based comparison identifies a state of the key, not its bytes, so
	// it survives.
	if !d.Capabilities.Has(iqkvs.CapVersion) {
		t.Error("version-based compare-and-swap was dropped; encoding does not affect it")
	}
	if !d.Capabilities.Has(iqkvs.CapBatch) {
		t.Error("batches were dropped")
	}
}

// A codec that changes nothing invalidates nothing.
func TestTypedWithAnIdentityCodecKeepsEverything(t *testing.T) {
	inner := fullFeaturedStore()
	before := iqkvs.Inspect(inner).Capabilities

	typed := iqkvs.Typed[[]byte](inner, passthrough{})
	if got := typed.Descriptor().Capabilities; got != before {
		t.Errorf("capabilities changed from %v to %v with an identity codec", before, got)
	}
}

// Without a codec-independent bound on encoding expansion, the inner byte
// limit cannot establish a logical value limit. Advertising that number would
// let callers accept values that storage subsequently rejects.
func TestTypedReportsTheValueLimitAsUnknown(t *testing.T) {
	typed := iqkvs.Typed[int](fullFeaturedStore(), jsonish{})
	limits := typed.Descriptor().Limits

	if limits.MaxValueBytes != 0 {
		t.Errorf("MaxValueBytes = %d; an encoded value's size is not the caller's", limits.MaxValueBytes)
	}
	if !limits.ConfigDependent {
		t.Error("the limits are not marked as depending on something unverified")
	}
}

func TestTypedRoundTrip(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	typed := iqkvs.Typed[int](fullFeaturedStore(), jsonish{})

	if _, found, err := typed.Get(ctx, "absent"); err != nil || found {
		t.Errorf("an absent key: found=%v err=%v", found, err)
	}
	if err := typed.Set(ctx, "k", 7); err != nil {
		t.Fatal(err)
	}
	got, found, err := typed.Get(ctx, "k")
	if err != nil || !found || got != 7 {
		t.Errorf("Get = %v found=%v err=%v", got, found, err)
	}
}

// A value that cannot be decoded is corrupt from the caller's side, whether it
// was damaged, written by an older version, or written by something else.
func TestTypedReportsUndecodableValuesAsCorrupt(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	inner := fullFeaturedStore()
	typed := iqkvs.Typed[int](inner, jsonish{})

	// Written directly, bypassing the codec, as another program would.
	if err := inner.Set(ctx, "k", []byte("far too long to decode")); err != nil {
		t.Fatal(err)
	}
	_, _, err := typed.Get(ctx, "k")
	if err == nil {
		t.Fatal("an undecodable value was returned")
	}

	opErr, ok := errutil.AsType[*iqkvs.OpError](err)
	if !ok || opErr.Kind != iqkvs.KindCorrupt {
		t.Errorf("err = %v; an undecodable value is corrupt data", err)
	}
}

// One unreadable entry must not discard the rest of a batch.
func TestTypedBatchFailsOnlyTheAffectedKey(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	inner := fullFeaturedStore()
	typed := iqkvs.Typed[int](inner, jsonish{})

	if err := typed.Set(ctx, "good", 3); err != nil {
		t.Fatal(err)
	}
	if err := inner.Set(ctx, "bad", []byte("undecodable")); err != nil {
		t.Fatal(err)
	}

	results, err := typed.GetMany(ctx, []string{"good", "bad", "absent"})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 3 {
		t.Fatalf("got %d results", len(results))
	}
	if !results[0].Found || results[0].Value != 3 || results[0].Err != nil {
		t.Errorf("the readable entry: %+v", results[0])
	}
	if results[1].Err == nil || results[1].Found {
		t.Errorf("the unreadable entry: %+v", results[1])
	}
	if results[2].Found || results[2].Err != nil {
		t.Errorf("the absent entry: %+v", results[2])
	}
}

func TestTypedRefusesNilArguments(t *testing.T) {
	assertPanics(t, "a nil store", func() { iqkvs.Typed[int](nil, jsonish{}) })
	assertPanics(t, "a nil codec", func() { iqkvs.Typed[int](fullFeaturedStore(), nil) })
}
