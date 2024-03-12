package iqkvs_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/codec"
	"github.com/iqhive/iqkvs/internal/sequtil"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
)

// jsonish is a minimal transforming codec whose decode failures are easy to
// provoke: anything but a single byte is not one of its encodings.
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

// scrambled is a transforming codec whose values are bytes.
//
// It matters because a typed store of bytes is an iqkvs.Store whatever its
// codec, so a transforming codec over bytes is the one case where the method
// set holds every identity-only method while the descriptor drops them. Only
// the feature set can then keep the two views in agreement.
type scrambled struct{}

func (scrambled) Encode(dst, v []byte) ([]byte, error) {
	for _, b := range v {
		dst = append(dst, b^0x5a)
	}
	return dst, nil
}

func (scrambled) Decode(src []byte) ([]byte, error) {
	out := make([]byte, len(src))
	for i, b := range src {
		out[i] = b ^ 0x5a
	}
	return out, nil
}

// countingIdentity is an identity codec that counts its decodes, so a test can
// see whether a value was decoded or lent.
type countingIdentity struct{ decodes *int }

func (c countingIdentity) Encode(dst, v []byte) ([]byte, error) { return append(dst, v...), nil }
func (c countingIdentity) Decode(src []byte) ([]byte, error) {
	*c.decodes++
	return append([]byte(nil), src...), nil
}
func (countingIdentity) Identity() bool { return true }

// session is a value whose encoding is not its bytes.
type session struct {
	User string
	N    int
}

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

// everyCapabilityStore returns a store advertising, and implementing, every
// capability a method set can imply. The test fails rather than proceeds if
// the fake ever stops being one, since a check over a store with less proves
// nothing about the capabilities it lacks.
func everyCapabilityStore(t *testing.T, withhold iqkvs.Capability) *kvtest.Fake {
	t.Helper()
	f := kvtest.NewFake(kvtest.FakeOptions{Withhold: withhold})
	t.Cleanup(func() { _ = f.Close() })
	if want := iqkvs.InterfaceImpliedCapabilities &^ withhold; !f.Descriptor().Capabilities.Has(want) {
		t.Fatalf("the fake advertises %v, and the test needs every one of %v",
			f.Descriptor().Capabilities, want)
	}
	if err := iqkvs.CheckDescriptorConsistency(f); err != nil {
		t.Fatalf("the fake itself is inconsistent, so nothing built on it can be judged: %v", err)
	}
	return f
}

// withholdable is each capability a method set can imply, grouped where one
// interface carries two: Sizer is Len and Bytes together, so withholding one
// without the other leaves a store that disagrees with itself.
func withholdable() []iqkvs.Capability {
	var out []iqkvs.Capability
	for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
		switch {
		case iqkvs.InterfaceImpliedCapabilities&bit == 0, bit == iqkvs.CapBytes:
		case bit == iqkvs.CapLen:
			out = append(out, iqkvs.CapLen|iqkvs.CapBytes)
		default:
			out = append(out, bit)
		}
	}
	return out
}

// Over a store with every capability a method set can imply, a typed store of
// bytes advertised fourteen it had no method for: batch, atomic batch, value
// comparison, counter, scan, watch, image, len, bytes, flush, transactions,
// view, prefix deletion and prefix counting. kvtest hid it by rebuilding the
// descriptor a second time, so this asks the wrapper itself, with nothing
// between it and the check.
func TestTypedBytesAgreesWithItsDescriptor(t *testing.T) {
	t.Run("OverEveryCapability", func(t *testing.T) {
		typed := iqkvs.Typed(everyCapabilityStore(t, 0), codec.Bytes())
		if err := iqkvs.CheckDescriptorConsistency(typed); err != nil {
			t.Error(err)
		}
	})

	// With something withheld beneath, each withheld capability must leave the
	// descriptor and the feature set together, although the method stays in
	// the method set.
	for _, missing := range withholdable() {
		t.Run("Without_"+missing.String(), func(t *testing.T) {
			typed := iqkvs.Typed(everyCapabilityStore(t, missing), codec.Bytes())
			if err := iqkvs.CheckDescriptorConsistency(typed); err != nil {
				t.Error(err)
			}
		})
	}

	// A transforming codec over bytes drops the identity-only capabilities
	// from the descriptor while their methods stay in the method set, so this
	// is the case the feature set exists for.
	t.Run("UnderATransformingCodec", func(t *testing.T) {
		typed := iqkvs.Typed[[]byte](everyCapabilityStore(t, 0), scrambled{})
		if err := iqkvs.CheckDescriptorConsistency(typed); err != nil {
			t.Error(err)
		}
	})
}

// The portable suite, over a typed store of bytes and nothing else, and
// without AllowDeclaredUnsupported, which is the option that suppresses
// exactly the disagreement this wrapper used to have.
func TestConformanceThroughTyped(t *testing.T) {
	t.Run("Identity", func(t *testing.T) {
		clock := kvtest.NewClock()
		kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
			return iqkvs.Typed(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}), codec.Bytes())
		}, kvtest.WithClock(clock))
	})

	// A transforming codec over bytes round-trips every value, so everything
	// the descriptor still advertises must still hold at the portable level.
	t.Run("Transforming", func(t *testing.T) {
		clock := kvtest.NewClock()
		kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
			return iqkvs.Typed[[]byte](kvtest.NewFake(kvtest.FakeOptions{Clock: clock}), scrambled{})
		}, kvtest.WithClock(clock))
	})
}

// typedProbe is one call to a typed method that a capability puts behind it.
type typedProbe struct {
	bit  iqkvs.Capability
	name string
	call func(ctx context.Context) error
}

// probesOf calls every typed method behind every capability a method set can
// imply. It is generic because a typed store of anything but bytes is not an
// iqkvs.Store, so the consistency check cannot reach it and only its behaviour
// says what it offers.
func probesOf[T any](s *iqkvs.TypedStore[T], sample T) []typedProbe {
	firstErr := func(seq func(yield func(string, error) bool)) error {

		advance, finish := sequtil.Pull2(seq)
		defer finish()
		for {
			_, nextValue, available := advance()
			if !available {
				break
			}
			err := nextValue
			{
				return err
			}
		}
		finish()

		return nil
	}
	return []typedProbe{
		{iqkvs.CapTTL, "SetTTL", func(ctx context.Context) error { return s.SetTTL(ctx, "p", sample, time.Minute) }},
		{iqkvs.CapTTL, "Touch", func(ctx context.Context) error { _, err := s.Touch(ctx, "p", time.Minute); return err }},
		{iqkvs.CapTTL, "Persist", func(ctx context.Context) error { _, err := s.Persist(ctx, "p"); return err }},
		{iqkvs.CapTTL, "GetAndTouch", func(ctx context.Context) error {
			_, _, err := s.GetAndTouch(ctx, "p", time.Minute)
			return err
		}},
		{iqkvs.CapTTL, "Expiration", func(ctx context.Context) error { _, err := s.Expiration(ctx, "p"); return err }},
		{iqkvs.CapExists, "Exists", func(ctx context.Context) error { _, err := s.Exists(ctx, "p"); return err }},
		{iqkvs.CapBatch, "GetMany", func(ctx context.Context) error {
			_, err := s.GetMany(ctx, []string{"p"}, nil)
			return err
		}},
		{iqkvs.CapBatch, "SetMany", func(ctx context.Context) error {
			return s.SetMany(ctx, []iqkvs.TypedItem[T]{{Key: "p", Value: sample}})
		}},
		{iqkvs.CapBatch, "DeleteMany", func(ctx context.Context) error { return s.DeleteMany(ctx, []string{"q"}) }},
		{iqkvs.CapAtomicBatch, "AtomicSetMany", func(ctx context.Context) error {
			return s.AtomicSetMany(ctx, []iqkvs.TypedItem[T]{{Key: "p", Value: sample}})
		}},
		{iqkvs.CapAtomicBatch, "AtomicDeleteMany", func(ctx context.Context) error {
			return s.AtomicDeleteMany(ctx, []string{"q"})
		}},
		{iqkvs.CapConditional, "Create", func(ctx context.Context) error {
			_, err := s.Create(ctx, "p", sample, iqkvs.WriteOptions{})
			return err
		}},
		{iqkvs.CapConditional, "Replace", func(ctx context.Context) error {
			_, err := s.Replace(ctx, "p", sample, iqkvs.WriteOptions{})
			return err
		}},
		{iqkvs.CapVersion, "GetVersioned", func(ctx context.Context) error { _, _, err := s.GetVersioned(ctx, "p"); return err }},
		{iqkvs.CapVersion, "Revision", func(ctx context.Context) error { _, _, err := s.Revision(ctx, "p"); return err }},
		{iqkvs.CapVersion, "CompareAndSwap", func(ctx context.Context) error {
			_, _, err := s.CompareAndSwap(ctx, "p", iqkvs.Version{}, sample, iqkvs.WriteOptions{})
			return err
		}},
		{iqkvs.CapVersion, "CompareAndDelete", func(ctx context.Context) error {
			_, err := s.CompareAndDelete(ctx, "q", iqkvs.Version{})
			return err
		}},
		{iqkvs.CapValueCAS, "CompareAndSwapValue", func(ctx context.Context) error {
			_, err := s.CompareAndSwapValue(ctx, "p", sample, sample, iqkvs.WriteOptions{})
			return err
		}},
		{iqkvs.CapCounter, "Increment", func(ctx context.Context) error {
			_, err := s.Increment(ctx, "counter", 1, 0)
			return err
		}},
		{iqkvs.CapSwap, "Swap", func(ctx context.Context) error {
			_, _, err := s.Swap(ctx, "p", sample, iqkvs.WriteOptions{})
			return err
		}},
		{iqkvs.CapScan, "Scan", func(ctx context.Context) error {

			advance2, finish2 := sequtil.Pull2(s.Scan(ctx, iqkvs.ScanOptions{Limit: 1}))
			defer finish2()
			for {
				_, nextValue2, available2 := advance2()
				if !available2 {
					break
				}
				err := nextValue2
				{
					return err
				}
			}
			finish2()

			return nil
		}},
		{iqkvs.CapScan, "Keys", func(ctx context.Context) error {
			return firstErr(s.Keys(ctx, iqkvs.ScanOptions{Limit: 1}))
		}},
		{iqkvs.CapWatch, "Watch", func(ctx context.Context) error {
			// Cancelled first, so that a watch which is offered ends at once
			// instead of waiting for a change.
			ctx, cancel := context.WithCancel(ctx)
			cancel()

			advance3, finish3 := sequtil.Pull2(s.Watch(ctx, iqkvs.WatchOptions{}))
			defer finish3()
			for {
				_, nextValue3, available3 := advance3()
				if !available3 {
					break
				}
				err := nextValue3
				{
					return err
				}
			}
			finish3()

			return nil
		}},
		{iqkvs.CapLen, "Len", func(ctx context.Context) error { _, err := s.Len(ctx); return err }},
		{iqkvs.CapBytes, "Bytes", func(ctx context.Context) error { _, err := s.Bytes(ctx); return err }},
		{iqkvs.CapClear, "Clear", func(ctx context.Context) error { return s.Clear(ctx) }},
		{iqkvs.CapFlush, "Flush", func(ctx context.Context) error { return s.Flush(ctx) }},
		{iqkvs.CapTxn, "Txn", func(ctx context.Context) error {
			return s.Txn(ctx, func(iqkvs.TypedTx[T]) error { return nil })
		}},
		{iqkvs.CapView, "View", func(ctx context.Context) error {
			_, err := s.View(ctx, "p", func(T) error { return nil })
			return err
		}},
		{iqkvs.CapImage, "SaveImage", func(ctx context.Context) error { return s.SaveImage(ctx, io.Discard) }},
		{iqkvs.CapImage, "LoadImage", func(ctx context.Context) error {
			return s.LoadImage(ctx, bytes.NewReader(nil))
		}},
		{iqkvs.CapPrefixDelete, "DeletePrefix", func(ctx context.Context) error { return s.DeletePrefix(ctx, "q") }},
		{iqkvs.CapPrefixLen, "LenPrefix", func(ctx context.Context) error { _, err := s.LenPrefix(ctx, "p"); return err }},
	}
}

// assertRefusesWhatItDoesNotAdvertise calls every method behind every
// capability and fails, naming the capability and the method, wherever the
// method refuses what the descriptor advertises or serves what it does not.
func assertRefusesWhatItDoesNotAdvertise[T any](t *testing.T, s *iqkvs.TypedStore[T], sample T) {
	t.Helper()
	advertised := s.Descriptor().Capabilities
	probes := probesOf(s, sample)

	var probed iqkvs.Capability
	for _, p := range probes {
		probed |= p.bit
		err := p.call(testutil.CleanupContext(t))
		refused := errors.Is(err, iqkvs.ErrUnsupported)
		switch has := advertised.Has(p.bit); {
		case has && refused:
			t.Errorf("%v is advertised and %s refused it: %v", p.bit, p.name, err)
		case !has && !refused:
			t.Errorf("%v is not advertised and %s did not refuse it (err=%v)", p.bit, p.name, err)
		}
	}
	// A capability added to the core and never probed here would pass by
	// being absent from the list, so each one must be reached.
	for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
		if iqkvs.InterfaceImpliedCapabilities&bit != 0 && probed&bit == 0 {
			t.Errorf("%v has no probe, so nothing says whether the typed store serves it", bit)
		}
	}
}

// The companion to the consistency check for a typed store of anything but
// bytes, which is not an iqkvs.Store and which that check cannot therefore
// reach. Each capability's methods are called, and each must refuse exactly
// when the descriptor lacks the capability, so a disagreement names the
// capability rather than a count.
func TestTypedServesExactlyWhatItAdvertises(t *testing.T) {
	sample := session{User: "someone", N: 3}

	t.Run("TransformingOverEveryCapability", func(t *testing.T) {
		typed := iqkvs.Typed(everyCapabilityStore(t, 0), codec.JSON[session]())
		assertRefusesWhatItDoesNotAdvertise(t, typed, sample)
	})
	t.Run("IdentityOverEveryCapability", func(t *testing.T) {
		typed := iqkvs.Typed(everyCapabilityStore(t, 0), codec.Bytes())
		assertRefusesWhatItDoesNotAdvertise(t, typed, []byte("v"))
	})
	t.Run("TransformingOverNothing", func(t *testing.T) {
		typed := iqkvs.Typed(everyCapabilityStore(t, iqkvs.InterfaceImpliedCapabilities), codec.JSON[session]())
		assertRefusesWhatItDoesNotAdvertise(t, typed, sample)
	})
	for _, missing := range withholdable() {
		t.Run("TransformingWithout_"+missing.String(), func(t *testing.T) {
			typed := iqkvs.Typed(everyCapabilityStore(t, missing), codec.JSON[session]())
			assertRefusesWhatItDoesNotAdvertise(t, typed, sample)
		})
		t.Run("IdentityWithout_"+missing.String(), func(t *testing.T) {
			typed := iqkvs.Typed(everyCapabilityStore(t, missing), codec.Bytes())
			assertRefusesWhatItDoesNotAdvertise(t, typed, []byte("v"))
		})
	}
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

// The methods whose meaning does not survive a transforming codec are in the
// method set for every value type, because a typed store of bytes needs them
// to be a store at all. Over a transforming codec they must refuse, and a typed
// store of bytes must not offer them through its feature set, or a caller who
// consulted either would be told something the descriptor denies.
func TestTypedIdentityOnlyMethodsRefuseUnderATransformingCodec(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	identityOnly := iqkvs.CapCounter | iqkvs.CapValueCAS | iqkvs.CapView | iqkvs.CapImage

	typed := iqkvs.Typed[[]byte](everyCapabilityStore(t, 0), scrambled{})
	if typed.Descriptor().Capabilities.HasAny(identityOnly) {
		t.Fatalf("the descriptor kept %v", typed.Descriptor().Capabilities&identityOnly)
	}
	if got := iqkvs.FeaturesOf(typed).Capabilities() & identityOnly; got != 0 {
		t.Errorf("the feature set offers %v, which the descriptor dropped", got)
	}

	refusals := map[string]error{}
	_, refusals["Increment"] = typed.Increment(ctx, "n", 1, 0)
	_, refusals["CompareAndSwapValue"] = typed.CompareAndSwapValue(ctx, "k", []byte("a"), []byte("b"), iqkvs.WriteOptions{})
	_, refusals["View"] = typed.View(ctx, "k", func([]byte) error { return nil })
	refusals["SaveImage"] = typed.SaveImage(ctx, io.Discard)
	refusals["LoadImage"] = typed.LoadImage(ctx, bytes.NewReader(nil))
	for name, err := range refusals {
		if !errors.Is(err, iqkvs.ErrUnsupported) {
			t.Errorf("%s under a transforming codec returned %v, want ErrUnsupported", name, err)
		}
	}
}

// A feature set holds byte-shaped interfaces, and a typed store of anything
// else implements none of them. Offering the inner store's set would hand a
// caller who asked for values a Scanner of encoded bytes.
func TestTypedFeaturesAreEmptyForValuesThatAreNotBytes(t *testing.T) {
	typed := iqkvs.Typed(everyCapabilityStore(t, 0), codec.JSON[session]())
	if got := typed.Features().Capabilities(); got != 0 {
		t.Errorf("a typed store of sessions offers %v through byte-shaped interfaces", got)
	}
	if _, ok := typed.Features().Scanner(); ok {
		t.Error("a typed store of sessions offers a Scanner, which would yield encoded bytes")
	}
}

// A capability can be advertised for half of what it covers: this store reads
// in batches and cannot write in them. Removing what the descriptor lacks
// works a capability at a time and would have offered a BatchWriter whose
// SetMany could only refuse.
func TestTypedFeaturesOfferOnlyWhatTheStoreBeneathServes(t *testing.T) {
	inner := newMapStore()
	typed := iqkvs.Typed(inner, codec.Bytes())

	features := iqkvs.FeaturesOf(typed)
	if _, ok := features.BatchReader(); !ok {
		t.Error("the batch read the store beneath serves is not offered")
	}
	if _, ok := features.BatchWriter(); ok {
		t.Error("a batch write is offered over a store that has none")
	}
	if err := typed.SetMany(testutil.CleanupContext(t), []iqkvs.SetItem{{Key: "k", Value: []byte("v")}}); !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Errorf("SetMany over a store with no batch write returned %v, want ErrUnsupported", err)
	}
	if err := iqkvs.CheckDescriptorConsistency(typed); err != nil {
		t.Error(err)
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

	// The key limit is not the codec's business and is passed through, which is
	// what makes the value limit's absence a statement rather than a habit.
	if inner := iqkvs.Inspect(fullFeaturedStore()).Limits.MaxKeyBytes; inner > 0 &&
		limits.MaxKeyBytes != inner {
		t.Errorf("the key limit is %d and the store underneath publishes %d; a value codec "+
			"does not touch keys", limits.MaxKeyBytes, inner)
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

	var opErr *iqkvs.OpError
	ok := errors.As(err, &opErr)
	if !ok || opErr.Kind != iqkvs.KindCorrupt {
		t.Errorf("err = %v; an undecodable value is corrupt data", err)
	}
}

// One unreadable entry must not discard the rest of a batch, and the results
// are appended to the caller's buffer, as a portable batch read's are, so a
// caller reusing one allocates nothing per batch.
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

	earlier := iqkvs.TypedResult[int]{Key: "earlier", Found: true, Value: 9}
	buf := append(make([]iqkvs.TypedResult[int], 0, 8), earlier)
	results, err := typed.GetMany(ctx, []string{"good", "bad", "absent"}, buf)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 4 || cap(results) != cap(buf) {
		t.Fatalf("got %d results in a buffer of %d; want 4 appended to the one provided", len(results), cap(results))
	}
	if results[0] != earlier {
		t.Errorf("what the buffer already held was overwritten: %+v", results[0])
	}
	if !results[1].Found || results[1].Value != 3 || results[1].Err != nil {
		t.Errorf("the readable entry: %+v", results[1])
	}
	var opErr *iqkvs.OpError
	if !errors.As(results[2].Err, &opErr) || opErr.Kind != iqkvs.KindCorrupt || results[2].Found {
		t.Errorf("the unreadable entry: %+v; want a corrupt error for that key alone", results[2])
	}
	if results[3].Found || results[3].Err != nil {
		t.Errorf("the absent entry: %+v", results[3])
	}
}

// A typed batch write encodes each value and carries each item's expiry, and a
// value that cannot be encoded fails the batch before anything is written.
func TestTypedBatchWriteEncodesEachItem(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	inner := everyCapabilityStore(t, 0)
	typed := iqkvs.Typed(inner, codec.JSON[session]())

	items := []iqkvs.TypedItem[session]{
		{Key: "a", Value: session{User: "a", N: 1}},
		{Key: "b", Value: session{User: "b", N: 2}, TTL: time.Hour},
	}
	if err := typed.SetMany(ctx, items); err != nil {
		t.Fatal(err)
	}
	for _, it := range items {
		raw, found, err := inner.Get(ctx, it.Key)
		if err != nil || !found {
			t.Fatalf("%s: found=%v err=%v", it.Key, found, err)
		}
		var stored session
		if err := json.Unmarshal(raw, &stored); err != nil || stored != it.Value {
			t.Errorf("%s is stored as %q, not the encoding of %+v", it.Key, raw, it.Value)
		}
	}
	info, err := inner.Expiration(ctx, "b")
	if err != nil || info.State != iqkvs.ExpirationScheduled {
		t.Errorf("the item's expiry was lost: %+v err=%v", info, err)
	}

	unencodable := iqkvs.Typed(inner, codec.JSON[any]())
	err = unencodable.SetMany(ctx, []iqkvs.TypedItem[any]{{Key: "c", Value: 1}, {Key: "d", Value: make(chan int)}})
	if err == nil {
		t.Fatal("a value JSON cannot encode was accepted")
	}
	if _, found, _ := inner.Get(ctx, "c"); found {
		t.Error("an item before the unencodable one was written, so the batch failed half-applied")
	}
}

// the design: under a typed contract watch values are decoded
// explicitly and never exposed raw. A value that fails to decode fails that
// event alone and the subscription carries on, and an event that carries no
// value is not decoded, since decoding nothing would report corruption that is
// not there.
func TestTypedWatchDecodesValuesAndPrev(t *testing.T) {
	ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
	defer cancel()
	inner := everyCapabilityStore(t, 0)
	typed := iqkvs.Typed(inner, codec.JSON[session]())

	next, stop := sequtil.Pull2(typed.Watch(ctx, iqkvs.WatchOptions{WithValues: true, PrevValue: true}))
	defer stop()
	bare, stopBare := sequtil.Pull2(typed.Watch(ctx, iqkvs.WatchOptions{}))
	defer stopBare()

	first, second := session{User: "a", N: 1}, session{User: "b", N: 2}
	if err := typed.Set(ctx, "k", first); err != nil {
		t.Fatal(err)
	}
	if err := typed.Set(ctx, "k", second); err != nil {
		t.Fatal(err)
	}
	if err := inner.Set(ctx, "bad", []byte("not json")); err != nil {
		t.Fatal(err)
	}
	if err := typed.Delete(ctx, "k"); err != nil {
		t.Fatal(err)
	}

	want := []struct {
		typ         iqkvs.EventType
		key         string
		value, prev session
		corrupt     bool
	}{
		{iqkvs.EventPut, "k", first, session{}, false},
		{iqkvs.EventPut, "k", second, first, false},
		{iqkvs.EventPut, "bad", session{}, session{}, true},
		{iqkvs.EventDelete, "k", session{}, second, false},
	}
	for i, w := range want {
		e, err, ok := next()
		if !ok {
			t.Fatalf("event %d: the subscription ended", i)
		}
		if e.Type != w.typ || e.Key != w.key {
			t.Errorf("event %d is %v on %q, want %v on %q", i, e.Type, e.Key, w.typ, w.key)
		}
		if w.corrupt {
			var opErr *iqkvs.OpError
			if !errors.As(err, &opErr) || opErr.Kind != iqkvs.KindCorrupt {
				t.Errorf("event %d: an undecodable value arrived with %v, want a corrupt error", i, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("event %d: %v", i, err)
		}
		if e.Value != w.value || e.Prev != w.prev {
			t.Errorf("event %d carries value %+v and prev %+v, want %+v and %+v", i, e.Value, e.Prev, w.value, w.prev)
		}
	}

	// The subscription that asked for no values gets events with none, and
	// none of them is an error, although JSON cannot decode an empty value.
	for i := range want {
		e, err, ok := bare()
		if !ok {
			t.Fatalf("valueless event %d: the subscription ended", i)
		}
		if err != nil || e.Value != (session{}) || e.Prev != (session{}) {
			t.Errorf("valueless event %d: %+v err=%v", i, e, err)
		}
	}
}

// A transaction over a typed store never sees the bytes beneath it: the handle
// decodes on Get, including a value this transaction wrote, and encodes on
// Set, so what is committed is the codec's encoding.
func TestTypedTxnDecodesAndEncodes(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	inner := everyCapabilityStore(t, 0)
	typed := iqkvs.Typed(inner, codec.JSON[session]())
	if err := inner.Set(ctx, "bad", []byte("not json")); err != nil {
		t.Fatal(err)
	}

	value := session{User: "a", N: 1}
	err := typed.Txn(ctx, func(tx iqkvs.TypedTx[session]) error {
		if err := tx.Set("k", value, iqkvs.WriteOptions{}); err != nil {
			return err
		}
		got, found, err := tx.Get("k")
		if err != nil || !found || got != value {
			t.Errorf("reading its own write: %+v found=%v err=%v", got, found, err)
		}
		_, found, err = tx.Get("bad")
		var opErr *iqkvs.OpError
		if !errors.As(err, &opErr) || opErr.Kind != iqkvs.KindCorrupt || found {
			t.Errorf("an undecodable value inside a transaction: found=%v err=%v, want a corrupt error", found, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	raw, found, err := inner.Get(ctx, "k")
	if err != nil || !found {
		t.Fatalf("the committed write: found=%v err=%v", found, err)
	}
	var stored session
	if err := json.Unmarshal(raw, &stored); err != nil || stored != value {
		t.Errorf("the transaction committed %q, not the encoding of %+v", raw, value)
	}
}

// A versioned read has the portable shape, so a typed caller drives the
// version-based compare-and-swap with the version it was handed, and the value
// comes back decoded.
func TestTypedVersionedReadDrivesCompareAndSwap(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	typed := iqkvs.Typed(everyCapabilityStore(t, 0), codec.JSON[session]())

	if err := typed.Set(ctx, "k", session{User: "a"}); err != nil {
		t.Fatal(err)
	}
	vv, found, err := typed.GetVersioned(ctx, "k")
	if err != nil || !found || vv.Value.User != "a" || vv.Version.IsZero() {
		t.Fatalf("GetVersioned: %+v found=%v err=%v", vv, found, err)
	}
	swapped, _, err := typed.CompareAndSwap(ctx, "k", vv.Version, session{User: "b"}, iqkvs.WriteOptions{})
	if err != nil || !swapped {
		t.Fatalf("a swap at the version just read: swapped=%v err=%v", swapped, err)
	}
	if got, _, _ := typed.Get(ctx, "k"); got.User != "b" {
		t.Errorf("after the swap the value is %+v", got)
	}
}

// A borrowed read exists to avoid a copy. Over an identity codec of bytes,
// decoding what the store lends would copy it, so the borrow is passed on and
// the codec is not asked.
func TestTypedViewLendsRatherThanDecodesUnderAnIdentityCodec(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	decodes := 0
	typed := iqkvs.Typed[[]byte](everyCapabilityStore(t, 0), countingIdentity{decodes: &decodes})
	if err := typed.Set(ctx, "k", []byte("value")); err != nil {
		t.Fatal(err)
	}

	var seen string
	found, err := typed.View(ctx, "k", func(b []byte) error {
		seen = string(b)
		return nil
	})
	if err != nil || !found || seen != "value" {
		t.Fatalf("View saw %q found=%v err=%v", seen, found, err)
	}
	if decodes != 0 {
		t.Errorf("View decoded %d times; the borrow was copied instead of lent", decodes)
	}
}

// recordingValueCAS remembers whether the old value of a value comparison
// reached it as nil, which some stores read as "only if absent".
type recordingValueCAS struct {
	*mapStore
	oldWasNil *bool
}

func (r recordingValueCAS) CompareAndSwapValue(_ context.Context, _ string, old, _ []byte, _ iqkvs.WriteOptions) (bool, error) {
	*r.oldWasNil = old == nil
	return false, nil
}

// An append-style codec encodes an empty value into a nil buffer as nil. The
// typed layer did so, and driver/file reads a nil old value as "only if
// absent", so through the typed nesting an absent key matched an empty old
// value, the one thing the portable contract says it never does. An empty
// value must reach the store empty, not absent.
func TestTypedNeverTurnsAnEmptyValueIntoNil(t *testing.T) {
	inner := newMapStore()
	inner.desc = descriptorWith(iqkvs.CapValueCAS, iqkvs.Native)
	var oldWasNil bool
	typed := iqkvs.Typed(recordingValueCAS{mapStore: inner, oldWasNil: &oldWasNil}, codec.Bytes())

	if _, err := typed.CompareAndSwapValue(testutil.CleanupContext(t), "absent", []byte{}, []byte("new"), iqkvs.WriteOptions{}); err != nil {
		t.Fatal(err)
	}
	if oldWasNil {
		t.Error("an empty old value reached the store as nil, which a store may read as absent")
	}
}

func TestTypedRefusesNilArguments(t *testing.T) {
	assertPanics(t, "a nil store", func() { iqkvs.Typed[int](nil, jsonish{}) })
	assertPanics(t, "a nil codec", func() { iqkvs.Typed[int](fullFeaturedStore(), nil) })
}

// A swap applies the write before it reads what was there, so a previous value
// this codec cannot decode is a failure about the read half of a call whose
// write half has already happened. Reporting it with found false and an
// unambiguous error said the opposite twice over: that there had been no
// previous value, and, through Ambiguous, that the write had not taken effect.
// A caller who believed either would retry a write that was already applied, or
// carry on believing the store holds what it held before. Swapping over values
// an older codec wrote is exactly what an envelope codec exists for.
func TestTypedSwapSaysTheWriteHappenedWhenThePreviousValueWillNotDecode(t *testing.T) {
	for _, c := range []struct {
		name string
		call func(context.Context, *iqkvs.TypedStore[session]) (bool, error)
	}{
		{"Swap", func(ctx context.Context, s *iqkvs.TypedStore[session]) (bool, error) {
			_, found, err := s.Swap(ctx, "k", session{User: "after"}, iqkvs.WriteOptions{})
			return found, err
		}},
		{"GetAndTouch", func(ctx context.Context, s *iqkvs.TypedStore[session]) (bool, error) {
			_, found, err := s.GetAndTouch(ctx, "k", time.Hour)
			return found, err
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			inner := kvtest.NewFake(kvtest.FakeOptions{})
			ctx := testutil.CleanupContext(t)
			// Bytes this codec cannot read, as an older version of a
			// program would have left behind.
			if err := inner.Set(ctx, "k", []byte("not this codec's")); err != nil {
				t.Fatal(err)
			}
			s := iqkvs.Typed(inner, codec.JSON[session]())

			found, err := c.call(ctx, s)
			if err == nil {
				t.Fatal("a value that cannot be decoded was reported as decoded")
			}
			if !errors.Is(err, iqkvs.ErrCorrupt) {
				t.Errorf("the failure is not corrupt data: %v", err)
			}
			if !found {
				t.Error("the call reported that the key was not there, although it was")
			}
			if !iqkvs.IsAmbiguous(err) {
				t.Error("the failure says the write did not take effect, and it did")
			}
			if iqkvs.IsRetryable(err) {
				t.Error("the failure invites a retry of a write that was applied")
			}
		})
	}

	// The write really did take effect, which is the fact the error is about.
	inner := kvtest.NewFake(kvtest.FakeOptions{})
	ctx := testutil.CleanupContext(t)
	if err := inner.Set(ctx, "k", []byte("not this codec's")); err != nil {
		t.Fatal(err)
	}
	s := iqkvs.Typed(inner, codec.JSON[session]())
	if _, _, err := s.Swap(ctx, "k", session{User: "written"}, iqkvs.WriteOptions{}); err == nil {
		t.Fatal("the swap reported success over an undecodable previous value")
	}
	got, found, err := s.Get(ctx, "k")
	if err != nil || !found {
		t.Fatalf("the key the swap wrote is not readable: found=%v err=%v", found, err)
	}
	if got.User != "written" {
		t.Errorf("the store holds %v rather than what the swap wrote", got)
	}
}

// A scan entry whose value will not decode still names a key, a version and an
// expiry, all of which this store knows and none of which depend on the value.
// A caller who means to remove the entry it cannot read needs the version to do
// it without racing whoever writes next.
func TestTypedScanKeepsTheVersionOfAnEntryItCannotDecode(t *testing.T) {
	inner := kvtest.NewFake(kvtest.FakeOptions{})
	ctx := testutil.CleanupContext(t)
	if err := inner.Set(ctx, "k", []byte("not this codec's")); err != nil {
		t.Fatal(err)
	}
	s := iqkvs.Typed(inner, codec.JSON[session]())

	var failures int

	advance4, finish4 := sequtil.Pull2(s.Scan(ctx, iqkvs.ScanOptions{Values: true, Limit: 10}))
	defer finish4()
	for {
		entry, err, available4 := advance4()
		if !available4 {
			break
		}

		if err == nil {
			continue
		}
		failures++
		if entry.Key != "k" {
			t.Errorf("the failing entry names the key %q", entry.Key)
		}
		if entry.Version.IsZero() {
			t.Error("the failing entry carries no version, so a caller cannot act on it safely")
		}

	}
	finish4()

	if failures != 1 {
		t.Errorf("the scan reported %d decode failures over one undecodable entry", failures)
	}
}

// BatchReader's destination exists so that a caller with a buffer allocates
// nothing per batch. The typed store took the caller's slice and then read into
// a second one it allocated itself, so the promise held for a caller of the
// store underneath and not for a caller of this one. Over bytes with an
// identity codec the two slices are the same type and the values need no
// decoding, so the caller's own is what the store underneath fills.
func TestTypedBatchReadIntoACallerBufferAllocatesNothing(t *testing.T) {
	inner := kvtest.NewFake(kvtest.FakeOptions{})
	ctx := testutil.CleanupContext(t)
	keys := []string{"a", "b", "c"}
	for _, k := range keys {
		if err := inner.Set(ctx, k, []byte(k)); err != nil {
			t.Fatal(err)
		}
	}
	typed := iqkvs.Typed(inner, codec.Bytes())

	// What is asserted is that the typed layer adds nothing, rather than that
	// nothing is allocated at all: the store underneath copies each value it
	// hands over, because a batch result belongs to the caller, and that cost
	// is the store's whatever is wrapped around it.
	br, _ := iqkvs.FeaturesOf(inner).BatchReader()
	bare := make([]iqkvs.GetResult, 0, len(keys))
	beneath := testing.AllocsPerRun(50, func() {
		if _, err := br.GetMany(ctx, keys, bare[:0]); err != nil {
			t.Fatal(err)
		}
	})

	buf := make([]iqkvs.TypedResult[[]byte], 0, len(keys))
	through := testing.AllocsPerRun(50, func() {
		out, err := typed.GetMany(ctx, keys, buf[:0])
		if err != nil || len(out) != len(keys) {
			t.Fatalf("out=%d err=%v", len(out), err)
		}
	})
	if through > beneath {
		t.Errorf("a batch read allocates %v through the typed store and %v through the store "+
			"underneath, so the caller's buffer is not the one being filled", through, beneath)
	}

	// And the results are still the caller's keys and values.
	out, err := typed.GetMany(ctx, keys, buf[:0])
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range out {
		if r.Key != keys[i] || !r.Found || string(r.Value) != keys[i] {
			t.Errorf("result %d = %+v", i, r)
		}
	}
}
