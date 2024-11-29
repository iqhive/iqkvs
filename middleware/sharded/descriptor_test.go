package sharded_test

import (
	"reflect"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/sharded"
)

// closeStore closes a store and reports what it refused.
func closeStore(t *testing.T, s *sharded.Store) {
	t.Helper()
	if err := s.Close(); err != nil {
		t.Errorf("closing the router: %v", err)
	}
}

// TestTheDescriptorIsTheIntersectionWithWhatTheFanOutInvalidatesRemoved
// computes the answer from the members rather than writing it down beside the
// implementation, which is the only version of this test that can fail for a
// reason worth knowing.
func TestTheDescriptorIsTheIntersectionWithWhatTheFanOutInvalidatesRemoved(t *testing.T) {
	clock := kvtest.NewClock()
	parts := members(clock, 3)
	store := sharded.New(parts)
	defer closeStore(t, store)

	descs := make([]iqkvs.Descriptor, len(parts))
	for i, m := range parts {
		descs[i] = iqkvs.Inspect(m)
	}
	floor := iqkvs.IntersectDescriptors(descs...)
	got := store.Descriptor()

	if want := floor.Capabilities &^ sharded.Dropped; got.Capabilities != want {
		t.Errorf("the capabilities are\n\t%v\nand the intersection less what is dropped is\n\t%v",
			got.Capabilities, want)
	}

	// The six the checkpoint pins by name, so that a later change that takes
	// one of them out of Dropped fails here rather than in a caller's program.
	// CapSnapshot is in Dropped for the same reason as CapConsistentScan and
	// is not pinned here, because no member in this tree claims it and a
	// pinned capability nobody has is a test that asserts nothing.
	for _, c := range []iqkvs.Capability{
		iqkvs.CapTxn, iqkvs.CapImage, iqkvs.CapExactLen, iqkvs.CapExactBytes,
		iqkvs.CapConsistentScan, iqkvs.CapOrderedScan,
	} {
		if !floor.Capabilities.Has(c) {
			t.Fatalf("the members do not have %v, so this case cannot show that it is dropped", c)
		}
		if got.Capabilities.Has(c) {
			t.Errorf("the router still advertises %v", c)
		}
	}

	// An indivisible batch is committed by one member, so it holds within a
	// shard and nowhere wider.
	if floor.Atomicity != iqkvs.MultiKey {
		t.Fatalf("the members promise %v, so this case cannot show the narrowing", floor.Atomicity)
	}
	if got.Atomicity != iqkvs.MultiKeyScoped {
		t.Errorf("the router promises atomicity %v", got.Atomicity)
	}

	// N enumerations merged are in no order even where each of them is in one.
	if floor.Ordering != iqkvs.Bytewise {
		t.Fatalf("the members enumerate %v, so this case cannot show the loss of order", floor.Ordering)
	}
	if got.Ordering != iqkvs.Unordered {
		t.Errorf("the router claims ordering %v", got.Ordering)
	}
	if got.Scan.Ordered || got.Scan.Snapshot || got.Scan.Resumable {
		t.Errorf("the router's scan descriptor is %+v", got.Scan)
	}

	// What survives a fan-out survives weakened, because each of these is
	// several answers from several moments.
	for _, c := range []iqkvs.Capability{iqkvs.CapLen, iqkvs.CapBytes, iqkvs.CapScan, iqkvs.CapClear} {
		if !got.Capabilities.Has(c) {
			t.Fatalf("the router dropped %v, which this case is about keeping", c)
		}
		if level := got.SupportFor(c); level != iqkvs.EmulatedWeak {
			t.Errorf("%v is published at %v, and a fan-out is not that strong", c, level)
		}
	}

	// What the shape does not touch keeps whatever the intersection said, and
	// this is the half of the rule a test that only checked the drops would
	// miss.
	if got.Consistency != floor.Consistency {
		t.Errorf("the router publishes consistency %v and the members intersect to %v",
			got.Consistency, floor.Consistency)
	}
	if got.Durability != floor.Durability {
		t.Errorf("the router publishes durability %v and the members intersect to %v",
			got.Durability, floor.Durability)
	}
	if got.Retention != floor.Retention {
		t.Errorf("the router publishes retention %v and the members intersect to %v",
			got.Retention, floor.Retention)
	}
	if got.TTL != floor.TTL {
		t.Errorf("the router publishes TTL %+v and the members intersect to %+v", got.TTL, floor.TTL)
	}
	if !reflect.DeepEqual(got.Limits, floor.Limits) {
		t.Errorf("the router publishes limits %+v and the members intersect to %+v", got.Limits, floor.Limits)
	}

	notes := strings.Join(got.Notes, "\n")
	for _, want := range []string{"FNV-1a/64", "one member", "indivisible", "fixed at construction"} {
		if !strings.Contains(notes, want) {
			t.Errorf("the notes do not mention %q:\n%s", want, notes)
		}
	}
}

// [iqkvs.CheckDescriptorConsistency] asks a store for the set it publishes, so
// a composite that assembled its published set by hand would satisfy it while
// still being wrong. This asserts the published set against the concrete type's
// own methods, which is where the exposed set has to come from.
func TestTheDescriptorAgreesWithTheMethods(t *testing.T) {
	clock := kvtest.NewClock()
	for _, n := range []int{1, 2, 5} {
		store := sharded.New(members(clock, n))
		if err := iqkvs.CheckDescriptorConsistency(store); err != nil {
			t.Errorf("over %d members: %v", n, err)
		}

		published := store.Features().Capabilities()
		methods := iqkvs.FeatureSetOf(store).Capabilities()
		if extra := published &^ methods; extra != 0 {
			t.Errorf("over %d members the router publishes %v, which its own type has no method for",
				n, extra)
		}
		closeStore(t, store)
	}
}

// TestTheExposedSetIsNarrowerThanTheMembers is the second half of the trap.
//
// A composite whose exposed set were its members' would forward a method it
// does not have through its own set and call itself, which is harder to see
// here than in namespace because the first call reaches the right member and
// the second reaches this store again.
func TestTheExposedSetIsNarrowerThanTheMembers(t *testing.T) {
	clock := kvtest.NewClock()
	parts := members(clock, 3)
	store := sharded.New(parts)
	defer closeStore(t, store)

	memberCaps := iqkvs.FeaturesOf(parts[0]).Capabilities()
	published := store.Features().Capabilities()
	if published == memberCaps {
		t.Fatal("the router exposes exactly what a member does, so nothing was dropped")
	}
	if extra := published &^ memberCaps; extra != 0 {
		t.Errorf("the router exposes %v, which no member does", extra)
	}
	if _, ok := store.Features().Transactor(); ok {
		t.Error("the router exposes a transactor, and a router cannot know a transaction's key set")
	}
	if _, ok := store.Features().Imager(); ok {
		t.Error("the router exposes an imager")
	}
}

// TestTheRefusedMethodsAreStillThereAndStillRefuse holds the other half of the
// method-set rule: a Go method set is fixed, so a dropped capability is a
// method that refuses rather than a method that is absent.
func TestTheRefusedMethodsAreStillThereAndStillRefuse(t *testing.T) {
	clock := kvtest.NewClock()
	store := sharded.New(members(clock, 3))
	defer closeStore(t, store)
	ctx := testutil.CleanupContext(t)

	for name, err := range map[string]error{
		"Txn":       store.Txn(ctx, func(iqkvs.Tx) error { return nil }),
		"SaveImage": store.SaveImage(ctx, nil),
		"LoadImage": store.LoadImage(ctx, nil),
	} {
		var opErr *iqkvs.OpError
		switch {
		case err == nil:
			t.Errorf("%s did not refuse", name)
		case !errorsAs(err, &opErr):
			t.Errorf("%s refused with %v, which carries no classification", name, err)
		case opErr.Kind != iqkvs.KindUnsupported || opErr.Retry != iqkvs.RetryNever:
			t.Errorf("%s refused as %v/%v", name, opErr.Kind, opErr.Retry)
		}
	}
}
