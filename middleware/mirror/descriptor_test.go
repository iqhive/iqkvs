package mirror_test

import (
	"reflect"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/mirror"
)

// TestTheDescriptorIsTheIntersectionLessWhatDependsOnTheStateBeingWrittenOver
// computes the answer from the members rather than writing it down beside the
// implementation.
func TestTheDescriptorIsTheIntersectionLessWhatDependsOnTheStateBeingWrittenOver(t *testing.T) {
	primary := kvtest.NewFake(kvtest.FakeOptions{
		Consistency: iqkvs.Linearizable,
		Durability:  iqkvs.Replicated,
		Retention:   iqkvs.NoEviction,
	})
	secondary := kvtest.NewFake(kvtest.FakeOptions{
		Consistency: iqkvs.ProcessLinearizable,
		Durability:  iqkvs.Fsynced,
		Retention:   iqkvs.NoEviction,
	})
	store := mirror.New(primary, secondary)
	defer closeStore(t, store)

	floor := iqkvs.IntersectDescriptors(iqkvs.Inspect(primary), iqkvs.Inspect(secondary))
	got := store.Descriptor()

	if want := floor.Capabilities &^ mirror.Dropped; got.Capabilities != want {
		t.Errorf("the capabilities are\n\t%v\nand the intersection less what is dropped is\n\t%v",
			got.Capabilities, want)
	}

	// The seven the checkpoint pins by name.
	for _, c := range []iqkvs.Capability{
		iqkvs.CapConditional, iqkvs.CapVersion, iqkvs.CapValueCAS,
		iqkvs.CapCounter, iqkvs.CapSwap, iqkvs.CapAtomicBatch, iqkvs.CapTxn,
	} {
		if !floor.Capabilities.Has(c) {
			t.Fatalf("the members do not have %v, so this case cannot show that it is dropped", c)
		}
		if got.Capabilities.Has(c) {
			t.Errorf("the mirror still advertises %v", c)
		}
	}

	// The two writes are not simultaneous and a read served by the secondary
	// may precede the primary's write, so the intersection is not the answer:
	// two stores that are each better than eventual intersect to something
	// better than eventual, and a mirror between them is not that.
	if floor.Consistency != iqkvs.ProcessLinearizable {
		t.Fatalf("the members intersect to %v, so this case cannot show the difference", floor.Consistency)
	}
	if got.Consistency != iqkvs.Eventual {
		t.Errorf("the mirror publishes consistency %v", got.Consistency)
	}

	// With the indivisible batch and the transaction gone, what is left is one
	// key at a time and each member commits its own.
	if got.Atomicity != iqkvs.SingleKey {
		t.Errorf("the mirror publishes atomicity %v", got.Atomicity)
	}

	// Durability under the default policy is the weaker member's, which the
	// intersection already gives, so the assertion is that nothing was
	// invented.
	if got.Durability != iqkvs.Fsynced {
		t.Errorf("the mirror publishes durability %v and the weaker member promises %v",
			got.Durability, iqkvs.Fsynced)
	}

	// Retention is the intersection's, which is the right rule here: a mirror
	// does not take data out of a caller's view on its own account.
	if got.Retention != floor.Retention {
		t.Errorf("the mirror publishes retention %v and the members intersect to %v",
			got.Retention, floor.Retention)
	}
	if got.TTL != floor.TTL {
		t.Errorf("the mirror publishes TTL %+v and the members intersect to %+v", got.TTL, floor.TTL)
	}
	if !reflect.DeepEqual(got.Limits, floor.Limits) {
		t.Errorf("the mirror publishes limits %+v and the members intersect to %+v", got.Limits, floor.Limits)
	}

	notes := strings.Join(got.Notes, "\n")
	for _, want := range []string{"both members", "acknowledged by the both member", "falls back"} {
		if !strings.Contains(notes, want) {
			t.Errorf("the notes do not mention %q:\n%s", want, notes)
		}
	}
}

// TestAcknowledgingThePrimaryPublishesThePrimarysDurability is the half of the
// acknowledgement decision that is visible in the descriptor rather than only
// in behaviour.
func TestAcknowledgingThePrimaryPublishesThePrimarysDurability(t *testing.T) {
	primary := kvtest.NewFake(kvtest.FakeOptions{Durability: iqkvs.Replicated})
	secondary := kvtest.NewFake(kvtest.FakeOptions{Durability: iqkvs.OSBuffered})

	both := mirror.New(primary, secondary)
	defer closeStore(t, both)
	if got := both.Descriptor().Durability; got != iqkvs.OSBuffered {
		t.Errorf("acknowledging both members publishes durability %v, and the weaker member promises %v",
			got, iqkvs.OSBuffered)
	}

	onlyPrimary := mirror.New(primary, secondary, mirror.WithAcknowledgement(mirror.AckPrimary))
	defer closeStore(t, onlyPrimary)
	if got := onlyPrimary.Descriptor().Durability; got != iqkvs.Replicated {
		t.Errorf("acknowledging the primary publishes durability %v, and the primary promises %v",
			got, iqkvs.Replicated)
	}
	notes := strings.Join(onlyPrimary.Descriptor().Notes, "\n")
	if !strings.Contains(notes, "acknowledged by the primary member") {
		t.Errorf("the notes do not say which member is acknowledged:\n%s", notes)
	}
}

func TestTheDescriptorAgreesWithTheMethods(t *testing.T) {
	store := mirror.New(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.NewFake(kvtest.FakeOptions{}))
	defer closeStore(t, store)

	if err := iqkvs.CheckDescriptorConsistency(store); err != nil {
		t.Error(err)
	}
	published := store.Features().Capabilities()
	methods := iqkvs.FeatureSetOf(store).Capabilities()
	if extra := published &^ methods; extra != 0 {
		t.Errorf("the mirror publishes %v, which its own type has no method for", extra)
	}
	for name, present := range map[string]bool{
		"counter":      hasCounter(store),
		"conditional":  hasConditional(store),
		"transactor":   hasTransactor(store),
		"atomicbatch":  hasAtomicBatcher(store),
		"versioned":    hasVersioned(store),
		"swapper":      hasSwapper(store),
		"valuecompare": hasValueCAS(store),
	} {
		if present {
			t.Errorf("the mirror exposes a %s, and its result would depend on the state being written over", name)
		}
	}
}

func hasCounter(s *mirror.Store) bool       { _, ok := s.Features().Counter(); return ok }
func hasConditional(s *mirror.Store) bool   { _, ok := s.Features().ConditionalWriter(); return ok }
func hasTransactor(s *mirror.Store) bool    { _, ok := s.Features().Transactor(); return ok }
func hasAtomicBatcher(s *mirror.Store) bool { _, ok := s.Features().AtomicBatcher(); return ok }
func hasVersioned(s *mirror.Store) bool     { _, ok := s.Features().VersionedReader(); return ok }
func hasSwapper(s *mirror.Store) bool       { _, ok := s.Features().Swapper(); return ok }
func hasValueCAS(s *mirror.Store) bool      { _, ok := s.Features().ValueCompareAndSwapper(); return ok }

// TestTheRefusedMethodsAreStillThereAndStillRefuse holds the other half of the
// method-set rule: a Go method set is fixed, so a dropped capability is a
// method that refuses rather than a method that is absent.
func TestTheRefusedMethodsAreStillThereAndStillRefuse(t *testing.T) {
	store := mirror.New(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.NewFake(kvtest.FakeOptions{}))
	defer closeStore(t, store)
	ctx := testutil.CleanupContext(t)

	refusals := map[string]error{
		"Txn":              store.Txn(ctx, func(iqkvs.Tx) error { return nil }),
		"AtomicSetMany":    store.AtomicSetMany(ctx, nil),
		"AtomicDeleteMany": store.AtomicDeleteMany(ctx, nil),
		"SaveImage":        store.SaveImage(ctx, nil),
		"LoadImage":        store.LoadImage(ctx, nil),
	}
	if _, err := store.Create(ctx, "k", nil, iqkvs.WriteOptions{}); true {
		refusals["Create"] = err
	}
	if _, err := store.Replace(ctx, "k", nil, iqkvs.WriteOptions{}); true {
		refusals["Replace"] = err
	}
	if _, err := store.Increment(ctx, "k", 1, 0); true {
		refusals["Increment"] = err
	}
	if _, _, err := store.Swap(ctx, "k", nil, iqkvs.WriteOptions{}); true {
		refusals["Swap"] = err
	}
	if _, _, err := store.GetVersioned(ctx, "k"); true {
		refusals["GetVersioned"] = err
	}
	if _, err := store.CompareAndSwapValue(ctx, "k", nil, nil, iqkvs.WriteOptions{}); true {
		refusals["CompareAndSwapValue"] = err
	}

	for name, err := range refusals {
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
