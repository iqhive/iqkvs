package tiered_test

import (
	"errors"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/tiered"
)

// A tier that promises nothing about consistency leaves the tiered over it
// promising nothing either, whichever tier it is. It used to raise unknown to
// eventual. The rebuild measures against L2's descriptor and refuses a wrapper
// that adds a promise, so building it over an L2 with no descriptor panicked;
// over an L1 with none it built and published eventual, which that tier never
// promised, and a caller requiring eventual consistency was accepted.
func TestOverStoresThatPromiseNothingItPromisesNothing(t *testing.T) {
	described := func() iqkvs.Store { return kvtest.NewFake(kvtest.FakeOptions{}) }
	plain := func() iqkvs.Store { return newPlainStore() }
	for name, tiers := range map[string][2]func() iqkvs.Store{
		"Both": {plain, plain},
		"L1":   {plain, described},
		"L2":   {described, plain},
	} {
		t.Run(name, func(t *testing.T) {
			s := tiered.Wrap(tiers[0](), tiers[1]())
			t.Cleanup(func() { _ = iqkvs.Close(s) })

			if got := s.Descriptor().Consistency; got != iqkvs.ConsistencyUnknown {
				t.Errorf("over a tier that promises nothing it publishes %v", got)
			}
			need := iqkvs.Requirements{MinConsistency: iqkvs.Eventual}
			if err := iqkvs.Require(s, need); !errors.Is(err, iqkvs.ErrRequirementsNotMet) {
				t.Errorf("a caller requiring eventual consistency was accepted: %v", err)
			}
			if err := s.Set(testutil.CleanupContext(t), "k", []byte("v")); err != nil {
				t.Fatal(err)
			}
			wantValue(t, "a read through it", s, "k", "v")
		})
	}
}

// Under write-back the lasting copy of a flushed write is L2's, so an L2 that
// promises nothing about retention or durability leaves the tier promising
// nothing about them either, whatever L1 promises. It used to publish L1's,
// which raised L2's unknown to L1's promises where the rebuild could not see
// it, so a write-back tier passed the Require that write-through over the same
// two tiers failed.
func TestWriteBackOverAnL2ThatPromisesNothingPromisesNothing(t *testing.T) {
	need := iqkvs.Requirements{MinDurability: iqkvs.Volatile, NoEviction: true}
	for name, opts := range map[string][]tiered.Option{
		"through": nil,
		"back":    {tiered.WithWriteBack(4)},
	} {
		t.Run(name, func(t *testing.T) {
			s := tiered.Wrap(kvtest.NewFake(kvtest.FakeOptions{}), newPlainStore(), opts...)
			t.Cleanup(func() { _ = iqkvs.Close(s) })

			got := s.Descriptor()
			if got.Retention != iqkvs.RetentionUnknown {
				t.Errorf("over an L2 that promises nothing it publishes retention %v", got.Retention)
			}
			if got.Durability != iqkvs.DurabilityUnknown {
				t.Errorf("over an L2 that promises nothing it publishes durability %v", got.Durability)
			}
			if err := iqkvs.Require(s, need); !errors.Is(err, iqkvs.ErrRequirementsNotMet) {
				t.Errorf("a caller requiring durability and no eviction was accepted: %v", err)
			}
		})
	}
}
