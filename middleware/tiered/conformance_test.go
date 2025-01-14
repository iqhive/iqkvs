package tiered_test

import (
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/tiered"
)

// TestConformance runs the suite over the default policy.
func TestConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return strict(clock)
	}, kvtest.WithClock(clock))
}

// TestConformanceWritingAround runs it over the policy that writes to L2 alone.
func TestConformanceWritingAround(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return strict(clock, tiered.WithWritePolicy(tiered.WriteAround))
	}, kvtest.WithClock(clock))
}

// TestConformanceWritingBack runs it over the experiment, which ships off and
// is enabled here because a policy no suite ever ran is not an experiment, it
// is an untested branch.
func TestConformanceWritingBack(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return strict(clock, tiered.WithWriteBack(8))
	}, kvtest.WithClock(clock))
}

// TestConformanceWithABoundedL1 runs it with the invalidation mechanism that
// needs nothing from the backend.
func TestConformanceWithABoundedL1(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return strict(clock, tiered.WithL1TTL(time.Minute))
	}, kvtest.WithClock(clock))
}
