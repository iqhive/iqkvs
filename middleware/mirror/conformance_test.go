package mirror_test

import (
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/mirror"
)

// TestConformance runs the suite over a pair that is healthy, which is the
// question the suite answers here: whether a wrapper whose writes all reach
// both members keeps the contract it publishes.
//
// The fakes grant the suite no leniency: they do not duplicate, do not miss, do
// not evict, and their clock is exact. So every hazard the suite then tolerates
// is this wrapper's own or nobody's.
func TestConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return mirror.New(
			kvtest.NewFake(kvtest.FakeOptions{Clock: clock}),
			kvtest.NewFake(kvtest.FakeOptions{Clock: clock}),
		)
	}, kvtest.WithClock(clock))
}

// TestConformanceOverAMixedPair asks it of two members that are not the same
// shape, which is what a migration's pair almost always is.
func TestConformanceOverAMixedPair(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return mirror.New(
			kvtest.NewFake(kvtest.FakeOptions{Clock: clock}),
			kvtest.NewFake(kvtest.FakeOptions{Clock: clock, Withhold: iqkvs.CapPrefixDelete}),
		)
	}, kvtest.WithClock(clock))
}

// TestConformanceAcknowledgingThePrimary asks it of the policy that does not
// report the secondary's failures, over a pair where the secondary has none.
func TestConformanceAcknowledgingThePrimary(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return mirror.New(
			kvtest.NewFake(kvtest.FakeOptions{Clock: clock}),
			kvtest.NewFake(kvtest.FakeOptions{Clock: clock}),
			mirror.WithAcknowledgement(mirror.AckPrimary),
		)
	}, kvtest.WithClock(clock))
}
