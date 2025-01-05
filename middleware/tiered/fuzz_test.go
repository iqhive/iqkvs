package tiered_test

import (
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/tiered"
)

// FuzzTiered_Model runs the tier against the model, with an invalidation
// mechanism in play.
//
// the validation requirements names this target, so nobody has to invent a second name for it.
// What it decides is the thing a cache in front of a store gets wrong: every
// stale read, every write that reached one tier and not the other, and every
// invalidation that did not happen shows up here as a divergence from a store
// that has no cache at all.
//
// The L1 bound is in play because it is the mechanism that needs nothing from
// the backend and is therefore the one a tier is most likely to be deployed
// with, and because a bound the model does not know about is exactly the shape
// of a stale read: if the tier ever served a value past it, the model would
// disagree.
func FuzzTiered_Model(f *testing.F) {
	kvtest.Fuzz(f, func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store {
		return tiered.Wrap(
			kvtest.NewFake(kvtest.FakeOptions{Clock: clock}),
			kvtest.NewFake(kvtest.FakeOptions{Clock: clock}),
			tiered.WithL1TTL(time.Minute),
		)
	})
}

// FuzzTiered_ModelWritingAround asks the same of the policy whose reads and
// writes touch different tiers, which is where an invalidation that did not
// happen is most visible.
func FuzzTiered_ModelWritingAround(f *testing.F) {
	kvtest.Fuzz(f, func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store {
		return tiered.Wrap(
			kvtest.NewFake(kvtest.FakeOptions{Clock: clock}),
			kvtest.NewFake(kvtest.FakeOptions{Clock: clock}),
			tiered.WithWritePolicy(tiered.WriteAround),
		)
	})
}
