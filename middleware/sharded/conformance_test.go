package sharded_test

import (
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/sharded"
)

// members builds n fakes on one clock, which is what a router is asked to
// spread keys over here.
func members(clock *kvtest.Clock, n int, o ...func(*kvtest.FakeOptions)) []iqkvs.Store {
	out := make([]iqkvs.Store, n)
	for i := range out {
		opts := kvtest.FakeOptions{Clock: clock}
		for _, fn := range o {
			fn(&opts)
		}
		out[i] = kvtest.NewFake(opts)
	}
	return out
}

// TestConformance runs the suite over a router whose members are all the same
// shape.
func TestConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return sharded.New(members(clock, 4))
	}, kvtest.WithClock(clock))
}

// TestConformanceOverAMixedSet asks it of members that are not the same shape,
// which is what an intersection is for.
func TestConformanceOverAMixedSet(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return sharded.New([]iqkvs.Store{
			kvtest.NewFake(kvtest.FakeOptions{Clock: clock}),
			kvtest.NewFake(kvtest.FakeOptions{Clock: clock, Withhold: iqkvs.CapCounter | iqkvs.CapSwap}),
			kvtest.NewFake(kvtest.FakeOptions{Clock: clock, Withhold: iqkvs.CapWatch}),
		})
	}, kvtest.WithClock(clock))
}

// TestOneMember is the degenerate router, which is legal because a
// configuration with one shard today and four tomorrow is an ordinary thing to
// have and failing on the first of them would fail in development and work in
// production.
func TestOneMember(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return sharded.New(members(clock, 1))
	}, kvtest.WithClock(clock))
}
