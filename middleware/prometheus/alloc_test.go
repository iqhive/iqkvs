package prometheus_test

import (
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	kvprom "github.com/iqhive/iqkvs/middleware/prometheus"
)

// forwarding is the baseline the wrapper is measured against.
//
// Not the store itself: a value passed to a store held in a wrapper's field
// reaches an interface method the compiler cannot see into, so it escapes,
// where the same value passed to a concrete store in the same function does
// not. Measured against the store, any wrapper looks like it costs an
// allocation on every write.
type forwarding struct{ iqkvs.Store }

// TestAllocationOnAnInstrumentedCallIsNone is the figure worth having for this
// wrapper: what counting an operation costs a program on its hot path.
//
// It is none, which was worth checking rather than assuming. The wrapper's own
// path builds its event on its own frame and hands it over by value, and the
// client library's WithLabelValues hashes a label set and finds a counter that
// already exists. Neither reaches the heap.
//
// The figure is logged as well as asserted, because the second half of it is
// the client library's and a version of that library which started allocating
// would fail this test for a reason nobody here introduced. That is the gate
// working: a metrics wrapper that costs an allocation per operation is one a
// caller needs to know about before they put it in front of a memory engine.
func TestAllocationOnAnInstrumentedCallIsNone(t *testing.T) {
	if raceDetector {
		t.Skip("under the race detector an operation is charged the detector's own bookkeeping; " +
			"make gates runs this in a plain build")
	}

	ctx := t.Context()
	fake := kvtest.NewFake(kvtest.FakeOptions{})
	plain := iqkvs.Store(forwarding{fake})
	m, err := kvprom.New(nil)
	if err != nil {
		t.Fatalf("building: %v", err)
	}
	store := m.Wrap(fake)

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}

	for name, pair := range map[string]struct{ measured, forwarding func() }{
		"get": {
			measured:   func() { _, _, _ = store.Get(ctx, "k") },
			forwarding: func() { _, _, _ = plain.Get(ctx, "k") },
		},
		"set": {
			measured:   func() { _ = store.Set(ctx, "k", []byte("v")) },
			forwarding: func() { _ = plain.Set(ctx, "k", []byte("v")) },
		},
	} {
		t.Run(name, func(t *testing.T) {
			measured := testing.AllocsPerRun(200, pair.measured)
			forwarded := testing.AllocsPerRun(200, pair.forwarding)
			t.Logf("%.0f allocations through the metrics, %.0f forwarding", measured, forwarded)

			if measured > forwarded {
				t.Errorf("the call allocated %.0f times through the metrics and %.0f through a wrapper that only forwards",
					measured, forwarded)
			}
		})
	}
}
