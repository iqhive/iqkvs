package breaker_test

import (
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/breaker"
)

// forwarding is the baseline the wrapper is measured against.
//
// Not the store itself: a value passed to a store held in a wrapper's field
// reaches an interface method the compiler cannot see into, so it escapes,
// where the same value passed to a concrete store in the same function does
// not. Measured against the store, any wrapper looks like it costs an
// allocation on every write.
type forwarding struct{ iqkvs.Store }

// TestAllocationOnAClosedBreakerIsNone is the figure worth having for this
// wrapper: what a successful call costs while the breaker is closed, which is
// every call in a program whose backend is healthy.
//
// A closed breaker takes its mutex twice, reads a state and returns. It never
// looks at the error, because there is none, and it never reads the clock.
func TestAllocationOnAClosedBreakerIsNone(t *testing.T) {
	if raceDetector {
		t.Skip("under the race detector an operation is charged the detector's own bookkeeping; " +
			"go test runs this in a plain build")
	}

	ctx := testutil.CleanupContext(t)
	fake := kvtest.NewFake(kvtest.FakeOptions{})
	plain := iqkvs.Store(forwarding{fake})
	store := breaker.Wrap(fake)
	defer func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	}()

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}

	for name, pair := range map[string]struct{ guarded, forwarding func() }{
		"get": {
			guarded:    func() { _, _, _ = store.Get(ctx, "k") },
			forwarding: func() { _, _, _ = plain.Get(ctx, "k") },
		},
		"set": {
			guarded:    func() { _ = store.Set(ctx, "k", []byte("v")) },
			forwarding: func() { _ = plain.Set(ctx, "k", []byte("v")) },
		},
		"delete": {
			guarded:    func() { _ = store.Delete(ctx, "absent") },
			forwarding: func() { _ = plain.Delete(ctx, "absent") },
		},
	} {
		t.Run(name, func(t *testing.T) {
			guarded := testing.AllocsPerRun(200, pair.guarded)
			forwarded := testing.AllocsPerRun(200, pair.forwarding)
			if guarded > forwarded {
				t.Errorf("the call allocated %.0f times through a closed breaker and %.0f through a wrapper that only forwards",
					guarded, forwarded)
			}
			t.Logf("%.0f allocations through the breaker, %.0f forwarding", guarded, forwarded)
		})
	}
}
