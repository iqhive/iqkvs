package failover_test

import (
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/failover"
)

// forwarding is the baseline the wrapper is measured against.
//
// Not the store itself: a value passed to a store held in a wrapper's field
// reaches an interface method the compiler cannot see into, so it escapes,
// where the same value passed to a concrete store in the same function does
// not. Measured against the store, any wrapper looks like it costs an
// allocation on every write.
type forwarding struct{ iqkvs.Store }

// TestAllocationWithAHealthyPrimaryIsNone is the figure worth having: what a
// call costs while nothing has failed, which is every call in a program whose
// primary is up.
//
// It takes a mutex, compares a time against a zero time, and calls the primary.
// The secondary is not touched, the clock is not read while the primary is
// current, and the error is not classified, because there is none.
func TestAllocationWithAHealthyPrimaryIsNone(t *testing.T) {
	if raceDetector {
		t.Skip("under the race detector an operation is charged the detector's own bookkeeping; " +
			"go test runs this in a plain build")
	}

	ctx := testutil.CleanupContext(t)
	primary := kvtest.NewFake(kvtest.FakeOptions{})
	plain := iqkvs.Store(forwarding{primary})
	store := failover.Wrap(primary, kvtest.NewFake(kvtest.FakeOptions{}))
	defer closePair(t, store)

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}

	for name, pair := range map[string]struct{ over, under func() }{
		"get": {
			over:  func() { _, _, _ = store.Get(ctx, "k") },
			under: func() { _, _, _ = plain.Get(ctx, "k") },
		},
		"set": {
			over:  func() { _ = store.Set(ctx, "k", []byte("v")) },
			under: func() { _ = plain.Set(ctx, "k", []byte("v")) },
		},
		"delete": {
			over:  func() { _ = store.Delete(ctx, "absent") },
			under: func() { _ = plain.Delete(ctx, "absent") },
		},
	} {
		t.Run(name, func(t *testing.T) {
			over := testing.AllocsPerRun(200, pair.over)
			under := testing.AllocsPerRun(200, pair.under)
			if over > under {
				t.Errorf("the call allocated %.0f times through the failover and %.0f through a wrapper that only forwards",
					over, under)
			}
			t.Logf("%.0f allocations through the failover, %.0f forwarding", over, under)
		})
	}
}
