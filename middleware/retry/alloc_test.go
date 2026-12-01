package retry_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/retry"
)

// The path where this wrapper does nothing is the only figure worth having for
// it, and it is an allocation question rather than a throughput one.
//
// A retry wrapper sits in front of every call a program makes, and the
// overwhelming majority of those calls succeed first time. What that costs is
// one comparison and one array index: the first attempt is made before the
// clock, the budget or the backoff is consulted, so a success touches none of
// them. Nothing here is decided by a benchmark, because the design
// assigns this group no benchmark identifier and a throughput cell would
// produce a comparative no record needs.
//
// The comparison is against a wrapper that only forwards, not against the store
// itself, and the difference between those two baselines is the whole reason
// this test is written the way it is. A value passed to a store held in a
// wrapper's field reaches an interface method the compiler cannot see into, so
// it escapes; the same value passed to a concrete store in the same function
// does not. Measured against the store, this wrapper would look like it costs
// an allocation on every write, and what that would be measuring is the
// existence of a wrapper rather than anything this one does.
type forwarding struct{ iqkvs.Store }

func TestAllocationOnTheSuccessfulPathIsNone(t *testing.T) {
	if raceDetector {
		t.Skip("under the race detector an operation is charged the detector's own bookkeeping; " +
			"make gates runs this in a plain build")
	}

	ctx := context.Background()
	fake := kvtest.NewFake(kvtest.FakeOptions{})
	store := retry.Wrap(fake)
	plain := iqkvs.Store(forwarding{fake})
	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}

	for name, pair := range map[string]struct{ retrying, forwarding func() }{
		"get": {
			retrying:   func() { _, _, _ = store.Get(ctx, "k") },
			forwarding: func() { _, _, _ = plain.Get(ctx, "k") },
		},
		"set": {
			retrying:   func() { _ = store.Set(ctx, "k", []byte("v")) },
			forwarding: func() { _ = plain.Set(ctx, "k", []byte("v")) },
		},
		"delete": {
			retrying:   func() { _ = store.Delete(ctx, "absent") },
			forwarding: func() { _ = plain.Delete(ctx, "absent") },
		},
	} {
		t.Run(name, func(t *testing.T) {
			retrying := testing.AllocsPerRun(200, pair.retrying)
			forwarded := testing.AllocsPerRun(200, pair.forwarding)
			if retrying > forwarded {
				t.Errorf("the call allocated %.0f times through this wrapper and %.0f through one that only forwards",
					retrying, forwarded)
			}
			t.Logf("%.0f allocations retrying, %.0f forwarding", retrying, forwarded)
		})
	}
}

// TestNothingIsConsultedBeforeTheFirstAttempt is the reason the count above is
// what it is, checked rather than asserted: a wrapper that took its budget's
// lock on every call would still allocate nothing and would still be wrong,
// because the cost it added would be contention rather than memory.
func TestNothingIsConsultedBeforeTheFirstAttempt(t *testing.T) {
	ctx := context.Background()
	// A budget of nothing at all. Every retry is refused, so a wrapper that
	// consulted it before the first attempt would refuse the call outright.
	store := retry.Wrap(kvtest.NewFake(kvtest.FakeOptions{}), retry.Budget(0-1, 0))
	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("a successful write was refused: %v", err)
	}

	spent := retry.Wrap(kvtest.NewFake(kvtest.FakeOptions{}), retry.Budget(1, time.Hour))
	for range 10 {
		if err := spent.Set(ctx, "k", []byte("v")); err != nil {
			t.Fatalf("a successful write was refused after nine like it: %v", err)
		}
	}
}

// TestAStoreWithoutAnOperationRefusesRatherThanRetrying is the other edge of
// the same path: an unsupported operation is decided here and never reaches a
// backend, so it cannot be retried into a loop.
func TestAStoreWithoutAnOperationRefusesRatherThanRetrying(t *testing.T) {
	store := retry.Wrap(kvtest.NewFake(kvtest.FakeOptions{Withhold: iqkvs.CapCounter}))

	_, err := store.Increment(context.Background(), "k", 1, 0)
	if !errors.Is(err, iqkvs.ErrUnsupported) {
		t.Errorf("a withheld counter answered %v", err)
	}
	if iqkvs.IsRetryable(err) {
		t.Error("an unsupported operation reported itself retryable")
	}
}
