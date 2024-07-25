package loader_test

import (
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/loader"
)

// forwarding is the baseline the wrapper is measured against.
//
// Not the store itself, and the difference matters: a value passed to a store
// held in a wrapper's field reaches an interface method the compiler cannot see
// into, so it escapes, where the same value passed to a concrete store in the
// same function does not. Measured against the store, any wrapper looks like it
// costs an allocation, and what that would measure is the existence of a
// wrapper rather than anything this one does.
type forwarding struct{ iqkvs.Store }

// TestAllocationOnAFreshHitIsNone is the figure worth having for a loader: what
// a read costs when the value is there and current, which is the overwhelming
// majority of reads a cache serves.
//
// A hit consults nothing. The negative cache is not looked at when there is no
// negative-cache window, the expiry is not read when no window needs it, and
// the flight group is not touched at all: what is left is the call to the store
// underneath.
func TestAllocationOnAFreshHitIsNone(t *testing.T) {
	if raceDetector {
		t.Skip("under the race detector an operation is charged the detector's own bookkeeping; " +
			"go test runs this in a plain build")
	}

	ctx := testutil.CleanupContext(t)
	clock := kvtest.NewClock()
	fake := kvtest.NewFake(kvtest.FakeOptions{Clock: clock})
	plain := iqkvs.Store(forwarding{fake})

	store := loader.Wrap(fake, nothing, loader.WithFresh(time.Hour), loader.WithClock(clock))
	defer closeStore(t, store)

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}

	loading := testing.AllocsPerRun(200, func() { _, _, _ = store.Get(ctx, "k") })
	forwarded := testing.AllocsPerRun(200, func() { _, _, _ = plain.Get(ctx, "k") })
	if loading > forwarded {
		t.Errorf("a fresh hit allocated %.0f times through the loader and %.0f through a wrapper that only forwards",
			loading, forwarded)
	}
	t.Logf("%.0f allocations through the loader, %.0f forwarding", loading, forwarded)
}

// TestAllocationWithANegativeCacheIsStillNone is the next case along: a caller
// who turned the negative cache on pays a map lookup under a mutex on every
// read, and nothing else.
func TestAllocationWithANegativeCacheIsStillNone(t *testing.T) {
	if raceDetector {
		t.Skip("under the race detector an operation is charged the detector's own bookkeeping; " +
			"go test runs this in a plain build")
	}

	ctx := testutil.CleanupContext(t)
	clock := kvtest.NewClock()
	fake := kvtest.NewFake(kvtest.FakeOptions{Clock: clock})
	plain := iqkvs.Store(forwarding{fake})

	store := loader.Wrap(fake, nothing,
		loader.WithFresh(time.Hour), loader.WithNegativeCache(time.Hour), loader.WithClock(clock))
	defer closeStore(t, store)

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}

	loading := testing.AllocsPerRun(200, func() { _, _, _ = store.Get(ctx, "k") })
	forwarded := testing.AllocsPerRun(200, func() { _, _, _ = plain.Get(ctx, "k") })
	if loading > forwarded {
		t.Errorf("a hit with the negative cache on allocated %.0f times against %.0f forwarding",
			loading, forwarded)
	}
}
