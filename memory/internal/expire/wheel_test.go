package expire_test

import (
	"testing"
	"time"

	"github.com/iqhive/iqkvs/memory/internal/expire"
)

// A caller does not poll a sweeper; it sleeps until the moment the sweeper
// names and then steps. That loop only drains anything if stepping at the named
// moment makes progress, and this test drives the wheel with nothing but its
// own answers, so the deadline in it is never compared against a tick boundary
// worked out by hand.
//
// The defect this protects against is a wheel that files a deadline under the
// tick AFTER it while still reporting the deadline itself: the hand is then one
// tick short of the entry at the moment the caller was told to wake, nothing is
// reclaimed, the identical moment comes back, and the caller spins on a lock it
// takes for nothing until the tick expires. A test that computes the boundary
// itself and steps there cannot see that, because it supplies the very
// correction the wheel failed to make.
func TestWheelMakesProgressAtTheMomentItReports(t *testing.T) {
	t.Parallel()

	const resolution = 10 * time.Millisecond
	w := expire.NewWheel(expire.WheelConfig{Resolution: resolution})

	// Deliberately not on a tick boundary. A deadline that already falls on one
	// hides every rounding error there is.
	deadline := baseNanos + 15*msNanos
	w.Record("a", deadline)

	now := baseNanos
	offered := 0
	onExpire := func(key string) bool {
		if now < deadline {
			t.Errorf("the wheel offered %q at %d, before its deadline %d", key, now, deadline)
		}
		offered++
		return true
	}

	// Four steps is far more than the two this needs. A wheel that is stuck
	// fails on the moment it reports rather than on running out of steps.

	for remaining := 4; remaining > 0; remaining-- {

		if _, next := w.Step(now, 8, onExpire); offered == 0 {
			if next == 0 {
				t.Fatalf("at %d the wheel reports no next deadline while holding %d", now, deadline)
			}
			if next <= now {
				t.Fatalf("at %d the wheel reports next %d, which is not in the future: the caller has nothing to sleep on and steps again on the same clock reading, for ever",
					now, next)
			}
			now = next
			continue
		}
		break

	}

	if offered != 1 {
		t.Fatalf("the wheel offered the key %d times while the caller followed the moments it named; expected exactly once", offered)
	}
	if now > deadline {
		t.Errorf("the caller was carried to %d to reclaim a key due at %d, so the wheel named a moment it would not act on",
			now, deadline)
	}
}

// The wheel checks an entry against its exact deadline before it offers it, so
// a coarse tick can make reclamation late but never early. An offer before the
// deadline is data loss, because the caller acts on it by deleting the key. The
// moment worth probing is the start of the tick that contains the deadline,
// since that is when the entry becomes reachable and a check made against the
// tick rather than the deadline would give it away. At ten milliseconds that is
// visible; at the default one millisecond it would hide.
func TestWheelNeverOffersAKeyBeforeItsDeadline(t *testing.T) {
	t.Parallel()

	const resolution = 10 * time.Millisecond
	w := expire.NewWheel(expire.WheelConfig{Resolution: resolution})
	if got := w.Resolution(); got != resolution {
		t.Fatalf("resolution is %v, not %v", got, resolution)
	}

	// The base is a whole number of ticks, so the arithmetic below is about
	// rounding rather than about where the epoch happens to fall.
	deadline := baseNanos + 15*msNanos
	w.Record("a", deadline)

	offered := 0
	onExpire := func(string) bool { offered++; return true }

	for _, at := range []int64{baseNanos, baseNanos + 10*msNanos, deadline - 1} {
		if _, _ = w.Step(at, 8, onExpire); offered != 0 {
			t.Fatalf("the wheel offered the key at %d, before its deadline of %d", at, deadline)
		}
	}
	if _, _ = w.Step(deadline, 8, onExpire); offered != 1 {
		t.Errorf("the wheel offered the key %d times at its deadline; expected exactly once", offered)
	}
}

// The default resolution decides the horizon, and the horizon is the number
// quoted in the package documentation. If the wheel's shape changes, the
// documented twelve days changes with it, and this is where that is noticed.
func TestWheelDefaultResolution(t *testing.T) {
	t.Parallel()

	if got := expire.NewWheel(expire.WheelConfig{}).Resolution(); got != time.Millisecond {
		t.Errorf("the default resolution is %v, not one millisecond, so the documented horizon is wrong", got)
	}
	if got := expire.NewWheel(expire.WheelConfig{Resolution: -1}).Resolution(); got != time.Millisecond {
		t.Errorf("a nonsensical resolution gave %v rather than falling back to the default", got)
	}
}

// A deadline beyond the horizon cannot be addressed by the wheel's levels, so
// it is parked and reconsidered. The property that matters is that parking is
// invisible from outside: the key expires when it is due, neither early nor
// indefinitely late, however many revolutions the hand makes to get there.
func TestWheelHandlesDeadlinesBeyondItsHorizon(t *testing.T) {
	t.Parallel()

	w := expire.NewWheel(expire.WheelConfig{})
	deadline := baseNanos + 40*24*int64(time.Hour)
	w.Record("far", deadline)

	offered := 0
	onExpire := func(string) bool { offered++; return true }

	// Walk up to the deadline a few days at a time, which takes the hand
	// through several revolutions of the outermost level.
	for at := baseNanos; at < deadline; at += 3 * 24 * int64(time.Hour) {
		reclaimed, next := w.Step(at, 8, onExpire)
		if reclaimed != 0 {
			t.Fatalf("the wheel reclaimed a key at %d that is not due until %d", at, deadline)
		}
		if next == 0 || next > deadline {
			t.Fatalf("at %d the wheel reports next %d for a deadline of %d", at, next, deadline)
		}
	}
	if w.Step(deadline+int64(time.Second), 8, onExpire); offered != 1 {
		t.Errorf("the wheel offered the parked key %d times once it came due; expected once", offered)
	}
}
