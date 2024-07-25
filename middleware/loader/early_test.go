package loader

import (
	"testing"
	"time"
)

// TestTheEarlyRefreshIsAPropertyOfTheDraw is the probabilistic refresh asserted
// as a property over a sequence of random draws rather than as a probability
// observed once, which is not an assertion.
//
// The decision is a pure function of how long the value has left and one draw,
// which is what makes that possible, and it is why the draw is an argument
// rather than something the function takes for itself. The test is in the
// package for the same reason: the shape that makes this testable is not API a
// caller needs.
func TestTheEarlyRefreshIsAPropertyOfTheDraw(t *testing.T) {
	const fresh = 10 * time.Second

	decide := &Store{opts: Options{Fresh: fresh, EarlyRefresh: 1}, estimate: time.Second}

	// A draw of one is no lead at all, so nothing refreshes early.
	for _, remaining := range []time.Duration{fresh, fresh / 2, time.Millisecond} {
		if decide.early(remaining, 1) {
			t.Errorf("a draw of one refreshed a value with %s left", remaining)
		}
	}

	// As the draw approaches zero the lead grows without bound, so a value with
	// any time left at all is refreshed.
	for _, remaining := range []time.Duration{fresh, fresh / 2, time.Millisecond} {
		if !decide.early(remaining, 1e-12) {
			t.Errorf("a draw near zero left a value with %s alone", remaining)
		}
	}

	// The decision is monotone in what is left: a draw that refreshes a value
	// with plenty of time left refreshes one that is about to expire.
	for _, draw := range []float64{0.001, 0.01, 0.1, 0.3, 0.5, 0.9} {
		if decide.early(fresh, draw) && !decide.early(time.Millisecond, draw) {
			t.Errorf("a draw of %v refreshed a value with %s left and not one about to expire", draw, fresh)
		}
	}

	// And monotone in the draw: a smaller draw is a longer lead, so whatever a
	// draw refreshes, every smaller draw refreshes too.
	for _, remaining := range []time.Duration{fresh, fresh / 2, time.Second} {
		refreshed := false
		for _, draw := range []float64{0.9, 0.5, 0.3, 0.1, 0.01, 0.001, 1e-6} {
			got := decide.early(remaining, draw)
			if refreshed && !got {
				t.Errorf("with %s left, a draw of %v refreshed and a smaller one did not", remaining, draw)
			}
			refreshed = refreshed || got
		}
	}

	// Beta scales it: zero never refreshes early, whatever the draw.
	never := &Store{opts: Options{Fresh: fresh}, estimate: time.Second}
	for _, draw := range []float64{0, 1e-9, 0.5, 1} {
		if never.early(time.Millisecond, draw) {
			t.Errorf("a beta of zero refreshed early on a draw of %v", draw)
		}
	}

	// The stale window is not freshness, so what is measured is the part of the
	// expiry that is: a value with only its stale window left is past being
	// fresh and is refreshed on every draw.
	withStale := &Store{opts: Options{Fresh: fresh, Stale: 5 * time.Second, EarlyRefresh: 1}, estimate: time.Second}
	for _, draw := range []float64{0, 0.5, 1} {
		if !withStale.early(4*time.Second, draw) {
			t.Errorf("a value with only its stale window left was not refreshed on a draw of %v", draw)
		}
	}
}

// TestTheLoadEstimateFollowsTheLoads is what the early refresh is scaled by: a
// key whose load is slow starts refreshing sooner than one whose load is quick.
func TestTheLoadEstimateFollowsTheLoads(t *testing.T) {
	s := &Store{estimate: time.Millisecond}

	for range 100 {
		s.observe(time.Second)
	}
	if s.estimate < 900*time.Millisecond {
		t.Errorf("a hundred one-second loads left the estimate at %s", s.estimate)
	}

	// And it is an average rather than the last value, so one unusual load does
	// not move the schedule for every key.
	s.observe(time.Hour)
	if s.estimate > 10*time.Minute {
		t.Errorf("one unusual load moved the estimate to %s", s.estimate)
	}

	// A load that took no measurable time says nothing and is ignored.
	before := s.estimate
	s.observe(0)
	s.observe(-time.Second)
	if s.estimate != before {
		t.Errorf("the estimate moved from %s to %s on a load that took no time", before, s.estimate)
	}
}
