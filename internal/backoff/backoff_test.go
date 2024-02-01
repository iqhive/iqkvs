package backoff_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/internal/backoff"
)

func TestTheIntervalDoublesAndThenStops(t *testing.T) {
	const base = 1 * time.Millisecond
	const steps = 3

	count := 8
	for attempt := 0; attempt < count; attempt++ {

		window := base << uint(min(attempt, steps))

		for remaining := 50; remaining > 0; remaining-- {

			got := backoff.Interval(attempt, base, steps)
			if got < window/2 || got > window {
				t.Fatalf("attempt %d waited %v, outside the upper half of %v", attempt, got, window)
			}

		}

	}

	// Past the ceiling the window stops growing, which is what stops a long
	// outage from turning into a wait nobody is still waiting through.
	if ceiling := base << steps; backoff.Interval(1000, base, steps) > ceiling {
		t.Errorf("an attempt far past the ceiling waited longer than %v", ceiling)
	}
}

func TestTheIntervalIsRandomRatherThanAFixedFraction(t *testing.T) {
	const base = 16 * time.Millisecond

	seen := map[time.Duration]bool{}

	for remaining2 := 200; remaining2 > 0; remaining2-- { // Two values would satisfy "not constant" and still leave callers in
		// lockstep, so the bar is higher than that.

		seen[backoff.Interval(0, base, backoff.Steps)] = true

	}

	if len(seen) < 10 {
		t.Errorf("200 draws produced %d distinct waits, which is not enough to break a lockstep", len(seen))
	}
}

func TestAnUnusableBaseFallsBackRatherThanSpinning(t *testing.T) {
	for name, got := range map[string]time.Duration{
		"zero base":        backoff.Interval(0, 0, backoff.Steps),
		"negative base":    backoff.Interval(0, -time.Second, backoff.Steps),
		"negative attempt": backoff.Interval(-1, backoff.Base, backoff.Steps),
		"negative steps":   backoff.Interval(5, backoff.Base, -1),
	} {
		got := got
		{
			t.Run(name, func(t *testing.T) {
				if got <= 0 {
					t.Errorf("the wait is %v, so a loop calling this would spin", got)
				}
				if got > backoff.Base {
					t.Errorf("the wait is %v, which is more than the first interval", got)
				}
			})
		}
	}
}

func TestSleepReturnsTheContextsErrorRatherThanWaitingItOut(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	start := time.Now()
	// A base large enough that waiting it out would be unmistakable.
	err := backoff.Sleep(ctx, 4, time.Second, backoff.Steps)
	if err == nil {
		t.Fatal("sleeping under a cancelled context returned nil")
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("sleeping under a cancelled context returned %v", err)
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("it waited %v before noticing the cancellation", took)
	}
}

func TestSleepWaitsWhenTheContextIsLive(t *testing.T) {
	start := time.Now()
	if err := backoff.Sleep(context.Background(), 0, 2*time.Millisecond, backoff.Steps); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took < time.Millisecond {
		t.Errorf("it returned after %v, which is less than half the first interval", took)
	}
}
