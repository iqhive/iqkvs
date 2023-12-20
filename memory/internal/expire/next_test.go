package expire_test

import (
	"strconv"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/memory/internal/expire"
)

// A caller sleeps until next rather than polling, so next has to be a promise
// that nothing expires before it. Reporting a moment after a deadline the
// sweeper is holding means that deadline is missed until something else happens
// to wake the sweeper, which on an idle store may be a very long time: the key
// stays in memory long after it stopped being readable, and the reclamation lag
// the bake-off measures becomes unbounded.
//
// Reporting a moment before a held deadline is allowed, and two of the four do
// it routinely. That costs a wasted pass and nothing else.
func TestNextIsNeverLaterThanAHeldDeadline(t *testing.T) {
	t.Parallel()

	for _, sw := range expire.NewAll() {
		sw := sw
		{
			if !knowsDeadlines(sw) {
				continue
			}
			t.Run(sw.Name(), func(t *testing.T) {
				t.Parallel()

				now := baseNanos
				held := make(map[string]int64)

				// Deadlines are recorded out of order and at wildly different
				// distances, so that a structure which only ever tracks the last
				// deadline it was told about, or only the first, is caught.
				offsets := []int64{5000, 3, 900, 1, 70000, 12, 250, 40, 8, 6000000}
				for i, off := range offsets {
					key := "k" + strconv.Itoa(i)
					deadline := now + off*msNanos
					held[key] = deadline
					sw.Record(key, deadline)
				}

				check := func(stage string) {
					t.Helper()
					_, next := sw.Step(now, 0, func(key string) bool {
						t.Errorf("a step with no budget offered %q", key)
						return false
					})
					if next == 0 {
						if len(held) != 0 {
							t.Fatalf("%s: next is zero while holding %d deadlines", stage, len(held))
						}
						return
					}
					for key, deadline := range held {
						if next > deadline {
							t.Fatalf("%s: next is %d, after the deadline %d held for %q",
								stage, next, deadline, key)
						}
					}
				}

				check("after recording")

				// Taking the earliest deadline away is the case that catches a
				// cached minimum which is never recomputed.
				sw.Forget("k3")
				delete(held, "k3")
				check("after forgetting the earliest")

				// Pulling a deadline in ahead of every other one is the mirror case.
				held["k4"] = now + 2*msNanos
				sw.Record("k4", held["k4"])
				check("after pulling one in")

				// Then run the clock forward and reclaim, checking after each step,
				// because the bound is easiest to get wrong just after the structure
				// has been rearranged by an expiry.

				for remaining := 32; remaining > 0; remaining-- {

					now += 400 * msNanos
					reclaimed, next := sw.Step(now, 3, func(key string) bool {
						deadline, ok := held[key]
						if !ok {
							t.Errorf("offered %q, which is not held", key)
							return false
						}
						if now < deadline {
							t.Errorf("offered %q at %d, before its deadline %d", key, now, deadline)
							return false
						}
						delete(held, key)
						return true
					})
					if reclaimed > 3 {
						t.Fatalf("reclaimed %d on a budget of 3", reclaimed)
					}
					for key, deadline := range held {
						if next != 0 && next > deadline {
							t.Fatalf("at %d next is %d, after the deadline %d held for %q",
								now, next, deadline, key)
						}
						if next == 0 {
							t.Fatalf("at %d next is zero while %q is held until %d", now, key, deadline)
						}
					}

				}

			})
		}
	}
}

// The other half of the same contract. A caller does not poll: it sleeps until
// the moment the sweeper names, steps, and sleeps again on the moment it is
// given back. Promising a moment no later than the earliest deadline held is
// only half of what that loop needs; the other half is that stepping at the
// promised moment gets somewhere. A sweeper that names a moment it will not act
// on livelocks the caller, which under a mock clock never terminates and under
// a real one is a tight loop taking the shard lock for nothing until the
// sweeper's own rounding catches up.
//
// This is the only test in the package that closes the loop between the moment
// a sweeper reports and the clock it is next given. Every other one advances
// the clock by an amount the test chose, which is exactly the correction a
// sweeper that rounds its answer away has failed to make.
func TestSteppingAtTheMomentReportedDrainsEverySweeper(t *testing.T) {
	t.Parallel()

	for _, sw := range expire.NewAll() {
		sw := sw
		{
			if !knowsDeadlines(sw) {
				continue
			}
			t.Run(sw.Name(), func(t *testing.T) {
				t.Parallel()

				now := baseNanos
				held := make(map[string]int64)
				// Deadlines at very different distances, and deliberately not on
				// any sweeper's internal boundary, so that a structure which rounds
				// its answer to a coarser grid than it acts on is caught.
				offsets := []int64{7, 1500, 3, 90, 40000, 12}
				for i, off := range offsets {
					key := "k" + strconv.Itoa(i)
					deadline := now + off*msNanos + 1
					held[key] = deadline
					sw.Record(key, deadline)
				}

				// A budget smaller than the number of keys, so that draining takes
				// several steps and a sweeper cannot finish by luck on the first.
				// The cap is far above the handful of passes this needs; a stuck
				// sweeper reaches it having reclaimed nothing for most of them.
				const maxSteps = 128
				for steps := 0; len(held) > 0; steps++ {
					if steps == maxSteps {
						t.Fatalf("%d steps driven by nothing but the moments %s named left %d deadlines unreclaimed, the clock stuck at %d",
							maxSteps, sw.Name(), len(held), now)
					}
					_, next := sw.Step(now, 2, func(key string) bool {
						deadline, ok := held[key]
						if !ok {
							t.Errorf("offered %q, which is not held", key)
							return false
						}
						if now < deadline {
							t.Errorf("offered %q at %d, before its deadline %d", key, now, deadline)
							return false
						}
						delete(held, key)
						return true
					})
					if len(held) == 0 {
						break
					}
					if next == 0 {
						t.Fatalf("%s named no next deadline at %d while %d are still held, so the caller stops driving it",
							sw.Name(), now, len(held))
					}
					// A moment already past is not a promise the caller can sleep
					// on, but it is not a livelock either as long as the step that
					// produced it moved the sweeper on, so the clock simply stays
					// where it is and the step count is what catches a sweeper
					// going nowhere.
					now = max(now, next)
				}
			})
		}
	}
}

// The lazy sweeper's answer to next is the one thing about it that could mislead
// a caller: it must say it knows of nothing, so that the caller does not set a
// timer for a sweep that would do nothing when it fired.
func TestLazyNeverAsksToBeWokenUp(t *testing.T) {
	t.Parallel()

	sw := expire.NewLazy()
	sw.Record("a", baseNanos+int64(time.Hour))
	reclaimed, next := sw.Step(baseNanos+int64(2*time.Hour), 100, func(key string) bool {
		t.Errorf("the lazy sweeper offered %q", key)
		return false
	})
	if reclaimed != 0 || next != 0 {
		t.Errorf("the lazy sweeper reported (%d, %d); it reclaims nothing and knows of nothing", reclaimed, next)
	}
}
