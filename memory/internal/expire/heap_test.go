package expire_test

import (
	"github.com/iqhive/iqkvs/memory/internal/expire"
	"strconv"
	"testing"
	"time"
)

// heapCompactFloorForTest mirrors the unexported floor below which the heap
// stops bothering to compact. It is repeated here rather than exported, because
// exporting it would invite a caller to depend on a number that exists purely
// to stop the rule firing on a heap too small for it to matter.
const heapCompactFloorForTest = 32

// Lazy deletion is only affordable if the tombstones it leaves are swept up
// eventually. Without the compaction rule, a table that sets and clears TTLs
// for years grows an array of dead entries that nothing ever pops, which is a
// leak that no test of reclamation would ever notice: every live key still
// expires exactly on time while the memory behind the dead ones is never
// returned.
func TestHeapCompactsAwayTombstones(t *testing.T) {
	t.Parallel()

	h := expire.NewHeap()

	count := 200
	for i := 0; i < count; i++ {

		h.Record("k"+strconv.Itoa(i), baseNanos+int64(i+1)*msNanos)

	}

	if got := h.Tombstones(); got != 0 {
		t.Errorf("a heap of live entries reports %d tombstones", got)
	}

	count2 := 200
	for i := 0; i < count2; i++ {

		h.Forget("k" + strconv.Itoa(i))

	}

	if got := h.Tombstones(); got > heapCompactFloorForTest {
		t.Errorf("forgetting every key left %d tombstones; the compaction rule did not fire", got)
	}

	count3 :=

		// Rewriting one key is the other way to make tombstones, and the way a real
		// workload makes them by the million: every Set with a TTL supersedes the
		// entry the last one pushed.
		500
	for i := 0; i < count3; i++ {

		h.Record("hot", baseNanos+int64(i+1)*msNanos)

	}

	if got := h.Tombstones(); got > heapCompactFloorForTest {
		t.Errorf("five hundred rewrites of one key left %d tombstones", got)
	}

	// The survivor still expires on time, which is the thing compaction must
	// not disturb.
	reclaimed, _ := h.Step(baseNanos+600*msNanos, 8, func(key string) bool {
		if key != "hot" {
			t.Errorf("the heap offered %q, which was forgotten", key)
			return false
		}
		return true
	})
	if reclaimed != 1 {
		t.Errorf("the heap reclaimed %d keys; only the surviving one was due", reclaimed)
	}
	if got := h.Tombstones(); got != 0 {
		t.Errorf("an empty heap reports %d tombstones", got)
	}
}

// Superseding a key leaves the old entry in the array as a tombstone, and a
// tombstone that ends up on the root would be answering the next question on
// behalf of a key that no longer has that deadline. Both directions of that are
// wrong for a caller that sleeps on the answer.
//
// Earlier than every live deadline, it wakes the caller for nothing: the caller
// arms a timer, the step it takes reclaims nothing, and only then is it told
// the real deadline. Waking once per expiry rather than once per tick is the
// heap's entire advantage over the wheel, and a strategy that spends a wake-up
// per superseded key has given it away.
func TestHeapDoesNotWakeTheCallerForASupersededDeadline(t *testing.T) {
	t.Parallel()

	h := expire.NewHeap()
	soon := baseNanos + 100*msNanos
	later := baseNanos + int64(time.Hour)
	h.Record("a", soon)
	// The rewrite pushes the key's deadline out. The entry holding the old one
	// is now dead, and it sorts ahead of every live entry in the array.
	h.Record("a", later)

	_, next := h.Step(baseNanos, 8, func(key string) bool {
		t.Errorf("the heap offered %q at %d, before its deadline of %d", key, baseNanos, later)
		return false
	})
	if next != later {
		t.Errorf("the heap names %d as its next deadline; the only deadline it holds is %d, and the difference is a wake-up spent on a key that no longer expires then",
			next, later)
	}
}

// The other direction of the same defect. Once the last live entry has been
// reclaimed the heap holds no deadline at all, and it has to say so: a caller
// reads zero as "no timer needed", so a tombstone's deadline answering here
// arms a timer for a key that does not exist, and the heap keeps that dead
// key's string in memory until the timer fires. Below the compaction floor
// nothing else would ever clear it.
func TestHeapNamesNoDeadlineOnceItHoldsNone(t *testing.T) {
	t.Parallel()

	h := expire.NewHeap()
	due := baseNanos + 100*msNanos
	// Pulling the deadline in leaves a tombstone that sorts behind the live
	// entry, so it is still there once the live one has been popped.
	h.Record("a", baseNanos+int64(time.Hour))
	h.Record("a", due)

	reclaimed, next := h.Step(due, 8, func(string) bool { return true })
	if reclaimed != 1 {
		t.Fatalf("the heap reclaimed %d keys at %d; the one key it held was due", reclaimed, due)
	}
	if next != 0 {
		t.Errorf("the heap names %d as its next deadline while holding nothing, so a caller arms a timer for a key that is gone", next)
	}
	if got := h.Tombstones(); got != 0 {
		t.Errorf("the heap kept %d dead entries, and with them the keys they name, below the size at which compaction would clear them", got)
	}
}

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

// The incremental sweeper reports the smallest deadline its pass has seen, and
// a pass can be overtaken by a removal: dropping an entry moves the last entry
// of the list backwards into the vacated slot, which for a slot behind the
// cursor is ground the pass has already walked. Without folding the moved
// entry's deadline in at the moment of the move, the pass can finish having
// never seen the smallest deadline in the list and publish a later one, and a
// caller that sleeps until then sleeps through an expiry: the key stops being
// readable on time, but its memory is held until something else happens to wake
// the sweeper, which on an idle store may be a very long time.
//
// The bound may still be earlier than the true minimum, because a deadline is
// never folded back out when its entry goes. That costs a wasted pass, so this
// test asserts only that the bound is never late.
func TestIncrementalBoundSurvivesARemovalMidPass(t *testing.T) {
	t.Parallel()

	s := expire.NewIncremental()
	now := baseNanos
	held := map[string]int64{
		"a": now + 300*msNanos,
		"b": now + 500*msNanos,
		"c": now + 100*msNanos,
	}
	// Recorded in this order so that the smallest deadline is at the end of the
	// list, which is the entry a removal moves backwards.
	for _, key := range []string{"a", "b", "c"} {
		s.Record(key, held[key])
	}

	onExpire := func(key string) bool {
		t.Errorf("the sweeper offered %q at %d, before any deadline had passed", key, now)
		return false
	}

	// One complete pass, so that what is published afterwards comes from the
	// pass this test disturbs rather than from the deadlines Record folded in.
	s.Step(now, 8, onExpire)

	// A partial pass that walks past the slot "c" is about to be moved into.
	s.Step(now, 2, onExpire)

	s.Forget("a")
	delete(held, "a")

	// The cursor is already at the end of the shortened list, so a single entry
	// of budget is enough to finish the pass and publish the bound it
	// established. A larger budget would run a whole further pass in the same
	// step and republish a corrected bound, hiding what the disturbed pass
	// concluded.
	_, next := s.Step(now, 1, onExpire)

	if next == 0 {
		t.Fatalf("the sweeper reports no next deadline while holding %d", len(held))
	}
	for key, deadline := range held {
		if next > deadline {
			t.Errorf("the sweeper reports next %d, after the deadline %d it still holds for %q: a caller sleeping until then sleeps through it",
				next, deadline, key)
		}
	}
}
