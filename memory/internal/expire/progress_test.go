package expire_test

import (
	"maps"
	"strconv"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/memory/internal/expire"
)

// drive runs the loop a caller of a sweeper actually writes: sleep until the
// moment the sweeper names, step, sleep on the moment it hands back. Nothing in
// it chooses a clock reading of its own, because a clock reading chosen by the
// test is the correction a sweeper that names an unactionable moment failed to
// make.
//
// It holds every step to two properties the loop needs.
//
// A step either offers a key or hands back a moment strictly later than the one
// it was called at. Anything else is a step that told the caller to sleep until
// a moment and then refused to act on it, and the caller, following the only
// instruction it has, comes straight back with the same clock reading and is
// told the same thing again: a livelock under a mock clock, and a tight loop
// taking the shard lock for nothing under a real one.
//
// And keys arrive in deadline order, which is how a budget is spent on the keys
// that have been expired longest rather than on whichever ones a list happened
// to be holding at the front. It is also the outward sign of the pending list
// being ordered, and therefore of a step settling against a single entry rather
// than walking a backlog it cannot act on. None of these programs records a
// deadline while the loop is running, so nothing can arrive out of order for an
// honest reason.
//
// The cap on steps is what catches a wheel that crawls rather than one that is
// stuck. It is far above what any of these programs needs.
func drive(t *testing.T, w *expire.Wheel, now int64, budget, maxSteps int, deadlines map[string]int64, offer func(key string, now int64)) (steps int) {
	t.Helper()

	last := int64(0)
	for steps = 1; steps <= maxSteps; steps++ {
		offered := 0
		_, next := w.Step(now, budget, func(key string) bool {
			offered++
			if deadline, ok := deadlines[key]; ok && deadline < last {
				t.Fatalf("step %d at %d offered %q, due at %d, after a key due at %d: the wheel is not reclaiming in deadline order, so its budget goes on whichever keys it happened to look at first",
					steps, now, key, deadline, last)
			} else if ok {
				last = deadline
			}
			offer(key, now)
			return true
		})
		if next == 0 {
			return steps
		}
		if offered == 0 && next <= now {
			t.Fatalf("step %d at %d offered nothing and named %d, a moment no later than the one it was called at: the caller sleeps until it, steps, and is told the same thing again",
				steps, now, next)
		}
		now = max(now, next)
	}
	t.Fatalf("%d steps driven by nothing but the moments the wheel named did not drain it, the clock stuck at %d", maxSteps, now)
	return steps
}

// The property a caller depends on, over the two things that used to break it.
//
// The first is a bucket bound that a removal never raises. A key that set the
// bound and was then forgotten or given a later deadline leaves the bound
// naming its old deadline. That is answerable in the wheel's own slots, because
// the hand arriving at that moment gathers the slot and recomputes the answer
// from the entries really in it, and the caller is moved on at the cost of one
// wasted wake-up.
//
// The second is the pending list, which no advance ever gathers. Deadlines are
// filed under the tick that contains them, so an entry joins that list when its
// tick begins and not when its deadline passes, and the list holds up to a
// tick's worth of deadlines that have not arrived. Every one of those is a key
// whose drain raises the earliest deadline the list holds, and with the bound
// only ever falling the wheel went on naming a moment it had already acted on.
// A caller following it never got past that moment again.
func TestWheelActsAtEveryMomentItNames(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		resolution time.Duration
		build      func(w *expire.Wheel) map[string]int64
	}{
		{
			// Several deadlines inside one tick, so the pending list holds
			// entries that are not due while it holds the answer to next.
			name:       "deadlines sharing a tick",
			resolution: 10 * time.Millisecond,
			build: func(w *expire.Wheel) map[string]int64 {
				held := map[string]int64{}
				for i, off := range []int64{1, 9, 3, 7, 5} {
					key := "t" + strconv.Itoa(i)
					held[key] = baseNanos + off*msNanos
					w.Record(key, held[key])
				}
				return held
			},
		},
		{
			// The bound of a bucket set by a key that then goes away, which is
			// the removal no bound is raised for.
			name:       "the key that set a bound is forgotten",
			resolution: time.Millisecond,
			build: func(w *expire.Wheel) map[string]int64 {
				held := map[string]int64{}
				// Two keys in the same slot of the same level, so that removing
				// the earlier one leaves the bucket occupied and its bound
				// pointing at a deadline the wheel no longer holds.
				w.Record("gone", baseNanos+40*msNanos)
				held["stays"] = baseNanos + 40*msNanos + 900_000
				w.Record("stays", held["stays"])
				w.Forget("gone")
				return held
			},
		},
		{
			// The same removal by another route: a deadline pushed out leaves
			// the bound of the bucket it came from naming the old one.
			name:       "the key that set a bound is superseded",
			resolution: time.Millisecond,
			build: func(w *expire.Wheel) map[string]int64 {
				held := map[string]int64{}
				w.Record("moves", baseNanos+40*msNanos)
				held["stays"] = baseNanos + 40*msNanos + 900_000
				w.Record("stays", held["stays"])
				held["moves"] = baseNanos + 9000*msNanos
				w.Record("moves", held["moves"])
				return held
			},
		},
		{
			// Deadlines across every level of the wheel and one past its
			// horizon, mixed with sub-tick neighbours and removals, so that
			// cascades, parking and the pending list are all in play at once.
			name:       "every level, the horizon, and removals",
			resolution: time.Millisecond,
			build: func(w *expire.Wheel) map[string]int64 {
				held := map[string]int64{}
				offsets := []int64{1, 2, 3, 40, 900, 4000, 90000, 3000000}
				for i, off := range offsets {

					count := 3
					for j := 0; j < count; j++ {

						key := "k" + strconv.Itoa(i) + "-" + strconv.Itoa(j)
						held[key] = baseNanos + off*msNanos + int64(j)*97_000
						w.Record(key, held[key])

					}

				}
				w.Record("far", baseNanos+20*24*int64(time.Hour))
				w.Forget("far")
				for i := range offsets {
					w.Forget("k" + strconv.Itoa(i) + "-0")
					delete(held, "k"+strconv.Itoa(i)+"-0")
				}
				return held
			},
		},
	}

	for _, tc := range cases {
		tc := tc
		{
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				w := expire.NewWheel(expire.WheelConfig{Resolution: tc.resolution})
				// One step with no budget before anything is recorded, so that the
				// hand is set and a deadline is filed in the slot its tick calls
				// for. Recording into a wheel that has not been told the time puts
				// everything in the pending list instead, which is a different
				// structure with a different bound and would leave the buckets
				// these cases are about empty.
				if _, next := w.Step(baseNanos, 0, func(key string) bool {
					t.Errorf("a step with no budget offered %q", key)
					return false
				}); next != 0 {
					t.Fatalf("an empty wheel named %d", next)
				}
				held := tc.build(w)
				want := len(held)

				// A budget well below the number of keys, so that draining takes
				// several steps and the wheel cannot finish by luck on the first.
				// A copy, since the offer callback empties held.
				deadlines := maps.Clone(held)
				steps := drive(t, w, baseNanos, 2, 512, deadlines, func(key string, now int64) {
					deadline, ok := held[key]
					if !ok {
						t.Errorf("the wheel offered %q, which it does not hold", key)
						return
					}
					if now < deadline {
						t.Errorf("the wheel offered %q at %d, before its deadline %d", key, now, deadline)
					}
					delete(held, key)
				})
				if len(held) != 0 {
					t.Fatalf("the wheel stopped naming moments with %d of %d keys unreclaimed", len(held), want)
				}
				t.Logf("%d keys drained in %d steps at a budget of 2", want, steps)
			})
		}
	}
}

// The caller-visible shape of an unbounded step.
//
// A tick's worth of deadlines that have not arrived is what floor rounding puts
// in the pending list, and the wheel names each of them in turn. When the list
// was unordered, naming the earliest and finding the entries that had reached
// their deadlines both meant walking all of it, so the loop below cost the
// square of the number of keys and, because a drain could not raise the bound,
// never terminated at all.
//
// The step count is the part a caller can see. One step per key plus the first
// one is what an ordered list gives; the cap here is four times that, which no
// implementation that walks the list on every step can reach.
func TestWheelDrainsASubTickBacklogInOneStepAKey(t *testing.T) {
	t.Parallel()

	const keys = 2000
	w := expire.NewWheel(expire.WheelConfig{Resolution: time.Millisecond})
	held := make(map[string]int64, keys)

	count2 := keys
	for i := 0;
	// All inside one tick and all distinct, so the wheel is asked for a
	// different moment every time and cannot serve two keys from one. They
	// are recorded in an order unrelated to their deadlines, so a wheel
	// that hands them back in the order they arrived is not mistaken for
	// one that hands them back in the order they are due.
	i < count2; i++ {

		key := "k" + strconv.Itoa(i)
		held[key] = baseNanos + int64((i*7919)%keys) + 1
		w.Record(key, held[key])

	}

	deadlines := maps.Clone(held)

	steps := drive(t, w, baseNanos, 8, 4*keys, deadlines, func(key string, now int64) {
		deadline, ok := held[key]
		if !ok {
			t.Errorf("the wheel offered %q, which it does not hold", key)
			return
		}
		if now < deadline {
			t.Errorf("the wheel offered %q at %d, before its deadline %d", key, now, deadline)
		}
		delete(held, key)
	})
	if len(held) != 0 {
		t.Fatalf("the wheel stopped naming moments with %d of %d keys unreclaimed", len(held), keys)
	}
	t.Logf("%d sub-tick deadlines drained in %d steps at a budget of 8", keys, steps)
}

// A budget is a promise about which keys get reclaimed as well as how many.
// When more keys are due than the budget covers, the ones spent on are the ones
// due longest, because those are the ones whose memory has been held for
// nothing the longest and because the caller comes back for the rest.
//
// It is also the outward sign that the pending list is ordered, which is what
// the wheel's other two promises rest on: that a step which can reclaim nothing
// settles the whole list against one entry rather than walking a backlog it
// cannot act on, and that the moment it names is raised when the key that set
// it is drained. A list walked from the front offers whatever happens to be
// there, and the walk is the cost the budget was supposed to bound.
//
// The deadlines are recorded in an order unrelated to when they are due and are
// all inside one tick, so ordering by arrival, by tick or by position in the
// structure all give a different answer from ordering by deadline.
func TestWheelSpendsItsBudgetOnTheOldestDeadlines(t *testing.T) {
	t.Parallel()

	const keys = 64
	w := expire.NewWheel(expire.WheelConfig{Resolution: time.Millisecond})
	if _, next := w.Step(baseNanos, 0, func(key string) bool {
		t.Errorf("a step with no budget offered %q", key)
		return false
	}); next != 0 {
		t.Fatalf("an empty wheel named %d", next)
	}

	held := make(map[string]int64, keys)

	count3 := keys
	for i := 0; i < count3; i++ {

		key := "k" + strconv.Itoa(i)
		held[key] = baseNanos + int64((i*29)%keys) + 1
		w.Record(key, held[key])

	}

	// Well past every deadline, so all of them are due at once and the budget
	// has to choose between them.
	now := baseNanos + int64(time.Second)
	offers := make([]int64, 0, keys)

	for remaining := keys; remaining > 0; remaining-- {

		if _, next := w.Step(now, 5, func(key string) bool {
			deadline, ok := held[key]
			if !ok {
				t.Fatalf("the wheel offered %q, which it does not hold", key)
			}
			offers = append(offers, deadline)
			delete(held, key)
			return true
		}); next == 0 {
			break
		}

	}

	if len(held) != 0 {
		t.Fatalf("%d of %d keys were never offered", len(held), keys)
	}
	for i := 1; i < len(offers); i++ {
		if offers[i] < offers[i-1] {
			t.Fatalf("offer %d was due at %d, after offer %d due at %d: the wheel spent its budget on a key that had been expired for less time than one it left behind",
				i, offers[i], i-1, offers[i-1])
		}
	}
}
