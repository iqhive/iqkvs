package expire_test

import (
	"math"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/memory/internal/expire"
)

// msNanos is the unit the test programs are written in. Deadlines are
// nanoseconds since the epoch, and a program expressed in nanoseconds would be
// unreadable.
const msNanos = int64(time.Millisecond)

// baseNanos is a plausible wall-clock reading rather than zero, because a
// sweeper that quietly assumed the clock starts near zero would pass every test
// written against zero and fail on the first real store.
const baseNanos = int64(1_700_000_000) * int64(time.Second)

// eras are the clock readings every program is played from.
//
// A deadline is a clock reading plus a time to live, so where the clock is set
// decides what a sweeper is filed, and the store's clock is a public option
// that takes any instant. Every program here used to be played from baseNanos
// alone, which is the one era in which reading the sign of a deadline as the
// sentinel that means "no deadline" costs nothing: three of the four strategies
// dropped every deadline they were filed from a reading before the epoch, and
// this suite passed. It is a function rather than a table because a table of
// them would be package-level state.
func eras() []struct {
	name string
	base int64
} {
	return []struct {
		name string
		base int64
	}{
		{"1900", int64(-2_208_988_800) * int64(time.Second)},
		{"a minute before the epoch", -int64(time.Minute)},
		{"the epoch", 0},
		{"the present day", baseNanos},
	}
}

type opKind uint8

const (
	opSet opKind = iota
	opSetAt
	opPersist
	opDelete
	opAdvance
	opStep
)

// op is one instruction of a program that every sweeper is run against.
type op struct {
	key    string
	delta  int64
	kind   opKind
	budget int
}

func set(key string, ttl int64) op { return op{kind: opSet, key: key, delta: ttl} }

// setAt files an absolute deadline rather than one relative to the clock, which
// is the only way to name the ends of the range: a program played from several
// eras cannot reach them with a time to live, since the sum would depend on
// which era it was played from.
func setAt(key string, deadline int64) op {
	return op{kind: opSetAt, key: key, delta: deadline}
}
func persist(key string) op { return op{kind: opPersist, key: key} }
func remove(key string) op  { return op{kind: opDelete, key: key} }
func advance(by int64) op   { return op{kind: opAdvance, delta: by} }
func step(budget int) op    { return op{kind: opStep, budget: budget} }

// harness is one sweeper together with the table it is sweeping.
//
// Each sweeper gets its own table because the tables legitimately diverge: a
// key the heap has already reclaimed may still be sitting in the lazy
// sweeper's table. What may not diverge is which keys those tables report as
// live, which is what the differential check compares.
type harness struct {
	tb testing.TB
	sw expire.Sweeper
	// era names the clock reading the program is being played from, so that a
	// failure says which of them it was: the same program passes from one era
	// and fails from another, which is the whole reason they are swept.
	era  string
	live map[string]int64
}

func newHarness(tb testing.TB, era string, sw expire.Sweeper) *harness {
	return &harness{tb: tb, era: era, sw: sw, live: make(map[string]int64)}
}

func (h *harness) apply(o op, now int64) {
	switch o.kind {
	case opSet:
		deadline := now + o.delta
		h.live[o.key] = deadline
		h.sw.Record(o.key, deadline)
	case opSetAt:
		h.live[o.key] = o.delta
		h.sw.Record(o.key, o.delta)
	case opPersist:
		h.live[o.key] = 0
		h.sw.Forget(o.key)
	case opDelete:
		delete(h.live, o.key)
		h.sw.Forget(o.key)
	case opAdvance:
		// The clock is the runner's, not the harness's.
	case opStep:
		h.step(now, o.budget)
	}
}

// step runs one sweep and checks the two promises a sweeper makes about it:
// that it reclaims only what has actually expired, and that the wake-up time it
// reports is not after a deadline it is still holding.
func (h *harness) step(now int64, budget int) {
	reclaimed, next := h.sw.Step(now, budget, func(key string) bool {
		deadline, ok := h.live[key]
		if !ok {
			return false
		}
		if deadline == 0 || now < deadline {
			h.tb.Errorf("from %s, %s reclaimed %q at %d, whose deadline is %d",
				h.era, h.sw.Name(), key, now, deadline)
			return false
		}
		delete(h.live, key)
		return true
	})

	if reclaimed > budget {
		h.tb.Errorf("from %s, %s reclaimed %d keys on a budget of %d", h.era, h.sw.Name(), reclaimed, budget)
	}
	h.checkNext(next)
}

// checkNext holds a sweeper to the contract that a caller can sleep until next
// without missing an expiry.
func (h *harness) checkNext(next int64) {
	held := int64(0)
	for _, deadline := range h.live {
		// Zero is the only value that is not a deadline. This asked for a
		// positive one, which is the same mistake the strategies had: from a
		// clock set before the epoch every deadline in the program below is
		// negative, so this loop found none, and the whole check passed
		// vacuously on exactly the era the strategies were dropping.
		if deadline != 0 {
			held = earliest(held, deadline)
		}
	}
	switch {
	case next == 0 && held != 0 && knowsDeadlines(h.sw):
		h.tb.Errorf("from %s, %s reports no next deadline while holding one at %d", h.era, h.sw.Name(), held)
	case next != 0 && held == 0:
		h.tb.Errorf("from %s, %s reports next %d while holding no deadline at all: a caller reads zero as no timer needed, so this arms one for a key that is gone",
			h.era, h.sw.Name(), next)
	case next != 0 && held != 0 && next > held:
		h.tb.Errorf("from %s, %s reports next %d, later than the deadline %d it holds: a caller sleeping until then misses it",
			h.era, h.sw.Name(), next, held)
	}
}

// knowsDeadlines reports whether a sweeper is expected to answer the next
// question at all. The lazy sweeper deliberately does not: it remembers nothing,
// so it has nothing to report and no timer for the caller to set.
func knowsDeadlines(sw expire.Sweeper) bool { return sw.Name() != expire.NewLazy().Name() }

func earliest(a, b int64) int64 {
	if a == 0 {
		return b
	}
	if b == 0 {
		return a
	}
	return min(a, b)
}

// liveKeys is the set the differential check compares: the keys a reader would
// still find, which is every key present that has not passed its deadline.
func (h *harness) liveKeys(now int64) []string {
	keys := make([]string, 0, len(h.live))
	for k, deadline := range h.live {
		if deadline == 0 || now < deadline {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	return keys
}

// runProgram plays one program against every sweeper and compares them after
// every instruction.
//
// The comparison is deliberately narrow. The four strategies do not agree, and
// are not expected to agree, on WHEN a key's memory is reclaimed: the heap frees
// it on the first step after its deadline, the wheel up to a tick later, the
// incremental sweeper whenever its bounded walk happens to reach it, and the
// lazy sweeper never. They must agree on which keys are LIVE, because that is
// the part a reader can see, and a strategy that got it wrong would be handing
// out expired data or hiding data that had not expired.
func runProgram(tb testing.TB, ops []op) {
	tb.Helper()

	for _, era := range eras() {
		runProgramFrom(tb, era.name, era.base, ops)
	}
}

// runProgramFrom plays one program from one clock reading.
func runProgramFrom(tb testing.TB, era string, base int64, ops []op) {
	tb.Helper()

	sweepers := expire.NewAll()
	harnesses := make([]*harness, len(sweepers))
	for i, sw := range sweepers {
		harnesses[i] = newHarness(tb, era, sw)
	}

	now := base
	for i, o := range ops {
		if o.kind == opAdvance {
			// The clock only ever moves forwards, as a real one does; a sweeper
			// is entitled to assume that and would be within its rights to
			// misbehave otherwise.
			now += max(o.delta, 0)
		}
		for _, h := range harnesses {
			h.apply(o, now)
		}

		want := harnesses[0].liveKeys(now)
		for _, h := range harnesses[1:] {
			if got := h.liveKeys(now); !slices.Equal(want, got) {
				tb.Fatalf("from %s, after instruction %d at %d, %s says %v is live but %s says %v",
					era, i, now, harnesses[0].sw.Name(), want, h.sw.Name(), got)
			}
		}
	}
}

// The differential test. See runProgram for what agreement means and what it
// deliberately does not mean.
func TestSweepersAgreeOnWhichKeysAreLive(t *testing.T) {
	t.Parallel()

	churn := func() []op {
		// Enough rewrites of one key to bury the heap in tombstones and force
		// its compaction rule to fire, which is the path that a heap with lazy
		// deletion gets wrong if the rule is written carelessly.
		ops := make([]op, 0, 300)
		for i := range 128 {
			ops = append(ops, set("hot", int64(i%16+1)*10*msNanos))
			if i%8 == 0 {
				ops = append(ops, advance(msNanos), step(2))
			}
		}
		return append(ops, advance(5000*msNanos), step(64), step(64))
	}

	spread := func() []op {
		// Deadlines spread across several of the wheel's levels, so that a step
		// has to cascade rather than just drain the bottom.
		ops := make([]op, 0, 128)
		for i := range 64 {
			ops = append(ops, set("k"+strconv.Itoa(i), int64(i+1)*7*msNanos))
		}
		for range 24 {
			ops = append(ops, advance(37*msNanos), step(3))
		}
		return ops
	}

	cases := []struct {
		name string
		ops  []op
	}{
		{
			name: "nothing at all",
			ops:  []op{step(8), advance(1000 * msNanos), step(8)},
		},
		{
			name: "one key expires",
			ops: []op{
				set("a", 50*msNanos), step(4),
				advance(49 * msNanos), step(4),
				advance(2 * msNanos), step(4), step(4),
			},
		},
		{
			name: "deadline pushed out before it fires",
			ops: []op{
				set("a", 20*msNanos),
				advance(10 * msNanos), step(4),
				set("a", 500*msNanos),
				advance(20 * msNanos), step(4), step(4),
				advance(600 * msNanos), step(4),
			},
		},
		{
			name: "deadline pulled in",
			ops: []op{
				set("a", 10*time.Second.Milliseconds()*msNanos),
				step(4),
				set("a", 5*msNanos),
				advance(6 * msNanos), step(4),
			},
		},
		{
			name: "removed before it fires",
			ops: []op{
				set("a", 20*msNanos), set("b", 20*msNanos),
				remove("a"),
				advance(25 * msNanos), step(8),
			},
		},
		{
			name: "made persistent before it fires",
			ops: []op{
				set("a", 20*msNanos),
				persist("a"),
				advance(25 * msNanos), step(8), step(8),
			},
		},
		{
			name: "already expired when recorded",
			ops: []op{
				set("a", 0), set("b", -5*msNanos),
				step(8), step(8),
			},
		},
		{
			name: "recorded before the first step ever runs",
			ops: []op{
				set("a", 5*msNanos), set("b", 5000*msNanos),
				advance(6 * msNanos),
				step(8), step(8),
			},
		},
		{
			name: "a budget of zero reclaims nothing",
			ops: []op{
				set("a", 5*msNanos),
				advance(10 * msNanos),
				step(0), step(0), step(4),
			},
		},
		{
			// The ends of the range, which no time to live can reach from
			// every era and which the front end's own arithmetic can land on:
			// a deadline is a clock reading plus a duration and the sum is
			// held at the top rather than wrapped through it. The bottom one
			// is a nanosecond above the smallest instant there is, because the
			// front end reserves that instant for asking a table what it is
			// physically holding and no entry in a store carries it.
			name: "deadlines at the ends of the range",
			ops: []op{
				setAt("bottom", math.MinInt64+1),
				setAt("top", math.MaxInt64),
				set("ordinary", 10*msNanos),
				// The bottom one is due at every reading there is, and the top
				// one at none, so a step takes exactly one of the three.
				step(8),
				advance(11 * msNanos), step(8), step(8),
			},
		},
		{
			name: "beyond the wheel's horizon",
			ops: []op{
				// Twenty days is past the twelve-day horizon, so the entry is
				// parked and reconsidered rather than addressed directly.
				set("far", 20*24*time.Hour.Milliseconds()*msNanos),
				set("near", 1000*msNanos),
				advance(2000 * msNanos), step(8),
				advance(21 * 24 * time.Hour.Milliseconds() * msNanos), step(8), step(8),
			},
		},
		{
			name: "clock jumps a whole revolution at a time",
			ops: []op{
				set("a", 100*msNanos), set("b", 60000*msNanos),
				advance(int64(time.Hour)), step(8),
				advance(int64(time.Hour)), step(8),
			},
		},
		{name: "rewrite churn", ops: churn()},
		{name: "deadlines spread across levels", ops: spread()},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			runProgram(t, tc.ops)
		})
	}
}

// The strategies differ in when they reclaim, and this pins the difference the
// differential test refuses to look at: given enough steps and budget, three of
// them free the memory and the fourth, by design, frees none of it.
//
// Which of the two a strategy does must not depend on where the clock is set,
// and it did. Played from a reading before the epoch, the three that reclaim
// left every one of these keys behind, because each had dropped every deadline
// as it was filed rather than reclaiming late: the memory was not freed on the
// next step or the one after, it was never going to be freed at all.
func TestOnlyLazyLeavesExpiredKeysBehind(t *testing.T) {
	t.Parallel()

	const keys = 200

	for _, sw := range expire.NewAll() {
		t.Run(sw.Name(), func(t *testing.T) {
			t.Parallel()

			for _, era := range eras() {
				t.Run(era.name, func(t *testing.T) {
					sw, _ := expire.New(sw.Name())
					h := newHarness(t, era.name, sw)
					now := era.base
					for i := range keys {
						key := "k" + strconv.Itoa(i)
						deadline := now + int64(i+1)*msNanos
						h.live[key] = deadline
						sw.Record(key, deadline)
					}
					now += 500 * msNanos
					for range 40 {
						h.step(now, 32)
					}

					held := len(h.live)
					if knowsDeadlines(sw) {
						if held != 0 {
							t.Errorf("from %s, %s left %d expired keys unreclaimed after forty generous steps",
								era.name, sw.Name(), held)
						}
						if _, next := sw.Step(now, 32, func(string) bool { return false }); next != 0 {
							t.Errorf("from %s, %s still reports a next deadline of %d with nothing left to expire",
								era.name, sw.Name(), next)
						}
						return
					}
					if held != keys {
						t.Errorf("from %s, the lazy sweeper reclaimed %d keys; it is meant to reclaim none",
							era.name, keys-held)
					}
				})
			}
		})
	}
}

// Reset exists so that a cleared table does not leave the sweeper holding
// deadlines for keys that no longer exist, which would show up as a sweeper
// that keeps waking to reclaim nothing.
func TestResetForgetsEverything(t *testing.T) {
	t.Parallel()

	for _, sw := range expire.NewAll() {
		t.Run(sw.Name(), func(t *testing.T) {
			t.Parallel()

			now := baseNanos
			for i := range 50 {
				sw.Record("k"+strconv.Itoa(i), now+int64(i+1)*msNanos)
			}
			sw.Reset()

			reclaimed, next := sw.Step(now+time.Minute.Nanoseconds(), 100, func(key string) bool {
				t.Errorf("%s offered %q after a reset", sw.Name(), key)
				return false
			})
			if reclaimed != 0 {
				t.Errorf("%s reclaimed %d keys after a reset", sw.Name(), reclaimed)
			}
			if next != 0 {
				t.Errorf("%s reports next %d after a reset", sw.Name(), next)
			}
		})
	}
}
