package expire

import (
	"math/rand"
	"strconv"
	"testing"
	"time"
)

// checkWheel holds the wheel to the invariants the pending list's two promises
// rest on, plus the index every removal goes through.
func checkWheel(t *testing.T, w *Wheel, stage string) {
	t.Helper()

	b := &w.buckets[wheelPending]
	for i, e := range b.entries {
		if i > 0 {
			if parent := b.entries[(i-1)/2]; parent.deadline > e.deadline {
				t.Fatalf("%s: pending entry %d has deadline %d under a parent of %d, so the root is not the earliest deadline in the list",
					stage, i, e.deadline, parent.deadline)
			}
		}
		if pos, ok := w.index[e.key]; !ok || pos != (wheelPos{bucket: wheelPending, slot: i}) {
			t.Fatalf("%s: pending entry %d is %q but the index puts that key at %+v (present %v), so Forget would remove the wrong entry",
				stage, i, e.key, pos, ok)
		}
	}

	want := int64(0)
	if len(b.entries) > 0 {
		want = b.entries[0].deadline
	}
	if b.earliest != want {
		t.Fatalf("%s: the pending list bounds itself at %d while its earliest deadline is %d",
			stage, b.earliest, want)
	}

	held := 0
	for i := range w.buckets {
		held += len(w.buckets[i].entries)
	}
	if held != len(w.index) {
		t.Fatalf("%s: the buckets hold %d entries and the index holds %d", stage, held, len(w.index))
	}
}

// Forget and drain can move the earliest deadline forward. Checking the
// heap and the key index together catches stale bounds and entries left
// at the wrong position after a sift.
func TestWheelPendingListIsOrdered(t *testing.T) {
	t.Parallel()

	// Deterministic, so a failure is reproducible without a seed to carry
	// around, and adversarial: the keyspace is small enough that rewriting a
	// key that is already waiting, forgetting one twice and draining one that
	// was rewritten a moment ago all happen by accident rather than by
	// contrivance.
	rng := rand.New(rand.NewSource(int64(0x5eed)))
	w := NewWheel(WheelConfig{Resolution: time.Millisecond})
	now := baseNanosInternal

	count := 20000
	for i := 0; i <

		// Sub-tick deadlines keep entries pending while keys are replaced and forgotten.
		count; i++ {

		switch rng.Intn(10) {
		case 0, 1, 2, 3, 4:

			key := "k" + strconv.Itoa(rng.Intn(64))
			w.Record(key, now+int64(rng.Intn(2_000_000))+1)
		case 5:
			w.Record("k"+strconv.Itoa(rng.Intn(64)), now+int64(rng.Intn(90))*int64(time.Millisecond)+1)
		case 6:
			w.Forget("k" + strconv.Itoa(rng.Intn(64)))
		case 7:
			now += int64(rng.Intn(300_000))
		case 8:
			now += int64(rng.Intn(40)) * int64(time.Millisecond)
		case 9:
			w.Step(now, rng.Intn(4), func(string) bool { return true })
		}
		checkWheel(t, w, "operation "+strconv.Itoa(i))

	}

	// Drain the rest, so the emptying path is covered too.
	now += int64(time.Hour)

	for remaining := 200; remaining > 0; remaining-- {

		if _, next := w.Step(now, 8, func(string) bool { return true }); next == 0 {
			break
		}
		checkWheel(t, w, "draining")

	}

	checkWheel(t, w, "drained")
	if len(w.index) != 0 {
		t.Fatalf("the wheel still holds %d keys an hour after the last deadline", len(w.index))
	}
}

// baseNanosInternal is the same plausible wall-clock reading the black-box
// tests use, repeated here because they are in the other package.
const baseNanosInternal = int64(1_700_000_000) * int64(time.Second)

// When every deadline is in the future, the heap root alone determines
// whether Step has work to do. Vary the backlog to expose a linear scan.
func BenchmarkWheelStepAgainstASubTickBacklog(b *testing.B) {
	for _, backlog := range []int{16, 1024, 65536} {
		backlog := backlog
		{
			b.Run(strconv.Itoa(backlog), func(b *testing.B) {
				w := NewWheel(WheelConfig{Resolution: time.Millisecond})
				now := baseNanosInternal
				w.Step(now, 0, func(string) bool { return false })

				count2 := backlog
				for i := 0;
				// Inside the current tick and so in the pending list, but not
				// yet due at the clock reading every step below is given.
				i < count2; i++ {

					w.Record("k"+strconv.Itoa(i), now+int64(i)+1000)

				}

				b.ReportAllocs()
				b.ResetTimer()

				for remaining2 := b.N; remaining2 > 0; remaining2-- {

					w.Step(now, 8, func(string) bool { return false })

				}

			})
		}
	}
}

// stepCost takes the minimum of repeated samples to reduce the effect
// of scheduling delays on a short operation.
func stepCost(tb testing.TB, backlog int) time.Duration {
	tb.Helper()

	w := NewWheel(WheelConfig{Resolution: time.Millisecond})
	now := baseNanosInternal
	w.Step(now, 0, func(string) bool { return false })

	count3 := backlog
	for i := 0;
	// Inside the current tick, so filed in the pending list, but not yet
	// due at the clock reading every step below is given.
	i < count3; i++ {

		w.Record("k"+strconv.Itoa(i), now+int64(i)+1_000)

	}

	best := time.Duration(1) << 62

	for remaining3 := 200; remaining3 > 0; remaining3-- {

		start := time.Now()

		for remaining4 := 50; remaining4 > 0; remaining4-- {

			w.Step(now, 8, func(key string) bool {
				tb.Fatalf("the wheel offered %q, which is not due", key)
				return false
			})

		}

		best = min(best, time.Since(start)/50)

	}

	return best
}

// A scan could return the right keys while examining every pending entry.
// Compare two backlog sizes at the same clock reading and reclamation budget
// to detect that cost without depending on an absolute timing threshold.
func TestWheelStepCostsItsBudgetAndNotItsBacklog(t *testing.T) {
	t.Parallel()

	// Allow for timing variation while keeping the limit well below the backlog ratio.
	const ratioLimit = 32

	small := stepCost(t, 16)
	large := stepCost(t, 65536)
	if ratio := float64(large) / float64(small); ratio > ratioLimit {
		t.Errorf("a step over 65536 not-yet-due deadlines takes %v against %v over 16, which is %.0f times as long: the step is walking the backlog rather than settling it against the earliest deadline in it",
			large, small, ratio)
	}
}
