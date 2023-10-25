package memstats_test

import (
	"math"
	"math/rand"
	"sync"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/memstats"
)

// modes returns the three implementations behind the interface. It is a
// function rather than a table because a package-level table is mutable state
// that nobody intends to mutate, which is the kind nobody notices being
// mutated.
func modes() []memstats.Counters {
	return []memstats.Counters{
		memstats.NewOff(),
		memstats.NewExact(memstats.Config{}),
		memstats.NewSampled(memstats.Config{}),
	}
}

// Exact is the mode a caller picks when the number has to be right, so "right"
// has to survive the only situation where counting is hard: many goroutines
// counting at once. A lost increment here would be invisible in production and
// would show up as a hit ratio that drifts down under load, which is exactly
// when someone is looking at it.
func TestExactIsExactUnderConcurrency(t *testing.T) {
	t.Parallel()

	const (
		goroutines = 16
		perOp      = 5000
	)

	c := memstats.NewExact(memstats.Config{})

	var wg sync.WaitGroup
	wg.Add(goroutines)

	for remaining := goroutines; remaining > 0; remaining-- {

		go func() {
			defer wg.Done()

			for remaining2 := perOp; remaining2 > 0; remaining2-- {

				c.Hit()
				c.Miss()
				c.Write()
				c.Delete()
				c.Expire()
				c.Evict()

			}

		}()

	}

	wg.Wait()

	var got iqkvs.Stats
	c.Snapshot(&got)

	const want = uint64(goroutines * perOp)
	for _, f := range []struct {
		name string
		got  uint64
	}{
		{"Hits", got.Hits},
		{"Misses", got.Misses},
		{"Sets", got.Sets},
		{"Deletes", got.Deletes},
		{"Expired", got.Expired},
		{"Evicted", got.Evicted},
	} {
		if f.got != want {
			t.Errorf("%s = %d, want exactly %d", f.name, f.got, want)
		}
	}
	if got.Gets != 2*want {
		t.Errorf("Gets = %d, want %d, the hits and the misses", got.Gets, 2*want)
	}
	if !got.ReadAccounting {
		t.Error("ReadAccounting is false, so a caller would read these exact figures as unknown")
	}
	if got.Sampled {
		t.Error("Sampled is true, which would tell a caller these exact figures are estimates")
	}
}

// Sampled trades accuracy for the read path, and the trade is only acceptable
// if the error is the error the sampling factor predicts. The tolerance below
// is derived, not tuned: counting one operation in f and multiplying back gives
// an unbiased estimate whose relative standard deviation is sqrt((f-1)/n), so
// five of those is a bound the estimator will breach about once in three
// million runs. The seed is fixed, so the run is reproducible and a failure
// means the estimator changed rather than that the dice did.
func TestSampledIsWithinItsDerivedTolerance(t *testing.T) {
	t.Parallel()

	const n = 1 << 22

	// A seeded generator is not safe to share, which is why this test drives
	// the counters from one goroutine. Concurrency is Exact's property to
	// prove; this test is about the estimator.
	src := rand.New(rand.NewSource(int64(0x5eed_1eaf)))
	c := memstats.NewSampled(memstats.Config{Random: src.Uint64})

	for remaining3 := n; remaining3 > 0; remaining3-- {

		c.Hit()

	}

	var got iqkvs.Stats
	c.Snapshot(&got)

	f := float64(c.Factor())
	relSD := math.Sqrt((f - 1) / float64(n))
	tolerance := 5 * relSD
	relErr := math.Abs(float64(got.Hits)-float64(n)) / float64(n)
	if relErr > tolerance {
		t.Errorf("Hits = %d after %d hits, a relative error of %.4f, above the %.4f that one-in-%.0f sampling allows",
			got.Hits, n, relErr, tolerance, f)
	}
	if !got.Sampled {
		t.Error("Sampled is false, so a caller would take these estimates for counts")
	}
	if !got.ReadAccounting {
		t.Error("ReadAccounting is false, so a caller would take these estimates for unknown")
	}

	// The tolerance is only meaningful if it is small enough to be worth
	// having; a mode whose numbers could be out by a fifth would not answer the
	// question a hit ratio is asked.
	if tolerance > 0.05 {
		t.Errorf("the derived tolerance is %.4f: %d operations is not enough to say anything at one in %.0f",
			tolerance, n, f)
	}
}

// The write-side counters are exact in every mode that counts, because an
// operator alerts on a write count. If sampling ever leaked onto the write path
// those alerts would fire on multiples of the sampling factor.
func TestSampledCountsWritesExactly(t *testing.T) {
	t.Parallel()

	const n = 1000

	src := rand.New(rand.NewSource(int64(1)))
	c := memstats.NewSampled(memstats.Config{Random: src.Uint64})

	for remaining4 := n; remaining4 > 0; remaining4-- {

		c.Write()
		c.Delete()
		c.Expire()
		c.Evict()

	}

	var got iqkvs.Stats
	c.Snapshot(&got)
	for _, f := range []struct {
		name string
		got  uint64
	}{
		{"Sets", got.Sets},
		{"Deletes", got.Deletes},
		{"Expired", got.Expired},
		{"Evicted", got.Evicted},
	} {
		if f.got != n {
			t.Errorf("%s = %d, want exactly %d", f.name, f.got, n)
		}
	}
}

// Off has to cost nothing, in allocations as well as in instructions: a counter
// that allocated on the read path would be worse than the counting it avoids.
// The second half is the more important claim. Off leaves the read-side fields
// zero, and a zero there means unknown, which ReadAccounting is what says.
func TestOffAllocatesNothingAndLeavesReadFieldsZero(t *testing.T) {
	// Not parallel: testing.AllocsPerRun measures the whole process's
	// allocations and refuses to run beside another test for that reason.
	var c memstats.Counters = memstats.NewOff()
	var dst iqkvs.Stats

	if allocs := testing.AllocsPerRun(1000, func() {
		c.Hit()
		c.Miss()
		c.Write()
		c.Delete()
		c.Expire()
		c.Evict()
		c.Snapshot(&dst)
	}); allocs != 0 {
		t.Errorf("Off allocated %.1f times per round of operations", allocs)
	}

	var got iqkvs.Stats
	c.Snapshot(&got)
	if got != (iqkvs.Stats{}) {
		t.Errorf("Off's snapshot wrote something: %+v", got)
	}
	if got.ReadAccounting {
		t.Error("ReadAccounting is true, which would present zero hits as no hits rather than as unknown")
	}
	if ratio := got.HitRatio(); ratio != -1 {
		t.Errorf("HitRatio = %v, want -1: with nothing counted the ratio is unknown, not zero", ratio)
	}

	// A reused snapshot must not keep a claim made by another mode, or a caller
	// switching modes would trust figures nobody counted.
	stale := iqkvs.Stats{ReadAccounting: true, Sampled: true}
	c.Snapshot(&stale)
	if stale.ReadAccounting || stale.Sampled {
		t.Error("Off's snapshot left a stale claim that the read-side figures mean something")
	}
}

// A snapshot must not touch the fields a store fills in for itself, or the
// counters would silently erase the sizes and the engine's own figures.
func TestSnapshotLeavesForeignFieldsAlone(t *testing.T) {
	t.Parallel()

	for _, c := range modes() {
		dst := iqkvs.Stats{Entries: 42, KeyBytes: 7, Resizes: 3}
		c.Hit()
		c.Snapshot(&dst)
		if dst.Entries != 42 || dst.KeyBytes != 7 || dst.Resizes != 3 {
			t.Errorf("%s: the snapshot overwrote fields it does not own: %+v", c.Mode(), dst)
		}
	}
}

// The mode names go into descriptors and benchmark labels, where a changed name
// silently breaks a comparison across runs.
func TestModeNames(t *testing.T) {
	t.Parallel()

	want := []string{"off", "exact", "sampled"}
	for i, c := range modes() {
		if got := c.Mode(); got != want[i] {
			t.Errorf("Mode = %q, want %q", got, want[i])
		}
	}
}

// The read-write ratio exists so that a caller can tell whether the engine they
// chose matches the workload they have, and dividing by no writes at all must
// give zero rather than an infinity a dashboard would try to draw.
func TestObservedReadWriteRatio(t *testing.T) {
	t.Parallel()

	c := memstats.NewExact(memstats.Config{})
	var got iqkvs.Stats

	c.Hit()
	c.Snapshot(&got)
	if got.ObservedReadWriteRatio != 0 {
		t.Errorf("with no writes the ratio is %v, want 0", got.ObservedReadWriteRatio)
	}

	for remaining5 := 3; remaining5 > 0; remaining5-- {

		c.Hit()

	}

	c.Write()
	c.Snapshot(&got)
	if got.ObservedReadWriteRatio != 4 {
		t.Errorf("after four reads and one write the ratio is %v, want 4", got.ObservedReadWriteRatio)
	}
}

// Every mode is used from many goroutines at once, so every mode has to be
// race-free, not just the one whose numbers have to add up. This test exists
// for the race detector to run through.
func TestAllModesAreRaceFree(t *testing.T) {
	t.Parallel()

	for _, c := range modes() {
		c := c
		{
			var wg sync.WaitGroup
			wg.Add(8)

			for remaining6 := 8; remaining6 > 0; remaining6-- {

				go func() {
					defer wg.Done()

					for remaining7 := 1000; remaining7 > 0; remaining7-- {

						c.Hit()
						c.Miss()
						c.Write()

					}

					var dst iqkvs.Stats
					c.Snapshot(&dst)
				}()

			}

			wg.Wait()
		}
	}
}

// BenchmarkHit is the number that decides the default: what one accounted read
// costs in each mode. It is measured through the interface because that is how
// a store with a configurable mode holds its counters, and in parallel because
// the cost of a shared write only appears when more than one processor is
// making it.
func BenchmarkHit(b *testing.B) {
	for _, name := range []string{"off", "exact", "sampled"} {
		name := name
		{
			b.Run(name, func(b *testing.B) {
				c := counterNamed(name)
				b.ReportAllocs()
				b.ResetTimer()

				for remaining8 := b.N; remaining8 > 0; remaining8-- { // BenchmarkHitParallel is the same measurement with every processor counting,
					// which is where a counter on one shared line stops scaling and a striped one
					// does not.

					c.Hit()

				}

			})
		}
	}
}

func BenchmarkHitParallel(b *testing.B) {
	for _, name := range []string{"off", "exact", "sampled"} {
		name := name
		{
			b.Run(name, func(b *testing.B) {
				c := counterNamed(name)
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						c.Hit()
					}
				})
			})
		}
	}
}

// BenchmarkHitOffConcrete measures Off called on its concrete type rather than
// through the interface, which is the shape in which the call disappears
// entirely. The gap between this and BenchmarkHit/off is the price of holding
// the mode behind an interface.
func BenchmarkHitOffConcrete(b *testing.B) {
	c := memstats.NewOff()
	b.ReportAllocs()
	b.ResetTimer()

	for remaining9 := b.N; remaining9 > 0; remaining9-- {

		c.Hit()

	}

}

func counterNamed(name string) memstats.Counters {
	switch name {
	case "exact":
		return memstats.NewExact(memstats.Config{})
	case "sampled":
		return memstats.NewSampled(memstats.Config{})
	default:
		return memstats.NewOff()
	}
}
