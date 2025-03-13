package memstats_test

import (
	"math"
	"math/rand/v2"
	"strings"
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
		batchHits  = 3
		batchMiss  = 1
	)

	c := memstats.NewExact(memstats.Config{})

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for range goroutines {
		go func() {
			defer wg.Done()
			for range perOp {
				c.Hit()
				c.Miss()
				c.Batch(batchHits, batchMiss)
			}
		}()
	}
	wg.Wait()

	var got iqkvs.Stats
	c.Snapshot(&got)

	const ops = uint64(goroutines * perOp)
	for _, f := range []struct {
		name string
		got  uint64
		want uint64
	}{
		{"Hits", got.Hits, ops * (1 + batchHits)},
		{"Misses", got.Misses, ops * (1 + batchMiss)},
		{"Gets", got.Gets, ops * (2 + batchHits + batchMiss)},
		{"Batches", got.Batches, ops},
		{"BatchKeys", got.BatchKeys, ops * (batchHits + batchMiss)},
	} {
		if f.got != f.want {
			t.Errorf("%s = %d, want exactly %d", f.name, f.got, f.want)
		}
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
// is derived, not tuned: counting one read in f and multiplying back gives an
// unbiased estimate whose relative standard deviation is sqrt((f-1)/n), so
// five of those is a bound the estimator will breach about once in three
// million runs. The seed is fixed, so the run is reproducible and a failure
// means the estimator changed rather than that the dice did.
func TestSampledIsWithinItsDerivedTolerance(t *testing.T) {
	t.Parallel()

	const n = 1 << 22

	// A seeded generator is not safe to share, which is why this test drives
	// the counters from one goroutine. Concurrency is Exact's property to
	// prove; this test is about the estimator.
	src := rand.New(rand.NewPCG(0x5eed_1eaf, 0x0f1ce_babe))
	c := memstats.NewSampled(memstats.Config{Random: src.Uint64})

	for range n {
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
		t.Errorf("the derived tolerance is %.4f: %d reads is not enough to say anything at one in %.0f",
			tolerance, n, f)
	}
}

// A batch is one sampling decision, and the estimate that gives has to stay
// unbiased: a batch that is counted is counted in full, so the multiplied-back
// total of n batches of h hits is h times n to within the same derived
// tolerance as single reads, over n decisions rather than over n times h. The
// figures inside one counted batch are exact, so Hits is exactly three times
// Batches however many batches the dice selected; a mode that sampled the keys
// of a batch one by one would break that identity and be seen here.
func TestASampledBatchIsOneSamplingDecisionCountedInFull(t *testing.T) {
	t.Parallel()

	const (
		n      = 1 << 20
		hits   = 3
		misses = 1
	)

	src := rand.New(rand.NewPCG(7, 11))
	c := memstats.NewSampled(memstats.Config{Random: src.Uint64})
	for range n {
		c.Batch(hits, misses)
	}

	var got iqkvs.Stats
	c.Snapshot(&got)

	f := float64(c.Factor())
	tolerance := 5 * math.Sqrt((f-1)/float64(n))
	relErr := math.Abs(float64(got.Batches)-float64(n)) / float64(n)
	if relErr > tolerance {
		t.Errorf("Batches = %d after %d batches, a relative error of %.4f, above the %.4f that one-in-%.0f sampling allows",
			got.Batches, n, relErr, tolerance, f)
	}
	if got.Hits != hits*got.Batches || got.Misses != misses*got.Batches {
		t.Errorf("Hits = %d and Misses = %d against Batches = %d: a counted batch was not counted in full",
			got.Hits, got.Misses, got.Batches)
	}
	if got.BatchKeys != (hits+misses)*got.Batches || got.Gets != got.Hits+got.Misses {
		t.Errorf("BatchKeys = %d and Gets = %d against Batches = %d: the batch's keys were not all counted",
			got.BatchKeys, got.Gets, got.Batches)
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
		c.Batch(1, 1)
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
	if c.Note() != "" {
		t.Errorf("Off has a note, %q, and a mode that reports nothing has nothing a caller can misread", c.Note())
	}

	// A reused snapshot must not keep a claim, or a figure, made by another
	// mode, or a caller switching modes would trust figures nobody counted.
	stale := iqkvs.Stats{ReadAccounting: true, Sampled: true, Gets: 4, Hits: 3, Misses: 1, ObservedReadWriteRatio: 2}
	c.Snapshot(&stale)
	if stale != (iqkvs.Stats{}) {
		t.Errorf("Off's snapshot left a stale claim that the read-side figures mean something: %+v", stale)
	}
}

// A snapshot must not touch the fields a store fills in for itself, or the
// counters would silently erase the sizes, the write-side figures and the
// engine's own numbers. The batch counters are the one place the two meet, and
// there the store's write batches survive and the read batches are added.
func TestSnapshotLeavesTheStoreFieldsAlone(t *testing.T) {
	t.Parallel()

	for _, c := range modes() {
		dst := iqkvs.Stats{
			Entries: 42, KeyBytes: 7, Resizes: 3,
			Sets: 5, Deletes: 2, Expired: 9, Batches: 4, BatchKeys: 11,
		}
		c.Hit()
		c.Batch(2, 1)
		c.Snapshot(&dst)
		if dst.Entries != 42 || dst.KeyBytes != 7 || dst.Resizes != 3 {
			t.Errorf("%s: the snapshot overwrote fields it does not own: %+v", c.Mode(), dst)
		}
		if dst.Sets != 5 || dst.Deletes != 2 || dst.Expired != 9 {
			t.Errorf("%s: the snapshot overwrote the store's write-side figures: %+v", c.Mode(), dst)
		}
		if dst.Batches < 4 || dst.BatchKeys < 11 {
			t.Errorf("%s: the snapshot erased the store's write batches: %+v", c.Mode(), dst)
		}
		if c.Mode() == "exact" && (dst.Batches != 5 || dst.BatchKeys != 14) {
			t.Errorf("exact: the read batch was not added to the write batches: Batches = %d, BatchKeys = %d",
				dst.Batches, dst.BatchKeys)
		}
		if c.Mode() == "off" && (dst.Batches != 4 || dst.BatchKeys != 11) {
			t.Errorf("off: a mode that counts nothing changed the batch counters: Batches = %d, BatchKeys = %d",
				dst.Batches, dst.BatchKeys)
		}
	}
}

// The read-write ratio exists so that a caller can tell whether the engine they
// chose matches the workload they have. The writes are the store's count and
// the snapshot reads them from the destination, so the order [Counters.Snapshot]
// imposes is held here: a store that filled its writes in first gets a ratio,
// dividing by no writes at all gives zero rather than an infinity a dashboard
// would try to draw, and a mode that counts nothing reports no ratio however
// many writes it is handed.
func TestSnapshotTakesTheRatioAgainstTheWritesItIsHanded(t *testing.T) {
	t.Parallel()

	c := memstats.NewExact(memstats.Config{})

	var got iqkvs.Stats
	c.Hit()
	c.Snapshot(&got)
	if got.ObservedReadWriteRatio != 0 {
		t.Errorf("with no writes the ratio is %v, want 0", got.ObservedReadWriteRatio)
	}

	for range 3 {
		c.Hit()
	}
	got = iqkvs.Stats{Sets: 1}
	c.Snapshot(&got)
	if got.ObservedReadWriteRatio != 4 {
		t.Errorf("after four reads and one write the ratio is %v, want 4", got.ObservedReadWriteRatio)
	}
	got = iqkvs.Stats{Sets: 1, Deletes: 1}
	c.Snapshot(&got)
	if got.ObservedReadWriteRatio != 2 {
		t.Errorf("after four reads, one write and one delete the ratio is %v, want 2", got.ObservedReadWriteRatio)
	}

	off := iqkvs.Stats{Sets: 1, ObservedReadWriteRatio: 9}
	memstats.NewOff().Snapshot(&off)
	if off.ObservedReadWriteRatio != 0 {
		t.Errorf("a mode that counts nothing reports a ratio of %v", off.ObservedReadWriteRatio)
	}
}

// The mode names go into descriptors and benchmark labels, where a changed name
// silently breaks a comparison across runs. The notes go into descriptors,
// where a mode that counts must say what its figures are, and the sampled one
// must say they are estimates and by what factor.
func TestModeNamesAndNotes(t *testing.T) {
	t.Parallel()

	want := []string{"off", "exact", "sampled"}
	for i, c := range modes() {
		if got := c.Mode(); got != want[i] {
			t.Errorf("Mode = %q, want %q", got, want[i])
		}
		if c.Mode() != "off" && c.Note() == "" {
			t.Errorf("%s has no note, so a descriptor cannot say what a caller reading its figures gets", c.Mode())
		}
	}

	for _, c := range []struct {
		shift  uint
		factor string
	}{
		{0, "128"}, {5, "32"}, {7, "128"}, {8, "256"},
	} {
		s := memstats.NewSampled(memstats.Config{SampleShift: c.shift})
		note := s.Note()
		for _, must := range []string{"estimate", "one read in " + c.factor + " is counted", "Sampled"} {
			if !strings.Contains(note, must) {
				t.Errorf("at a shift of %d the sampled note does not say %q, and a caller has to be told: %q",
					c.shift, must, note)
			}
		}
	}

	// The exact note has to say how the counter a read pays on is chosen,
	// because the honest answer is not the one "striped per processor" would
	// give: the stripe is drawn at random per thread, so under many readers
	// every stripe's line is written by many cores. A caller reading the note
	// used to be told their reads were confined to a core when they were only
	// spread across the stripes.
	exact := memstats.NewExact(memstats.Config{}).Note()
	for _, must := range []string{"draw", "per-thread", "many cores", "one atomic increment"} {
		if !strings.Contains(exact, must) {
			t.Errorf("the exact note does not say %q, and a caller has to be told: %q", must, exact)
		}
	}
	if strings.Contains(exact, "per processor") {
		t.Errorf("the exact note says the counters are per processor, and the stripe is drawn per thread: %q", exact)
	}
}

// The shift is what decides which draws are counted, and the factor and the
// note follow it. A draw with only bit seven set is a multiple of a hundred and
// twenty-eight and not of two hundred and fifty-six, so it is counted at a
// shift of seven, and at zero, which selects that default, and not at a shift
// of eight. Held with a fixed draw rather than statistically, because the two
// shifts are one bit apart and a statistical test would need a great many
// reads to tell them apart with any confidence and could still be wrong.
func TestTheShiftDecidesWhichDrawsAreCounted(t *testing.T) {
	t.Parallel()

	for _, c := range []struct {
		shift   uint
		factor  uint64
		counted bool
	}{
		{0, 128, true},
		{7, 128, true},
		{8, 256, false},
	} {
		bitSeven := func() uint64 { return 1 << 7 }
		s := memstats.NewSampled(memstats.Config{SampleShift: c.shift, Stripes: 1, Random: bitSeven})
		if got := s.Factor(); got != c.factor {
			t.Errorf("a shift of %d gives a factor of %d, want %d", c.shift, got, c.factor)
		}

		s.Hit()
		var st iqkvs.Stats
		s.Snapshot(&st)
		if counted := st.Hits != 0; counted != c.counted {
			t.Errorf("at a shift of %d a draw of 128 was counted %t, want %t", c.shift, counted, c.counted)
		}
		if c.counted && st.Hits != c.factor {
			t.Errorf("at a shift of %d one counted read reports %d hits, and one counted read stands for %d",
				c.shift, st.Hits, c.factor)
		}
	}
}

// Every mode is used from many goroutines at once, so every mode has to be
// race-free, not just the one whose numbers have to add up. This test exists
// for the race detector to run through.
func TestAllModesAreRaceFree(t *testing.T) {
	t.Parallel()

	for _, c := range modes() {
		var wg sync.WaitGroup
		wg.Add(8)
		for range 8 {
			go func() {
				defer wg.Done()
				for range 1000 {
					c.Hit()
					c.Miss()
					c.Batch(2, 1)
				}
				var dst iqkvs.Stats
				c.Snapshot(&dst)
			}()
		}
		wg.Wait()
	}
}

// BenchmarkHit is the number that decides the default: what one accounted read
// costs in each mode. It is measured through the interface because that is how
// a store with a configurable mode holds its counters, and in parallel because
// the cost of a shared write only appears when more than one processor is
// making it.
func BenchmarkHit(b *testing.B) {
	for _, name := range []string{"off", "exact", "sampled"} {
		b.Run(name, func(b *testing.B) {
			c := counterNamed(name)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				c.Hit()
			}
		})
	}
}

// BenchmarkHitParallel is the same measurement with every processor counting,
// which is where a counter on one shared line stops scaling and a striped one
// does not.
func BenchmarkHitParallel(b *testing.B) {
	for _, name := range []string{"off", "exact", "sampled"} {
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

// BenchmarkHitOffConcrete measures Off called on its concrete type rather than
// through the interface, which is the shape in which the call disappears
// entirely. The gap between this and BenchmarkHit/off is the price of holding
// the mode behind an interface, and it is why a store gates the call on a
// boolean of its own rather than calling Off through the interface.
func BenchmarkHitOffConcrete(b *testing.B) {
	c := memstats.NewOff()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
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
