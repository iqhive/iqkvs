package cells

import (
	"slices"
	"testing"

	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// TestBalsweepSamplesAreRecoveredExactly holds the reading of a ring through
// its percentiles to the samples it holds, on a ring that has wrapped, which
// is what the pool checks of the suite read a pool back with.
func TestBalsweepSamplesAreRecoveredExactly(t *testing.T) {
	const capacity = 64
	ring := harness.ExpiryLatencyRing(capacity)
	var want []int64
	for i := range capacity + 17 {
		v := int64((i*7919)%1000 + 1)
		ring.Add(v)
		if i >= 17 {
			want = append(want, v)
		}
	}
	slices.Sort(want)
	if got := balsweepSamples(ring); !slices.Equal(got, want) {
		t.Fatalf("the ring holds %v and was read back as %v", want, got)
	}
}

// TestBalsweepTailsAreAnEvenSampleOfTheWholeRun holds [balsweepTail] to what
// a tail is for. A run short enough to fit keeps every sample it took at the
// stride its density set. A run long past that keeps the first operation of
// the run, keeps one within a stride of the last, and holds no two samples
// further apart than the stride it ends at, which is what the samples of the
// last window of a run could not do; and pooling several tails gives the
// percentiles of one tail holding every sample.
func TestBalsweepTailsAreAnEvenSampleOfTheWholeRun(t *testing.T) {
	const (
		every = 4
		short = 400
	)
	fits := balsweepNewTail(every)
	for i := range short {
		if fits.sample() {
			fits.add(int64(i + 1))
		}
	}
	if got, want := len(fits.samples()), short/every; got != want {
		t.Errorf("a run of %d operations timing one in %d kept %d samples and took %d", short, every, got, want)
	}
	if got := fits.stride(); got != every {
		t.Errorf("a tail that kept every sample it took reports a stride of %d and was built at %d", got, every)
	}

	long := balsweepNewTail(1)
	ops := 10 * balsweepLatencyRing
	for i := range ops {
		if long.sample() {
			long.add(int64(i + 1))
		}
	}
	kept, stride := long.samples(), long.stride()
	if len(kept) < balsweepTailMinSamples {
		t.Fatalf("a run of %d operations left a tail of %d samples, which is under the %d a percentile needs", ops, len(kept), balsweepTailMinSamples)
	}
	if stride <= 1 {
		t.Fatalf("a run of %d operations into a tail of %d samples ended at a stride of %d, so it never thinned", ops, balsweepLatencyRing, stride)
	}
	if kept[0] != 1 {
		t.Errorf("the tail's oldest sample is the operation at %d and the run began at 1, so the start of the run is not in it", kept[0])
	}
	if last := kept[len(kept)-1]; last < int64(ops-2*stride) {
		t.Errorf("the tail's newest sample is the operation at %d, the run ended at %d and its stride is %d, so the end of the run is not in it", last, ops, stride)
	}
	for i := 1; i < len(kept); i++ {
		if gap := kept[i] - kept[i-1]; gap > int64(stride) {
			t.Fatalf("two of the tail's samples are %d operations apart where it reports a stride of %d, so what it kept is not even across the run", gap, stride)
		}
	}

	a, c := balsweepNewTail(1), balsweepNewTail(1)
	all := harness.ExpiryLatencyRing(16)
	for i := range 8 {
		if a.sample() {
			a.add(int64(i * 10))
		}
		if c.sample() {
			c.add(int64(i*10 + 5))
		}
		all.Add(int64(i * 10))
		all.Add(int64(i*10 + 5))
	}
	pooled := balsweepPool([]*balsweepTail{a, c})
	if pooled.Kept() != 16 {
		t.Fatalf("the pool kept %d of 16 samples", pooled.Kept())
	}
	ps := []float64{0, 25, 50, 90, 99, 99.9, 100}
	if got, want := pooled.Percentiles(ps...), all.Percentiles(ps...); !slices.Equal(got, want) {
		t.Errorf("the pooled percentiles are %v and one tail over every sample gives %v", got, want)
	}
	if empty := balsweepPool(nil); empty.Kept() != 0 {
		t.Errorf("a pool of no tails kept %d samples", empty.Kept())
	}
}

// TestBalsweepPoolWeighsGoroutinesByTheirWork holds [balsweepPool] to the
// property a pooled tail is for: two goroutines that made the same operations
// weigh the same in the percentiles, whichever side of a thinning each of
// them ended on.
//
// A tail halves what it holds and doubles its stride the moment its buffer
// fills, so one operation more than the buffer holds is the difference
// between a goroutine keeping every sample it took and keeping half of them.
// Pooling those as each holds them would put twice the weight on the
// goroutine that stopped short of the thinning, for a difference in work of a
// single operation, and the stride the row reports would be untrue of half
// the pool. The check is on what each goroutine contributes and on what one
// pooled sample stands for, which is the stride beside the count in the row.
func TestBalsweepPoolWeighsGoroutinesByTheirWork(t *testing.T) {
	const (
		short = balsweepLatencyRing
		long  = balsweepLatencyRing + 1
	)
	fits, thinned := balsweepNewTail(1), balsweepNewTail(1)
	for i := range short {
		if fits.sample() {
			fits.add(int64(2*i + 2))
		}
	}
	for i := range long {
		if thinned.sample() {
			thinned.add(int64(2*i + 1))
		}
	}
	if fits.stride() == thinned.stride() {
		t.Fatalf("runs of %d and %d operations both ended at a stride of %d, so this pools two tails that never parted", short, long, fits.stride())
	}

	tails := []*balsweepTail{fits, thinned}
	stride := balsweepStride(tails)
	pool := balsweepPool(tails)
	fitsKept, thinnedKept := 0, 0
	for _, s := range balsweepSamples(pool) {
		switch s % 2 {
		case 0:
			fitsKept++
		default:
			thinnedKept++
		}
	}
	if fitsKept+thinnedKept != pool.Kept() {
		t.Fatalf("the pool holds %d samples and %d were read back from it", pool.Kept(), fitsKept+thinnedKept)
	}
	if diff := fitsKept - thinnedKept; diff > 1 || diff < -1 {
		t.Errorf("a goroutine that made %d operations put %d samples in the pool and one that made %d put %d, so the pool weighs a goroutine by the side of a thinning it ended on and not by the work it did",
			short, fitsKept, long, thinnedKept)
	}
	for _, c := range []struct {
		what string
		ops  int
		kept int
	}{
		{"the tail that fit its buffer", short, fitsKept},
		{"the tail that thinned", long, thinnedKept},
	} {
		if span := c.kept * stride; span > c.ops+stride || span < c.ops-stride {
			t.Errorf("%s made %d operations and holds %d of the pool's samples, which at the %d operations the row says a sample stands for covers %d",
				c.what, c.ops, c.kept, stride, span)
		}
	}
}
