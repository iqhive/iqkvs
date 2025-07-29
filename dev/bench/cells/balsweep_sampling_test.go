package cells

import (
	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// balsweepLatencyRing is how many samples of one kind of operation one
// goroutine's [balsweepTail] keeps. It is where a tail thins rather than
// where it stops: a run twice as long costs a tail the stride it reports and
// not the memory it holds, so the bound is on what a cell allocates in its
// setup and never on the part of a run a tail stands for.
const balsweepLatencyRing = 1 << 15

// balsweepTailMinSamples is the fewest samples a tail is reported over, and
// the count the run that ends a cell's ramp must reach or fail the cell.
//
// The highest percentile a tail reports is the p99.9, and the harness takes a
// percentile as the sample at the rank the percentile's fraction of the count
// rounds down to, so over a thousand samples the p99.9 is the last rank,
// which is the maximum under another name, and over fewer it is the maximum
// still. One more sample is the least count at which it is a rank of its own
// below the maximum, and TestBalsweepTailMinSamplesIsTheLeast holds the count
// to the harness. It is a floor and not a claim that the tail is settled:
// every tail reports the count it was taken over, and a reader weighs it by
// that.
const balsweepTailMinSamples = 1001

// balsweepSamples reads every sample a harness ring holds back, sorted.
//
// The ring exposes its samples through percentiles alone, and a percentile at
// the middle of each sample's own share of the distribution is that sample
// exactly, so asking for as many percentiles as the ring holds hands the
// sorted samples back, and TestBalsweepSamplesAreRecoveredExactly holds that
// arithmetic. It is how the tests of the suite read a pooled ring back, which
// is the only way to ask one what it holds rather than where its percentiles
// fall, and it is what [TestBalsweepPoolWeighsGoroutinesByTheirWork] counts
// each goroutine's share of the pool with. The eviction family keeps an
// equivalent of its own and the suite calls nothing of it, because a family
// reaching into another's helpers is a family that stops compiling when the
// other is rewritten; a way to merge rings or to read them is what the
// harness should grow. The tails of the suite keep their own samples, for the
// reason [balsweepTail] gives, so the cells need no reader and only the tests
// do.
func balsweepSamples(l *harness.ExpiryLatencies) []int64 {
	n := l.Kept()
	if n == 0 {
		return nil
	}
	ps := make([]float64, n)
	for i := range ps {
		ps[i] = 100 * (float64(i) + 0.5) / float64(n)
	}
	return l.Percentiles(ps...)
}

// balsweepTail is one goroutine's sample of one kind of operation's latency,
// kept so that it stands for the whole of a run rather than for the end of
// it.
//
// How many operations a run makes is the framework's to decide, so a fixed
// density into a buffer of a fixed size is a sample of the last operations
// the buffer holds as soon as a run is long enough to fill it, and nothing in
// a row says so: the count alone tells a reader who knows the capacity, and a
// cell whose store grows or accumulates markers through its loop would report
// the most churned end of the run as its p99.9. A tail times one operation of
// every stride it is built with, and when its buffer is full it drops every
// second sample it holds and doubles that stride, so what it holds stays
// spread across everything the run has done, at a stride the row reports
// beside the count.
// The samples kept after a thinning are the ones a run of twice the stride
// would have taken, and the samples still to come join them at that stride.
type balsweepTail struct {
	every int
	left  int
	kept  []int64
}

// balsweepNewTail returns a tail timing one operation in every, which keeps
// at most [balsweepLatencyRing] samples before it thins.
//
// The buffer is allocated whole, in the setup, because a tail that grew
// inside the timed loop would be allocations the framework charges to the
// store and time it charges to the run.
func balsweepNewTail(every int) *balsweepTail {
	return &balsweepTail{every: max(every, 1), left: 1, kept: make([]int64, 0, balsweepLatencyRing)}
}

// balsweepTails builds one tail per goroutine slot of a parallel cell, so
// that a goroutine takes its own by its slot and shares none of it.
func balsweepTails(n, every int) []*balsweepTail {
	out := make([]*balsweepTail, n)
	for i := range out {
		out[i] = balsweepNewTail(every)
	}
	return out
}

// sample reports whether this operation is the one the stride times, and
// counts the operation either way. It is a decrement and a branch rather than
// a division because it runs on every operation of its kind inside the timed
// loop, where a stride that is not a constant would otherwise cost the cell a
// divide it does not measure.
func (t *balsweepTail) sample() bool {
	t.left--
	if t.left > 0 {
		return false
	}
	t.left = t.every
	return true
}

// add keeps one measurement, thinning what is held when the buffer is full.
func (t *balsweepTail) add(ns int64) {
	if len(t.kept) == cap(t.kept) {
		t.thin()
	}
	t.kept = append(t.kept, ns)
}

// thin drops every second sample and doubles the stride, which leaves the
// same spread over the same run at half the resolution.
func (t *balsweepTail) thin() {
	n := 0
	for i := 0; i < len(t.kept); i += 2 {
		t.kept[n] = t.kept[i]
		n++
	}
	t.kept = t.kept[:n]
	t.every *= 2
	t.left = t.every
}

// stride returns how many operations of its kind one sample of this tail
// stands for now, which is where a run long enough to have thinned shows.
func (t *balsweepTail) stride() int { return t.every }

// samples returns the samples the tail holds, oldest first.
func (t *balsweepTail) samples() []int64 { return t.kept }

// samplesAt returns what this tail would hold had it thinned to the stride
// given, which is the share of it a pool takes.
//
// The tails of one pool are built at one density and thin by doubling, so a
// stride at least this tail's is a whole number of them, and keeping one
// sample in that number is the thinning this tail would have done itself had
// its run gone on. It allocates and it is called after the timer is stopped,
// for the reason [balsweepReportTail] gives.
func (t *balsweepTail) samplesAt(stride int) []int64 {
	step := max(stride/t.every, 1)
	if step == 1 {
		return t.kept
	}
	out := make([]int64, 0, (len(t.kept)+step-1)/step)
	for i := 0; i < len(t.kept); i += step {
		out = append(out, t.kept[i])
	}
	return out
}

// balsweepPool pools several goroutines' tails into one ring of the harness's,
// so that a percentile is taken over every sample of the cell and not over one
// goroutine's share of them, and over a ring built to hold them all rather
// than one that drops what it cannot.
//
// Every tail enters at the coarsest stride any of them ended at, because a
// tail thins when its buffer fills and two goroutines that did the same work
// can end on either side of that filling: the one that took a single sample
// more keeps half as many at twice the stride, so pooling what each holds as
// it stands would weigh the goroutine that stopped short of the doubling
// twice as heavily as its neighbour, in every percentile, for a difference in
// work too small to see in the row. Taking each tail at the one stride costs
// the finer tails half the samples they hold and buys back the property the
// pool is for, that a goroutine's weight in the percentiles is the work it
// did. It cannot cost a pool its floor: strides differ only once a tail has
// filled its buffer, and a tail that has thinned holds over half of
// [balsweepLatencyRing], which is set far above [balsweepTailMinSamples].
// [TestBalsweepPoolWeighsGoroutinesByTheirWork] holds the weighting.
func balsweepPool(tails []*balsweepTail) *harness.ExpiryLatencies {
	stride := balsweepStride(tails)
	shares := make([][]int64, len(tails))
	total := 0
	for i, t := range tails {
		shares[i] = t.samplesAt(stride)
		total += len(shares[i])
	}
	pool := harness.ExpiryLatencyRing(max(total, 1))
	for _, share := range shares {
		for _, s := range share {
			pool.Add(s)
		}
	}
	return pool
}

// balsweepStride returns the coarsest stride any of the tails ended at, which
// is the stride [balsweepPool] takes every one of them at and what a row
// reports: it is the one figure that says how much of a run one sample of the
// pool stands for, and it is true of every sample in the pool because the
// pool is built at it.
func balsweepStride(tails []*balsweepTail) int {
	out := 0
	for _, t := range tails {
		out = max(out, t.stride())
	}
	return out
}
