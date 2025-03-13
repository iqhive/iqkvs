package memstats

import (
	"strconv"

	"github.com/iqhive/iqkvs"
)

// Sampled counts one read in 2^k and multiplies the result back on snapshot.
//
// THE FIGURES ARE ESTIMATES. Hits, misses, gets and the read batches are a
// count of the sampled reads multiplied by the sampling factor, which is 128 by
// default and is whatever [Config.SampleShift] asked for otherwise;
// [Sampled.Factor] reports it and [iqkvs.Stats.Sampled] tells the caller that
// the figures were extrapolated. The estimate is unbiased, so its error shrinks
// as the square root of the number of reads: a derived hit ratio is worth
// acting on after millions of reads and worth nothing after a hundred. Do not
// compare two sampled figures for exact equality, and do not use them for
// anything that must reconcile, such as billing.
//
// The saving is on the read path: most reads do a masked test on a word drawn
// from a lock-free per-thread generator and return without touching any shared
// line at all, and only the sampled one in 2^k pays the atomic. That the draw
// is per-thread is the whole of the mode. A sample drawn from a shared counter
// would write a shared line on every read in order to decide whether to write
// one, which is the cost the mode exists to avoid, paid unconditionally.
// TestAnUnsampledReadWritesNoWord holds it.
type Sampled struct {
	table

	// sampleMask selects the low k bits of a drawn word. A read counts when
	// they are all zero, which happens once in 2^k draws.
	sampleMask uint64
	// factor is 2^k, the multiplier applied on snapshot.
	factor uint64
	// shift is k, and is how far the drawn word moves down before the stripe
	// index is taken from it, so that the bits deciding the stripe are not the
	// bits that decided the sample.
	shift uint
}

// NewSampled returns counters that count one read in 2^[Config.SampleShift].
func NewSampled(cfg Config) *Sampled {
	k := cfg.SampleShift
	if k == 0 {
		k = defaultSampleShift
	}
	// A shift wide enough to leave no bits for the stripe index would make
	// every sampled read land on stripe zero, which is the contention the
	// stripes exist to remove. Fifty-seven is where that starts to bite, and a
	// sampling factor anywhere near it is a mistake in any case.
	k = min(k, 57)

	return &Sampled{
		table:      newTable(cfg),
		sampleMask: 1<<k - 1,
		factor:     1 << k,
		shift:      k,
	}
}

// Factor returns the sampling factor, the 2^k that one counted read stands for.
func (s *Sampled) Factor() uint64 { return s.factor }

// Hit records a read that found a live entry, one time in [Sampled.Factor].
func (s *Sampled) Hit() {
	r := s.draw()
	if r&s.sampleMask != 0 {
		return
	}
	s.stripeFor(r >> s.shift).hits.Add(1)
}

// Miss records a read that found nothing, one time in [Sampled.Factor].
func (s *Sampled) Miss() {
	r := s.draw()
	if r&s.sampleMask != 0 {
		return
	}
	s.stripeFor(r >> s.shift).misses.Add(1)
}

// Batch records one batched read, one time in [Sampled.Factor], and in full
// when it does: the sampling decision is per batch, so a batch that is counted
// contributes every one of its keys and a batch that is not contributes
// nothing, and the multiplied-back total is unbiased either way.
func (s *Sampled) Batch(hits, misses uint64) {
	r := s.draw()
	if r&s.sampleMask != 0 {
		return
	}
	st := s.stripeFor(r >> s.shift)
	st.hits.Add(hits)
	st.misses.Add(misses)
	st.batches.Add(1)
	st.batchKeys.Add(hits + misses)
}

// Snapshot sums the stripes into dst, multiplying every figure by the sampling
// factor and marking them as estimates.
func (s *Sampled) Snapshot(dst *iqkvs.Stats) {
	fill(dst, s.Counted(), s.factor, true)
}

// Mode returns "sampled".
func (s *Sampled) Mode() string { return "sampled" }

// Note says what a caller gets: estimates, and how far to trust them.
func (s *Sampled) Note() string {
	return "read accounting is sampled: one read in " + strconv.FormatUint(s.factor, 10) +
		" is counted and the count is multiplied back, so Gets, Hits, Misses and the read " +
		"batches in Batches and BatchKeys are estimates and Stats.Sampled says so; a hit " +
		"ratio taken from them is worth acting on after many reads and worth nothing after " +
		"a few, and the write-side figures are counted exactly"
}
