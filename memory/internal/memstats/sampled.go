package memstats

import "github.com/iqhive/iqkvs"

// Sampled counts one read in 2^k and multiplies the result back on snapshot.
//
// THE READ-SIDE NUMBERS ARE ESTIMATES. Hits, misses and gets are a count of the
// sampled operations multiplied by the sampling factor, which is 128 by default
// and is whatever [Config.SampleShift] asked for otherwise; [Sampled.Factor]
// reports it and [iqkvs.Stats.Sampled] tells the caller that the figures were
// extrapolated. The estimate is unbiased, so its error shrinks as the square
// root of the number of operations: a derived hit ratio is worth acting on
// after millions of reads and worth nothing after a hundred. Do not compare two
// sampled figures for exact equality, and do not use them for anything that
// must reconcile, such as billing.
//
// The write-side counters are exact even here. Writes are rare enough beside
// reads that an increment on each disappears into the work of the write itself,
// and a write count is the number an operator alerts on, so estimating it would
// buy nothing and cost trust.
//
// The saving is on the read path: most operations do a masked test on a word
// drawn from a lock-free per-thread generator and return without touching any
// shared line at all, and only the sampled one in 2^k pays the atomic.
type Sampled struct {
	table

	// sampleMask selects the low k bits of a drawn word. An operation counts
	// when they are all zero, which happens once in 2^k draws.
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
	// every sampled operation land on stripe zero, which is the contention the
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

// Write records a value stored, exactly.
func (s *Sampled) Write() { s.stripeFor(s.draw()).writes.Add(1) }

// Delete records a removal the caller asked for, exactly.
func (s *Sampled) Delete() { s.stripeFor(s.draw()).deletes.Add(1) }

// Expire records an entry reclaimed because its deadline had passed, exactly.
func (s *Sampled) Expire() { s.stripeFor(s.draw()).expires.Add(1) }

// Evict records an entry dropped to stay inside a capacity limit, exactly.
func (s *Sampled) Evict() { s.stripeFor(s.draw()).evicts.Add(1) }

// Snapshot sums the stripes into dst, multiplying the read-side counters by the
// sampling factor and marking them as estimates.
func (s *Sampled) Snapshot(dst *iqkvs.Stats) {
	fill(dst, s.sum(), s.factor, true)
}

// Mode returns "sampled".
func (s *Sampled) Mode() string { return "sampled" }
