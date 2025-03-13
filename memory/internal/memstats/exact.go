package memstats

import "github.com/iqhive/iqkvs"

// Exact counts every read.
//
// Each read is one atomic increment on one striped, cache-line-padded counter,
// so the numbers are exact and the cost is a read-modify-write on a line that,
// with luck and enough stripes, no other processor is using at that instant.
// That is the cheapest exact accounting available without a per-processor
// index, and it is still a shared write on a path whose whole design is that
// it does not write, which is why the default is a measurement and not an
// opinion.
type Exact struct {
	table
}

// NewExact returns counters that count every read exactly.
func NewExact(cfg Config) *Exact {
	return &Exact{table: newTable(cfg)}
}

// Hit records a read that found a live entry.
func (e *Exact) Hit() { e.stripeFor(e.draw()).hits.Add(1) }

// Miss records a read that found nothing.
func (e *Exact) Miss() { e.stripeFor(e.draw()).misses.Add(1) }

// Batch records one batched read, on one stripe, so that the batch's four
// figures move on one line that the draw has just made this processor's.
func (e *Exact) Batch(hits, misses uint64) {
	s := e.stripeFor(e.draw())
	s.hits.Add(hits)
	s.misses.Add(misses)
	s.batches.Add(1)
	s.batchKeys.Add(hits + misses)
}

// Snapshot sums the stripes into dst. Every figure it writes was counted, so
// none of them is an estimate.
func (e *Exact) Snapshot(dst *iqkvs.Stats) {
	fill(dst, e.Counted(), 1, false)
}

// Mode returns "exact".
func (e *Exact) Mode() string { return "exact" }

// Note says what a caller gets: every read counted, what each read paid for
// it, and how the counter a read pays on is chosen.
//
// The choice is said because the stripes are not what "per processor" would
// promise. Go offers no supported way to read the current processor, so the
// stripe is drawn from a per-thread generator, and under many readers every
// stripe's line is written by many cores; the stripes spread the writes rather
// than confining each to one core. The package doc says why, and a note that
// said "per processor" told a caller their reads were confined when they were
// only spread.
func (e *Exact) Note() string {
	return "read accounting is exact: every read is counted, on one of a set of counters " +
		"padded to their own cache lines, as many as there are processors, and the counter " +
		"is chosen per read by a draw from a lock-free per-thread generator rather than by " +
		"the processor the read is on, so under many readers every counter's line is written " +
		"by many cores; Stats reports every get, hit and miss and every read pays one atomic " +
		"increment for it"
}
