package memstats

import "github.com/iqhive/iqkvs"

// Exact counts every operation.
//
// Each operation is one atomic increment on one striped, cache-line-padded
// counter, so the numbers are exact and the cost is a read-modify-write on a
// line that, with luck and enough stripes, no other processor is using at that
// instant. That is the cheapest exact accounting available without a
// per-processor index, and it is still a shared write on a path whose whole
// design is that it does not write, which is why the default is a measurement
// and not an opinion.
type Exact struct {
	table
}

// NewExact returns counters that count every operation exactly.
func NewExact(cfg Config) *Exact {
	return &Exact{table: newTable(cfg)}
}

// Hit records a read that found a live entry.
func (e *Exact) Hit() { e.stripeFor(e.draw()).hits.Add(1) }

// Miss records a read that found nothing.
func (e *Exact) Miss() { e.stripeFor(e.draw()).misses.Add(1) }

// Write records a value stored.
func (e *Exact) Write() { e.stripeFor(e.draw()).writes.Add(1) }

// Delete records a removal the caller asked for.
func (e *Exact) Delete() { e.stripeFor(e.draw()).deletes.Add(1) }

// Expire records an entry reclaimed because its deadline had passed.
func (e *Exact) Expire() { e.stripeFor(e.draw()).expires.Add(1) }

// Evict records an entry dropped to stay inside a capacity limit.
func (e *Exact) Evict() { e.stripeFor(e.draw()).evicts.Add(1) }

// Snapshot sums the stripes into dst. Every figure it writes was counted, so
// none of them is an estimate.
func (e *Exact) Snapshot(dst *iqkvs.Stats) {
	fill(dst, e.sum(), 1, false)
}

// Mode returns "exact".
func (e *Exact) Mode() string { return "exact" }
