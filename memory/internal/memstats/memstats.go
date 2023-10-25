// Package memstats holds the three ways a memory engine can account for its own
// operations, behind one interface, so that which one becomes the default stays
// a measurement rather than a rewrite.
//
// Counting a read means writing to shared memory on the path that exists not to
// write anything, which is why the accounting mode is a criterion (criterion 11)
// and not a preference. The three modes trade accuracy for that write:
//
//   - [Off] does nothing at all. A read touches no shared line.
//   - [Exact] pays one atomic increment per operation, on a per-processor
//     stripe that is padded to its own cache line so that two processors
//     counting at once do not fight over one line.
//   - [Sampled] pays a masked branch on most operations and the same atomic
//     increment on one in every sampling factor, then multiplies back on
//     [Sampled.Snapshot]. The read-side numbers are estimates.
//
// The write-side counters are exact in every mode that counts, because writes
// are rare enough for the accounting to disappear into the work of the write
// itself, and because a write count is what an operator alerts on. Only reads
// are ever sampled.
//
// # Why the stripe is chosen at random
//
// The ideal stripe index is the current processor's, because then a stripe is
// written by one processor and its cache line never moves. Go exposes no
// supported way to read the current processor: the runtime's own procPin is
// reachable only through //go:linkname, which this repository forbids outside
// internal/unsafeutil (criterion 1). The stripe is therefore drawn from the runtime's
// generator, which is itself per-thread and lock-free, so the spread across
// stripes is statistical rather than exact. It removes the single contended
// line, which is the contention that matters, and it costs a couple of
// nanoseconds that a linkname would save. If a supported per-processor index
// ever lands, only [table.draw] changes.
package memstats

import (
	"math/rand"
	"runtime"
	"sync/atomic"

	"github.com/iqhive/iqkvs"
)

// Counters accumulate what a store did. The mode decides what a read costs.
//
// Every implementation is safe for concurrent use by any number of goroutines,
// because the counters sit on the paths that exist to be used concurrently.
type Counters interface {
	// Hit records a read that found a live entry.
	Hit()
	// Miss records a read that found nothing, which is not an error and is
	// counted rather than reported.
	Miss()
	// Write records a value stored.
	Write()
	// Delete records a removal the caller asked for, as opposed to one the
	// store decided on, which is [Counters.Expire] or [Counters.Evict].
	Delete()
	// Expire records an entry reclaimed because its deadline had passed.
	Expire()
	// Evict records an entry dropped to stay inside a capacity limit.
	Evict()
	// Snapshot writes what has been counted into dst.
	//
	// It overwrites the fields this package owns and leaves every other field
	// of dst alone, so that a store can fill in its sizes and its engine
	// specific figures either side of the call.
	Snapshot(dst *iqkvs.Stats)
	// Mode returns the mode's name, for descriptors and benchmark labels. The
	// names match the strings of the public statistics mode.
	Mode() string
}

// cacheLine is the coherence granule on every processor this library targets.
// Two counters in one line contend as surely as two goroutines sharing a lock.
const cacheLine = 64

// maxStripes caps the stripe array so that a machine reporting a very large
// processor count does not turn a counter into kilobytes of mostly cold
// padding. Beyond this many stripes the contention is already gone and the
// extra lines only cost cache.
const maxStripes = 64

// stripe is one processor's worth of counters.
//
// It is padded to a whole cache line because the whole point of striping is
// that two processors counting at the same moment write to different lines. A
// stripe that shared a line with its neighbour would move the line between
// cores on every increment, which is the cost this design exists to remove, and
// it would do so invisibly. TestStripeOccupiesWholeCacheLines pins the
// arithmetic so a field added here fails a test rather than a benchmark.
type stripe struct {
	hits, misses    atomic.Uint64
	writes, deletes atomic.Uint64
	expires, evicts atomic.Uint64

	_ [cacheLine - (6*8)%cacheLine]byte
}

// totals is a stripe summed across the array, off the atomic types, so that the
// arithmetic in a snapshot is ordinary arithmetic.
type totals struct {
	hits, misses    uint64
	writes, deletes uint64
	expires, evicts uint64
}

// Config configures the counting modes. The zero value is the sensible one.
type Config struct {
	// Stripes is how many independent counter sets to keep. Zero selects one
	// per processor, rounded up to a power of two so that the index is a mask
	// rather than a division.
	Stripes int

	// SampleShift is the k in "one operation in 2^k is counted", and it applies
	// to [Sampled] alone. Zero selects the default of 7, which is one in 128:
	// the low end of the range the design's criterion names, chosen
	// because it is the cheapest sampling that still gives a hit ratio accurate
	// to well under a percent over a soak run.
	SampleShift uint

	// Random supplies the raw randomness used to pick a stripe and, in
	// [Sampled], to decide whether an operation is counted. Nil selects the
	// runtime's per-thread generator, which is what production wants because it
	// is lock-free.
	//
	// It exists so that a test can make sampling reproducible with a fixed
	// seed. A caller that sets it owns the goroutine safety of what it sets: a
	// plain seeded generator is not safe to share, so a test that supplies one
	// must drive the counters from a single goroutine.
	Random func() uint64
}

// defaultSampleShift is one in 128. See [Config.SampleShift] for why.
const defaultSampleShift = 7

// table is the striped counter array shared by the two modes that count. It is
// embedded rather than duplicated so that the two modes differ only in what
// they do before they increment.
type table struct {
	stripes []stripe
	random  func() uint64
	mask    uint64
}

// newTable builds the stripe array.
//
// The count is rounded up to a power of two because the index is then a mask on
// a random word, and a mask is free where a remainder is a division on the
// hottest path in the library.
func newTable(cfg Config) table {
	n := cfg.Stripes
	if n <= 0 {
		n = runtime.GOMAXPROCS(0)
	}
	n = max(min(n, maxStripes), 1)

	// The count is rounded up by doubling rather than by arithmetic on a
	// converted width, so that no conversion has to be argued about. It runs at
	// most six times, once, at construction.
	count, k := 1, uint(0)
	for count < n {
		count <<= 1
		k++
	}

	return table{
		stripes: make([]stripe, count),
		mask:    uint64(1)<<k - 1,
		random:  cfg.Random,
	}
}

// draw returns a random word, from the caller's generator when it supplied one
// and otherwise from the runtime's per-thread generator, which needs no lock
// and no seeding.
func (t *table) draw() uint64 {
	if t.random != nil {
		return t.random()
	}
	return rand.Uint64()
}

// stripeFor maps a drawn word onto a stripe.
func (t *table) stripeFor(r uint64) *stripe {
	return &t.stripes[r&t.mask]
}

// sum adds the stripes up.
//
// The sum is not a consistent snapshot of all six counters at one instant, and
// it is not meant to be: making it one would mean locking out every counting
// goroutine for the duration, which would put a global lock on the read path in
// order to make a diagnostic prettier. Each individual counter is read
// atomically, so the totals are monotonic and can only lag, never invent.
func (t *table) sum() totals {
	var out totals
	for i := range t.stripes {
		i := i
		{
			s := &t.stripes[i]
			out.hits += s.hits.Load()
			out.misses += s.misses.Load()
			out.writes += s.writes.Load()
			out.deletes += s.deletes.Load()
			out.expires += s.expires.Load()
			out.evicts += s.evicts.Load()
		}
	}
	return out
}

// Stripes returns how many stripes the counters keep. Benchmarks and tests need
// it to say what they measured; nothing on a hot path calls it.
func (t *table) Stripes() int { return len(t.stripes) }

// fill writes counted totals into dst.
//
// readFactor multiplies the read-side counters and is one when they were
// counted exactly, so that the sampled and exact snapshots differ in a number
// rather than in a code path.
func fill(dst *iqkvs.Stats, t totals, readFactor uint64, sampled bool) {
	hits := t.hits * readFactor
	misses := t.misses * readFactor
	gets := hits + misses
	writes := t.writes + t.deletes

	dst.ReadAccounting = true
	dst.Sampled = sampled
	dst.Hits = hits
	dst.Misses = misses
	dst.Gets = gets
	dst.Sets = t.writes
	dst.Deletes = t.deletes
	dst.Expired = t.expires
	dst.Evicted = t.evicts

	// The ratio an operator wants is reads against mutations, and it is only
	// meaningful once something has been written; dividing by zero writes would
	// report an infinity that a dashboard would draw.
	if writes > 0 {
		dst.ObservedReadWriteRatio = float64(gets) / float64(writes)
	} else {
		dst.ObservedReadWriteRatio = 0
	}
}
