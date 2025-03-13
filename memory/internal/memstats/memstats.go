// Package memstats holds the three ways a memory engine can account for its
// reads, behind one interface, so that which one becomes the default stays a
// measurement rather than a rewrite.
//
// Counting a read means writing to shared memory on the path that exists not to
// write anything, which is why the accounting mode is a criterion (criterion 11)
// and not a preference. The three modes trade accuracy for that write:
//
//   - [Off] does nothing at all. A read touches no shared line.
//   - [Exact] pays one atomic increment per read, on one of a set of stripes,
//     as many as there are processors, each padded to its own cache line so
//     that two reads counting at once on different stripes do not fight over
//     one line.
//   - [Sampled] pays a masked branch on most reads and the same atomic
//     increment on one in every sampling factor, then multiplies back on
//     [Sampled.Snapshot]. The figures are estimates.
//
// Only reads are accounted for here. A store counts its writes itself, in every
// mode, because a write is already writing to shared memory and one more
// counter on it changes nothing, and because a write count is what an operator
// alerts on, so estimating it would buy nothing and cost trust. A snapshot from
// this package therefore reads the write-side figures a store has already
// filled in, for the ratio, and never writes them.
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
// line, which is the contention that matters, at the price of the draw itself,
// which a linkname would save, and of stripe lines that under many readers are
// each written by many cores rather than by one, which is what a stripe chosen
// by processor would have avoided and what [Exact.Note] tells a caller. If a
// supported per-processor index ever lands, only [table.draw] changes.
package memstats

import (
	"math/rand/v2"
	"runtime"
	"sync/atomic"

	"github.com/iqhive/iqkvs"
)

// Counters accumulate what a store's reads did. The mode decides what a read
// costs.
//
// Every implementation is safe for concurrent use by any number of goroutines,
// because the counters sit on the path that exists to be used concurrently.
type Counters interface {
	// Hit records a read that found a live entry.
	Hit()
	// Miss records a read that found nothing, which is not an error and is
	// counted rather than reported.
	Miss()
	// Batch records one batched read that found hits entries and failed to
	// find misses of them.
	//
	// It is one operation to the accounting whatever the batch's length: one
	// draw, and in [Sampled] one sampling decision, for the whole batch, so
	// that a batch costs the read path what a single read does rather than
	// that many times over. The estimate a sampled batch contributes is still
	// unbiased, because a batch that is counted is counted in full.
	Batch(hits, misses uint64)
	// Snapshot writes what has been counted into dst.
	//
	// It owns the read-side fields of dst: ReadAccounting, Sampled, Gets, Hits,
	// Misses and ObservedReadWriteRatio are assigned, and the read batches are
	// added to Batches and BatchKeys, because a store counts its write batches
	// itself and the field is one number for both. It reads Sets and Deletes
	// for the ratio, so a store fills those in before it asks. Every other
	// field of dst is left alone, so that a store can fill in its sizes and
	// its engine specific figures either side of the call.
	Snapshot(dst *iqkvs.Stats)
	// Mode returns the mode's name, for descriptors and benchmark labels. The
	// names match the strings of the public statistics mode.
	Mode() string
	// Note is what a caller who reads the figures has to know about them, in
	// one sentence a descriptor can carry. It is empty for a mode that reports
	// nothing, because a snapshot from that mode already says so through
	// ReadAccounting and there is nothing for a caller to misread.
	Note() string
}

// cacheLine is the coherence granule on every processor this library targets.
// Two counters in one line contend as surely as two goroutines sharing a lock.
const cacheLine = 64

// maxStripes caps the stripe array so that a machine reporting a very large
// processor count does not turn a counter into kilobytes of mostly cold
// padding. Beyond this many stripes the contention is already gone and the
// extra lines only cost cache.
const maxStripes = 64

// stripeWords is how many counters a stripe holds, and the padding below is
// arithmetic on it. A counter added here changes the padding by itself, and
// TestStripeOccupiesWholeCacheLines says whether the result still fits.
const stripeWords = 4

// stripe is one processor's worth of counters.
//
// It is padded to a whole cache line because the whole point of striping is
// that two processors counting at the same moment write to different lines. A
// stripe that shared a line with its neighbour would move the line between
// cores on every increment, which is the cost this design exists to remove, and
// it would do so invisibly. TestStripeOccupiesWholeCacheLines pins the
// arithmetic so a field added here fails a test rather than a benchmark.
type stripe struct {
	hits, misses       atomic.Uint64
	batches, batchKeys atomic.Uint64

	_ [cacheLine - (stripeWords*8)%cacheLine]byte
}

// Counted is the raw sum of the stripes: the words as they were written, before
// any sampling factor is applied.
//
// It exists for tests that hold what a read wrote rather than what a snapshot
// reports. A snapshot is a function of these words, and every word starts at
// zero and only ever grows, so a read that touched no word leaves all of them
// where they were and a read that touched one can be seen to have done so
// however the snapshot would present it.
type Counted struct {
	// Hits and Misses are the single-key reads and the keys of the batched
	// reads, by outcome.
	Hits, Misses uint64
	// Batches is how many batched reads were counted, and BatchKeys how many
	// keys they asked for between them.
	Batches, BatchKeys uint64
}

// Config configures the counting modes. The zero value is the sensible one.
type Config struct {
	// Stripes is how many independent counter sets to keep. Zero selects one
	// per processor, rounded up to a power of two so that the index is a mask
	// rather than a division.
	Stripes int

	// SampleShift is the k in "one read in 2^k is counted", and it applies to
	// [Sampled] alone. Zero selects the default of 7, which is one in 128: the
	// low end of the range criterion 11 names, and so the more accurate
	// end of it, because a default that has not yet been measured should err
	// towards the figures being right rather than towards the read being
	// cheap. The memory package's StatsSampleShift is where a caller, and the
	// bake-off, choose the other point of the range, and the memory package
	// is where a shift outside that range is refused: this package is the
	// mechanism and accepts any shift it can honour, so that a test can make
	// the sample dense enough to see.
	SampleShift uint

	// Random supplies the raw randomness used to pick a stripe and, in
	// [Sampled], to decide whether a read is counted. Nil selects the runtime's
	// per-thread generator, which is what production wants because it is
	// lock-free.
	//
	// It exists so that a test can make sampling reproducible with a fixed
	// seed, or decide it outright. A caller that sets it owns the goroutine
	// safety of what it sets: a plain seeded generator is not safe to share, so
	// a test that supplies one must drive the counters from a single goroutine.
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

// Counted adds the stripes up and returns the raw words.
//
// The sum is not a consistent snapshot of all four counters at one instant, and
// it is not meant to be: making it one would mean locking out every counting
// goroutine for the duration, which would put a global lock on the read path in
// order to make a diagnostic prettier. Each individual counter is read
// atomically, so the totals are monotonic and can only lag, never invent.
func (t *table) Counted() Counted {
	var out Counted
	for i := range t.stripes {
		s := &t.stripes[i]
		out.Hits += s.hits.Load()
		out.Misses += s.misses.Load()
		out.Batches += s.batches.Load()
		out.BatchKeys += s.batchKeys.Load()
	}
	return out
}

// Stripes returns how many stripes the counters keep. Benchmarks and tests need
// it to say what they measured; nothing on a hot path calls it.
func (t *table) Stripes() int { return len(t.stripes) }

// fill writes counted totals into dst.
//
// factor multiplies every figure and is one when the reads were counted
// exactly, so that the sampled and exact snapshots differ in a number rather
// than in a code path. The ratio is taken against the writes dst already
// carries, which is the store's count and not this package's; see
// [Counters.Snapshot] for the order that imposes.
func fill(dst *iqkvs.Stats, c Counted, factor uint64, sampled bool) {
	hits := c.Hits * factor
	misses := c.Misses * factor
	gets := hits + misses

	dst.ReadAccounting = true
	dst.Sampled = sampled
	dst.Gets = gets
	dst.Hits = hits
	dst.Misses = misses
	dst.Batches += c.Batches * factor
	dst.BatchKeys += c.BatchKeys * factor

	// The ratio an operator wants is reads against mutations, and it is only
	// meaningful once something has been written; dividing by zero writes would
	// report an infinity that a dashboard would draw.
	switch writes := dst.Sets + dst.Deletes; {
	case writes > 0:
		dst.ObservedReadWriteRatio = float64(gets) / float64(writes)
	default:
		dst.ObservedReadWriteRatio = 0
	}
}
