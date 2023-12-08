package evict

import (
	"github.com/iqhive/iqkvs/internal/atomutil"
	"math/bits"
	"sync"
	"sync/atomic"
)

// The sketch's shape.
const (
	// tinyRows is the number of independent counter rows. Four is the usual
	// depth: the estimate is the smallest of the four counters a key hashes to,
	// so a key is only overestimated when it collides in all four rows at once.
	tinyRows = 4
	// tinyCountersPerWord is how many four-bit counters a word holds.
	tinyCountersPerWord = 16
	// tinyMaxCount is what a four-bit counter saturates at.
	tinyMaxCount = 0xf
	// tinyMinCounters and tinyMaxCounters bound the sketch. The floor keeps a
	// small cache's estimates from being pure collision; the ceiling keeps the
	// sketch under half a megabyte whatever capacity is configured, because a
	// frequency sketch that does not fit in cache defeats its own purpose.
	tinyMinCounters = 1 << 10
	tinyMaxCounters = 1 << 20
	// tinySampleFactor sets how many admissions and reads pass before every
	// counter is halved, as a multiple of the counter count.
	tinySampleFactor = 10
	// tinyHalveMask keeps the low three bits of every four-bit counter after a
	// right shift, which halves all sixteen counters in a word at once.
	tinyHalveMask = 0x7777777777777777
)

// TinyLFU admits an entry only when it looks more popular than the entry it
// would displace.
//
// The frequency estimate comes from a count-min sketch: four rows of four-bit
// counters, a key incrementing one counter per row and its estimate being the
// smallest of the four. That costs half a byte per counter instead of a map
// entry per key, which is what makes it affordable to keep frequencies for keys
// that are not in the cache, and keeping frequencies for keys that are not in
// the cache is the entire trick. A policy can only compare residents; an
// admission filter can compare a candidate against a resident, and so can
// refuse to let a scan of keys nobody will ask for again evict a working set.
//
// The doorkeeper in front of the sketch is a small bloom filter, and it is
// there because most keys in a real trace are requested exactly once. A key's
// first sighting sets a bit in the doorkeeper and never touches the sketch, so
// the sketch's counters are spent on keys that came back rather than on the long
// tail that did not, and the estimate for a key seen once is one without a
// counter having been used at all.
//
// The sketch is halved periodically. Frequency without decay records the past
// rather than predicting the future, and a cache whose admission filter never
// forgets holds whatever was popular when it was warmed.
//
// It is safe for concurrent use and takes no lock on the counting path:
// counters are updated with compare-and-swap and the doorkeeper with an atomic
// or, so recording a read costs a handful of atomics on lines chosen by the key.
// The lock is taken only to halve the counters, which happens once every
// tinySampleFactor times the counter count.
type TinyLFU struct {
	// sketch is tinyRows rows laid end to end, each of wordsPerRow words.
	sketch      []atomic.Uint64
	door        []atomic.Uint64
	seeds       [tinyRows]uint64
	wordsPerRow uint64
	counterMask uint64
	doorMask    uint64
	sampleSize  int64

	additions atomic.Int64
	resetMu   sync.Mutex
}

// NewTinyLFU returns a TinyLFU admission filter.
//
// It reads cfg.Capacity as a hint at the number of entries the store will hold
// and ignores cfg.Samples. A capacity expressed as a cost rather than as an
// entry count overestimates that number, which costs memory for the sketch and
// nothing else, and the ceiling bounds how much. cfg.Seed makes the sketch's
// collisions reproducible, which is what lets a hit-ratio regression be
// investigated rather than merely observed.
func NewTinyLFU(cfg Config) *TinyLFU {
	counters := uint64(tinyMinCounters)
	if cfg.Capacity > tinyMinCounters {
		counters = nextPow2(uint64(min(cfg.Capacity, tinyMaxCounters)))
	}

	t := &TinyLFU{
		wordsPerRow: counters / tinyCountersPerWord,
		counterMask: counters - 1,
		// The doorkeeper is given twice as many bits as there are counters, so
		// that its false-positive rate stays low enough for the first-sighting
		// filter to mean something.
		doorMask:   counters*2 - 1,
		sampleSize: int64(counters) * tinySampleFactor,
	}
	t.sketch = make([]atomic.Uint64, tinyRows*t.wordsPerRow)
	t.door = make([]atomic.Uint64, counters*2/64)

	seed := cfg.Seed
	if seed == 0 {
		seed = newRand(0).Uint64()
	}

	count2 := uint64(tinyRows)
	for r := uint64(0); r < count2; r++ {

		t.seeds[r] = mix(seed + r*0x9e3779b97f4a7c15 + 1)

	}

	return t
}

// nextPow2 rounds up to a power of two, so that a counter index is a mask
// rather than a division.
func nextPow2(n uint64) uint64 {
	if n&(n-1) == 0 {
		return n
	}
	return 1 << bits.Len64(n)
}

// Record counts one sighting of a key.
//
// The store calls it for every read and for every write, hit or miss, because
// the filter's job is to know how often a key is asked for and not how often it
// was found.
func (t *TinyLFU) Record(id uint64) {
	if !t.knock(id) {
		// A first sighting stays in the doorkeeper. Spending sketch counters on
		// the keys that are never asked for twice is what fills a sketch with
		// noise.
		return
	}

	count3 := uint64(tinyRows)
	for r := uint64(0); r < count3; r++ {

		t.increment(r, t.slot(r, id))

	}

	t.maybeReset()
}

// Admit reports whether the candidate is worth the victim.
//
// The candidate is recorded first, because the miss that led here is itself a
// request for that key. Without counting it a candidate seen for the first time
// has an estimate of zero, loses to every resident, and the cache freezes with
// whatever it happened to be holding when it filled.
//
// Costs are weighed against frequencies by cross-multiplication, so that an
// entry ten times the size has to look ten times as popular to displace one.
// A tie goes to the incumbent, which is what makes a scan of unseen keys bounce
// off a cache of keys seen once.
func (t *TinyLFU) Admit(id uint64, cost int64, victim uint64, victimCost int64) bool {
	t.Record(id)

	// The estimates are at most fifteen, so clamping the costs well below the
	// square root of the range leaves the products far from overflowing.
	const maxCost = 1 << 48
	c := min(max(cost, 1), maxCost)
	vc := min(max(victimCost, 1), maxCost)

	return int64(t.Estimate(id))*vc > int64(t.Estimate(victim))*c
}

// Estimate returns the filter's guess at how often a key has been asked for.
//
// It is the smallest of the key's counters, plus one when the doorkeeper has
// seen the key, since a first sighting is a sighting that never reached the
// counters.
func (t *TinyLFU) Estimate(id uint64) uint32 {
	est := uint32(tinyMaxCount)

	count4 := uint64(tinyRows)
	for r := uint64(0); r < count4; r++ {

		if c := t.count(r, t.slot(r, id)); c < est {
			est = c
		}

	}

	if t.seen(id) {
		est++
	}
	return est
}

// Name identifies the filter.
func (t *TinyLFU) Name() string { return "tinylfu" }

// slot returns the counter index a key occupies in one row.
func (t *TinyLFU) slot(row, id uint64) uint64 {
	return mix(id^t.seeds[row]) & t.counterMask
}

// increment raises one counter, stopping at saturation.
//
// A lost update under contention is acceptable here and a torn one is not,
// which is why this is a compare-and-swap loop over a whole word rather than an
// add: sixteen counters share a word, and an add would carry into the
// neighbouring counter when this one saturated.
func (t *TinyLFU) increment(row, slot uint64) {
	w := &t.sketch[row*t.wordsPerRow+slot/tinyCountersPerWord]
	shift := (slot % tinyCountersPerWord) * 4
	for {
		old := w.Load()
		if (old>>shift)&tinyMaxCount == tinyMaxCount {
			return
		}
		if w.CompareAndSwap(old, old+(1<<shift)) {
			return
		}
	}
}

// count reads one counter.
func (t *TinyLFU) count(row, slot uint64) uint32 {
	w := t.sketch[row*t.wordsPerRow+slot/tinyCountersPerWord].Load()
	return uint32((w >> ((slot % tinyCountersPerWord) * 4)) & tinyMaxCount)
}

// doorBits returns the two bit positions a key occupies in the doorkeeper.
func (t *TinyLFU) doorBits(id uint64) (uint64, uint64) {
	h := mix(id)
	return h & t.doorMask, mix(h) & t.doorMask
}

// seen reports whether the doorkeeper has a key's bits set.
func (t *TinyLFU) seen(id uint64) bool {
	a, b := t.doorBits(id)
	return t.door[a/64].Load()&(1<<(a%64)) != 0 &&
		t.door[b/64].Load()&(1<<(b%64)) != 0
}

// knock records a sighting in the doorkeeper and reports whether the key had
// already been seen, in which case the sighting belongs in the sketch.
func (t *TinyLFU) knock(id uint64) bool {
	a, b := t.doorBits(id)
	oldA := atomutil.OrUint64(&t.door[a/64], 1<<(a%64))
	oldB := atomutil.OrUint64(&t.door[b/64], 1<<(b%64))
	return oldA&(1<<(a%64)) != 0 && oldB&(1<<(b%64)) != 0
}

// maybeReset halves every counter and empties the doorkeeper once enough
// sightings have accumulated.
//
// Increments that race with a reset are lost, which is a rounding error in a
// structure whose whole purpose is to be approximate, and paying for a lock on
// the counting path to prevent it would cost far more than the accuracy is
// worth.
func (t *TinyLFU) maybeReset() {
	if t.additions.Add(1) < t.sampleSize {
		return
	}

	t.resetMu.Lock()
	defer t.resetMu.Unlock()
	if t.additions.Load() < t.sampleSize {
		return
	}

	for i := range t.sketch {
		i := i
		{
			w := &t.sketch[i]
			for {
				old := w.Load()
				if w.CompareAndSwap(old, (old>>1)&tinyHalveMask) {
					break
				}
			}
		}
	}
	for i := range t.door {
		i := i
		{
			t.door[i].Store(0)
		}
	}
	t.additions.Store(0)
}
