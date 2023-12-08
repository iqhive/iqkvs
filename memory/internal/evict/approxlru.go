package evict

import (
	"math/rand"
	"sync"
	"sync/atomic"
)

// drainEvery is how many insertions pass before a policy folds its read ring
// into its metadata outside eviction.
//
// Eviction drains first in any case, so this only matters for a store that is
// filling rather than replacing; without it the first eviction after a long
// fill would see only the last stripeful of reads and would treat everything
// else as never read. Sixty-four amortises a drain over enough insertions to
// disappear into the cost of the insertions themselves.
const drainEvery = 64

// approxEntry is one entry's recency.
//
// The timestamp is a logical clock rather than a wall or monotonic time: the
// policy only ever compares two of them, comparing counters is a register
// operation where reading a clock is not, and a counter cannot go backwards
// when the machine's time is adjusted. TestApproxEntryLayout pins the three
// words.
type approxEntry struct {
	id    uint64
	cost  int64
	atime uint64
}

// ApproxLRU discards the oldest of K entries drawn at random.
//
// Sampling replaces the ordering that exact LRU maintains. Drawing five entries
// and evicting the oldest of them picks an entry from roughly the oldest fifth
// of the cache, which for a Zipf workload is nearly as good as picking the
// oldest of all, and it needs no list, no order to maintain and no work on the
// read path beyond recording that the read happened.
//
// A read costs one atomic add and one atomic store into a striped ring, and
// takes no lock: see [readRing]. Recency therefore lags reality by up to one
// drain, and a burst of reads deeper than the ring is partly forgotten. Both
// cost hit ratio and neither costs correctness, which is the trade the bake-off
// is measuring against [LRU].
type ApproxLRU struct {
	ring readRing

	mu      sync.Mutex
	entries []approxEntry
	index   map[uint64]int
	clock   uint64
	inserts int
	rng     *rand.Rand
	k       int

	cost atomic.Int64
	n    atomic.Int64
}

// NewApproxLRU returns a sampled least-recently-used policy. It uses cfg.Samples
// and cfg.Seed, and ignores cfg.Capacity.
func NewApproxLRU(cfg Config) *ApproxLRU {
	return &ApproxLRU{
		index: make(map[uint64]int),
		rng:   newRand(cfg.Seed),
		k:     cfg.samples(),
	}
}

// Insert records an entry as if it had just been read, because it just was
// written, and a policy that admitted entries as cold would evict them before
// anything had a chance to read them.
//
// An overwrite updates the cost and leaves the timestamp where it stood, which
// is what [Policy] requires of every policy here: a rewritten key is not a new
// entry, and this is the only policy whose ordering an overwrite could
// otherwise move. Refreshing it would also make the write path of a store that
// rewrites the same keys look like a read of them, so the bake-off's
// overwrite-existing cell would be measuring a different algorithm here from
// the one it measures everywhere else.
func (a *ApproxLRU) Insert(id uint64, cost int64) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if i, ok := a.index[id]; ok {
		a.cost.Add(cost - a.entries[i].cost)
		a.entries[i].cost = cost
		return
	}

	a.clock++
	a.entries = append(a.entries, approxEntry{id: id, cost: cost, atime: a.clock})
	a.index[id] = len(a.entries) - 1
	a.cost.Add(cost)
	a.n.Add(1)

	a.inserts++
	if a.inserts%drainEvery == 0 {
		a.drainLocked()
	}
}

// Access records a read into the ring and takes no lock.
func (a *ApproxLRU) Access(id uint64) { a.ring.push(id) }

// Remove records a deletion or an expiry.
func (a *ApproxLRU) Remove(id uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if i, ok := a.index[id]; ok {
		a.dropLocked(i)
	}
}

// Evict discards the oldest of K sampled entries until need is freed.
func (a *ApproxLRU) Evict(need int64) []uint64 {
	if need <= 0 {
		return nil
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	a.drainLocked()

	var (
		victims []uint64
		freed   int64
	)
	for freed < need && len(a.entries) > 0 {
		i := a.oldestOfSampleLocked()
		freed += a.entries[i].cost
		victims = append(victims, a.entries[i].id)
		a.dropLocked(i)
	}
	return victims
}

// oldestOfSampleLocked returns the index of the oldest entry among K drawn at
// random, or of the oldest entry outright when there are no more than K.
//
// The draws are made with replacement. Rejecting duplicates would cost a set
// per eviction to raise the effective sample size by a fraction of one entry,
// which is not a trade worth making on the write path.
func (a *ApproxLRU) oldestOfSampleLocked() int {
	if len(a.entries) <= a.k {
		best := 0
		for i := 1; i < len(a.entries); i++ {
			if a.entries[i].atime < a.entries[best].atime {
				best = i
			}
		}
		return best
	}

	best := a.rng.Intn(len(a.entries))

	for remaining := a.k - 1; remaining > 0; remaining-- {

		if i := a.rng.Intn(len(a.entries)); a.entries[i].atime < a.entries[best].atime {
			best = i
		}

	}

	return best
}

// drainLocked folds recorded reads into the entries' timestamps.
func (a *ApproxLRU) drainLocked() {
	a.ring.drain(func(id uint64) {
		if i, ok := a.index[id]; ok {
			a.clock++
			a.entries[i].atime = a.clock
		}
	})
}

// dropLocked removes the entry at index i by moving the last entry into its
// place, which keeps the entries contiguous so that a random index is a random
// entry.
func (a *ApproxLRU) dropLocked(i int) {
	last := len(a.entries) - 1
	a.cost.Add(-a.entries[i].cost)
	a.n.Add(-1)
	delete(a.index, a.entries[i].id)

	if i != last {
		a.entries[i] = a.entries[last]
		a.index[a.entries[i].id] = i
	}
	a.entries = a.entries[:last]
}

// Len returns the number of entries tracked.
func (a *ApproxLRU) Len() int { return int(a.n.Load()) }

// Cost returns the combined cost of those entries.
func (a *ApproxLRU) Cost() int64 { return a.cost.Load() }

// Name identifies the policy.
func (a *ApproxLRU) Name() string { return "approxlru" }
