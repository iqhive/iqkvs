package evict

import (
	"math/rand"
	"sync"
	"sync/atomic"
)

// lruNil is the null link. The list is built from indices into one array rather
// than from pointers, so that a million tracked entries add no pointers for the
// garbage collector to trace: the design reports GC pointers per entry
// for every layout, and a pointer-based list would put two of them on each.
const lruNil int32 = -1

// lruNode is one entry's place in the recency order.
//
// Twenty-four bytes and no pointers, which is the reason for the int32 links: a
// pair of pointers would make it thirty-two bytes and give the collector two
// more edges per entry. TestLRUNodeLayout pins it, and pins that the links stay
// adjacent so that an unlink touches one cache line.
type lruNode struct {
	id   uint64
	cost int64
	prev int32
	next int32
}

// LRU discards the entry that was read longest ago, exactly.
//
// It is the correctness reference for the approximate policies: whatever
// ApproxLRU loses in hit ratio by sampling, it loses against this. It is also
// the policy the bake-off expects to lose on throughput, and it is here to
// quantify by how much.
//
// A read costs an exclusive lock, six writes to unlink the node and relink it at
// the head of the order, and the cache misses those writes take. Every read is
// a write, so reads do not scale: one hot key read by thirty-two goroutines
// moves the same three cache lines between thirty-two cores, and the store's
// read path becomes a queue. That is not a flaw in this implementation; it is
// what exact recency costs, and it is the number the sampled policies are
// measured against.
type LRU struct {
	mu    sync.Mutex
	nodes []lruNode
	index map[uint64]int32
	free  []int32
	// head is the least recently used end, which is where eviction takes from;
	// tail is the most recently used.
	head int32
	tail int32

	cost atomic.Int64
	n    atomic.Int64
}

// NewLRU returns an exact least-recently-used policy. It uses no field of cfg.
func NewLRU(_ Config) *LRU {
	return &LRU{index: make(map[uint64]int32), head: lruNil, tail: lruNil}
}

// Insert records an entry at the most recently used end.
func (l *LRU) Insert(id uint64, cost int64) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if i, ok := l.index[id]; ok {
		l.cost.Add(cost - l.nodes[i].cost)
		l.nodes[i].cost = cost
		return
	}

	i := l.allocLocked()
	l.nodes[i].id = id
	l.nodes[i].cost = cost
	l.index[id] = i
	l.pushBackLocked(i)
	l.cost.Add(cost)
	l.n.Add(1)
}

// Access moves the entry to the most recently used end.
func (l *LRU) Access(id uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()

	i, ok := l.index[id]
	if !ok || i == l.tail {
		return
	}
	l.unlinkLocked(i)
	l.pushBackLocked(i)
}

// Remove records a deletion or an expiry.
func (l *LRU) Remove(id uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if i, ok := l.index[id]; ok {
		l.dropLocked(i)
	}
}

// Evict discards from the least recently used end until need is freed.
func (l *LRU) Evict(need int64) []uint64 {
	if need <= 0 {
		return nil
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	var (
		victims []uint64
		freed   int64
	)
	for freed < need && l.head != lruNil {
		i := l.head
		freed += l.nodes[i].cost
		victims = append(victims, l.nodes[i].id)
		l.dropLocked(i)
	}
	return victims
}

// allocLocked returns a free node index, reusing an evicted one where possible
// so that a store at a steady size stops allocating.
func (l *LRU) allocLocked() int32 {
	if n := len(l.free); n > 0 {
		i := l.free[n-1]
		l.free = l.free[:n-1]
		return i
	}
	l.nodes = append(l.nodes, lruNode{prev: lruNil, next: lruNil})
	// The table only ever grows to the high-water mark of live entries, because
	// an evicted node's index goes on the free list, so the width of a link is
	// the width of the store's entry count. Two billion nodes would be fifty-one
	// gigabytes of links before a single key or value, which is why the links
	// are int32 in the first place.
	return int32(len(l.nodes) - 1) //nolint:gosec // bounded by the store's entry count, as above
}

// pushBackLocked links node i at the most recently used end.
func (l *LRU) pushBackLocked(i int32) {
	l.nodes[i].prev = l.tail
	l.nodes[i].next = lruNil
	if l.tail == lruNil {
		l.head = i
	} else {
		l.nodes[l.tail].next = i
	}
	l.tail = i
}

// unlinkLocked takes node i out of the order without freeing it.
func (l *LRU) unlinkLocked(i int32) {
	prev, next := l.nodes[i].prev, l.nodes[i].next
	if prev == lruNil {
		l.head = next
	} else {
		l.nodes[prev].next = next
	}
	if next == lruNil {
		l.tail = prev
	} else {
		l.nodes[next].prev = prev
	}
	l.nodes[i].prev = lruNil
	l.nodes[i].next = lruNil
}

// dropLocked removes node i from the policy entirely.
func (l *LRU) dropLocked(i int32) {
	l.cost.Add(-l.nodes[i].cost)
	l.n.Add(-1)
	delete(l.index, l.nodes[i].id)
	l.unlinkLocked(i)
	l.nodes[i].id = 0
	l.nodes[i].cost = 0
	l.free = append(l.free, i)
}

// Len returns the number of entries tracked.
func (l *LRU) Len() int { return int(l.n.Load()) }

// Cost returns the combined cost of those entries.
func (l *LRU) Cost() int64 { return l.cost.Load() }

// Name identifies the policy.
func (l *LRU) Name() string { return "lru" }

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
