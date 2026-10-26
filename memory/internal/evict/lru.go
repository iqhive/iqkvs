package evict

import (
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
	switch l.tail {
	case lruNil:
		l.head = i
	default:
		l.nodes[l.tail].next = i
	}
	l.tail = i
}

// unlinkLocked takes node i out of the order without freeing it.
func (l *LRU) unlinkLocked(i int32) {
	prev, next := l.nodes[i].prev, l.nodes[i].next
	switch prev {
	case lruNil:
		l.head = next
	default:
		l.nodes[prev].next = next
	}
	switch next {
	case lruNil:
		l.tail = prev
	default:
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
