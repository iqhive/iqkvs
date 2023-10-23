package evict

import (
	"sync"
	"sync/atomic"
)

// fifoEntry is one entry's place in the insertion order.
//
// The cost is duplicated here and in the live map so that eviction can walk the
// queue without a map lookup per entry in the common case; the map remains the
// authority, because an overwrite may change an entry's cost after it was
// queued. TestFIFOEntryLayout pins the two words.
type fifoEntry struct {
	id   uint64
	cost int64
}

// FIFO discards entries in the order they were inserted.
//
// It is the floor of the bake-off. Every other policy costs more in metadata,
// in read-path work or in both, and a policy that cannot beat insertion order
// on hit ratio has no reason to exist. It is also the only policy here that is
// completely indifferent to the workload, which makes it the honest baseline
// for the throughput half of the criterion.
//
// A read costs nothing at all: Access is empty. That is the whole trade. FIFO
// evicts the entry that has been resident longest whether it was read a moment
// ago or never, so a workload with any reuse at all will beat it on hit ratio,
// and no workload will beat it on read throughput.
type FIFO struct {
	mu sync.Mutex
	// q is the insertion order, oldest first. It may hold identifiers that have
	// since been removed or re-inserted; those are skipped during eviction
	// rather than being hunted down at removal time, because removing from the
	// middle of a queue is what a linked list is for and a linked list is what
	// this policy exists to be cheaper than.
	q    []fifoEntry
	head int
	live map[uint64]int64

	cost atomic.Int64
	n    atomic.Int64
}

// NewFIFO returns a first-in-first-out policy. It uses no field of cfg.
func NewFIFO(_ Config) *FIFO {
	return &FIFO{live: make(map[uint64]int64)}
}

// Insert records an entry.
func (f *FIFO) Insert(id uint64, cost int64) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if old, ok := f.live[id]; ok {
		f.live[id] = cost
		f.cost.Add(cost - old)
		return
	}
	f.live[id] = cost
	f.q = append(f.q, fifoEntry{id: id, cost: cost})
	f.cost.Add(cost)
	f.n.Add(1)
	f.compactLocked()
}

// Access records a read, which for this policy is nothing.
func (f *FIFO) Access(uint64) {}

// Remove records a deletion or an expiry.
func (f *FIFO) Remove(id uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if cost, ok := f.live[id]; ok {
		delete(f.live, id)
		f.cost.Add(-cost)
		f.n.Add(-1)
		f.compactLocked()
	}
}

// Evict discards the oldest entries until need is freed.
func (f *FIFO) Evict(need int64) []uint64 {
	if need <= 0 {
		return nil
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	var (
		victims []uint64
		freed   int64
	)
	for freed < need && f.head < len(f.q) {
		e := f.q[f.head]
		f.head++
		cost, ok := f.live[e.id]
		if !ok {
			continue
		}
		delete(f.live, e.id)
		f.cost.Add(-cost)
		f.n.Add(-1)
		freed += cost
		victims = append(victims, e.id)
	}
	f.compactLocked()
	return victims
}

// compactLocked reclaims the queue slots of entries that have left, so that a
// long-running store does not grow a queue of stale entries without bound.
//
// It runs on every write and not only on eviction, because eviction is not the
// only way an entry leaves. A store whose entries all expire or are deleted
// never advances the queue's head at all, so the consumed prefix is empty and
// the stale identifiers are in the middle, which only the rebuild can reach.
// The prefix is still tried first: dropping it is a copy, where the rebuild is
// a map lookup per identifier, and a store that fills to its bound leaves
// almost all of its stale identifiers in the prefix.
func (f *FIFO) compactLocked() {
	f.q, f.head = compact(f.q, f.head)
	if !crowded(len(f.q), len(f.live)) {
		return
	}
	f.q, f.head = squeeze(f.q, f.head,
		func(e fifoEntry) uint64 { return e.id },
		func(id uint64) bool { _, ok := f.live[id]; return ok })
}

// Len returns the number of entries tracked.
func (f *FIFO) Len() int { return int(f.n.Load()) }

// Cost returns the combined cost of those entries.
func (f *FIFO) Cost() int64 { return f.cost.Load() }

// Name identifies the policy.
func (f *FIFO) Name() string { return "fifo" }

// clockEntry is one entry's metadata under the hand.
//
// The reference bit is a whole atomic word rather than a bit in a shared one
// because setting a bit in a shared word is a read-modify-write that two
// readers of unrelated entries would contend for. A word per entry is four
// bytes of metadata to keep reads independent, which is the trade this policy
// is here to test. TestCLOCKEntryLayout pins it.
type clockEntry struct {
	id   uint64
	cost int64
	ref  atomic.Uint32
}

// CLOCK approximates least-recently-used with one reference bit per entry.
//
// A read sets the entry's bit. Eviction sweeps a hand round the entries: an
// entry whose bit is set has its bit cleared and survives, an entry whose bit is
// clear is discarded. An entry therefore has to be missed by a whole sweep to be
// evicted, which approximates recency without maintaining an order, and the
// approximation is the point: exact LRU has to move an entry to the head of a
// list on every read, and this has to store a four in a word.
//
// A read costs one read-lock acquisition, one map lookup and one atomic store.
// The read lock is shared, so readers do not exclude one another, but taking it
// is still a read-modify-write on a line shared by every reader in the store,
// which is the cost that separates this policy from the sampled ones. The map
// lookup is what forces the lock: the hand needs a stable array of entries, and
// finding an entry's place in that array without a lock would need a second
// concurrent map that the store already has.
type CLOCK struct {
	mu    sync.RWMutex
	slots []clockEntry
	index map[uint64]int
	hand  int

	cost atomic.Int64
	n    atomic.Int64
}

// NewCLOCK returns a CLOCK policy. It uses no field of cfg.
func NewCLOCK(_ Config) *CLOCK {
	return &CLOCK{index: make(map[uint64]int)}
}

// Insert records an entry. A new entry arrives with its reference bit clear, so
// that an entry nobody reads is a candidate as soon as the hand reaches it.
func (c *CLOCK) Insert(id uint64, cost int64) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if i, ok := c.index[id]; ok {
		c.cost.Add(cost - c.slots[i].cost)
		c.slots[i].cost = cost
		return
	}
	c.slots = append(c.slots, clockEntry{id: id, cost: cost})
	c.index[id] = len(c.slots) - 1
	c.cost.Add(cost)
	c.n.Add(1)
}

// Access sets the entry's reference bit.
func (c *CLOCK) Access(id uint64) {
	c.mu.RLock()
	if i, ok := c.index[id]; ok {
		c.slots[i].ref.Store(1)
	}
	c.mu.RUnlock()
}

// Remove records a deletion or an expiry.
func (c *CLOCK) Remove(id uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if i, ok := c.index[id]; ok {
		c.dropLocked(i)
	}
}

// Evict sweeps the hand until need is freed.
func (c *CLOCK) Evict(need int64) []uint64 {
	if need <= 0 {
		return nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	var (
		victims []uint64
		freed   int64
	)
	for freed < need && len(c.slots) > 0 {
		i := c.sweepLocked()
		e := &c.slots[i]
		freed += e.cost
		victims = append(victims, e.id)
		c.dropLocked(i)
	}
	return victims
}

// sweepLocked advances the hand to the next entry with a clear reference bit,
// clearing the bits it passes, and returns that entry's index.
//
// The budget is two passes. One pass suffices in theory, because a pass clears
// every bit it does not stop at, but a reader may set a bit behind the hand
// while the sweep is in progress. Two passes make that harmless; a third would
// mean a workload reading faster than the sweep advances, and there the right
// answer is to evict the entry under the hand rather than to spin.
func (c *CLOCK) sweepLocked() int {
	budget := 2*len(c.slots) + 1

	for remaining := budget; remaining > 0; remaining-- {

		if c.hand >= len(c.slots) {
			c.hand = 0
		}
		if c.slots[c.hand].ref.Load() == 0 {
			return c.hand
		}
		c.slots[c.hand].ref.Store(0)
		c.hand++

	}

	if c.hand >= len(c.slots) {
		c.hand = 0
	}
	return c.hand
}

// dropLocked removes the entry at index i by moving the last entry into its
// place, which keeps the entries in one contiguous array without a free list and
// leaves the hand pointing at an entry it has not yet examined.
func (c *CLOCK) dropLocked(i int) {
	last := len(c.slots) - 1
	c.cost.Add(-c.slots[i].cost)
	c.n.Add(-1)
	delete(c.index, c.slots[i].id)

	if i != last {
		// The fields are copied one at a time because a struct assignment would
		// copy the atomic reference bit, which vet rightly forbids.
		c.slots[i].id = c.slots[last].id
		c.slots[i].cost = c.slots[last].cost
		c.slots[i].ref.Store(c.slots[last].ref.Load())
		c.index[c.slots[i].id] = i
	}
	c.slots = c.slots[:last]
}

// Len returns the number of entries tracked.
func (c *CLOCK) Len() int { return int(c.n.Load()) }

// Cost returns the combined cost of those entries.
func (c *CLOCK) Cost() int64 { return c.cost.Load() }

// Name identifies the policy.
func (c *CLOCK) Name() string { return "clock" }

// Reject evicts nothing and refuses the insertion instead.
//
// It exists because eviction is not always acceptable. A store holding sessions,
// leases or deduplication state has no cheap way to recreate what it discards,
// and silently losing an entry there is a correctness bug in the application
// rather than a lower hit ratio. The design's default for a bounded store
// is therefore this one: a write that does not fit fails with ErrCapacity, which
// is a bounded, visible, monitorable outcome, where eviction is an unbounded and
// invisible one.
//
// It is a policy rather than a special case in the store so that the store has
// exactly one code path for capacity, and so that the bake-off can measure what
// the bookkeeping alone costs: the difference between this policy and each of
// the others is that policy's own overhead, with the map accounting held
// constant.
//
// Evict always returns nothing, which the caller reads as the policy reporting
// that it cannot free anything, and answers with ErrCapacity. A read costs
// nothing: Access is empty.
type Reject struct {
	mu   sync.Mutex
	live map[uint64]int64

	cost atomic.Int64
	n    atomic.Int64
}

// NewReject returns a policy that never evicts. It uses no field of cfg.
func NewReject(_ Config) *Reject {
	return &Reject{live: make(map[uint64]int64)}
}

// Insert records an entry the store decided to accept.
func (r *Reject) Insert(id uint64, cost int64) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if old, ok := r.live[id]; ok {
		r.live[id] = cost
		r.cost.Add(cost - old)
		return
	}
	r.live[id] = cost
	r.cost.Add(cost)
	r.n.Add(1)
}

// Access records a read, which for this policy is nothing.
func (r *Reject) Access(uint64) {}

// Remove records a deletion or an expiry, which is the only way an entry leaves
// a store in this mode.
func (r *Reject) Remove(id uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if cost, ok := r.live[id]; ok {
		delete(r.live, id)
		r.cost.Add(-cost)
		r.n.Add(-1)
	}
}

// Evict returns nothing, whatever is asked of it.
func (r *Reject) Evict(int64) []uint64 { return nil }

// Len returns the number of entries tracked.
func (r *Reject) Len() int { return int(r.n.Load()) }

// Cost returns the combined cost of those entries.
func (r *Reject) Cost() int64 { return r.cost.Load() }

// Name identifies the policy.
func (r *Reject) Name() string { return "reject" }
