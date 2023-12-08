package evict

import (
	"sync"
	"sync/atomic"
)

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
