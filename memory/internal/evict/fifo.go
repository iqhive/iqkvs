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
	f.q, f.head = squeeze(f.q, f.head, len(f.live),
		func(e fifoEntry) uint64 { return e.id },
		func(id uint64) bool { _, ok := f.live[id]; return ok })
}

// Len returns the number of entries tracked.
func (f *FIFO) Len() int { return int(f.n.Load()) }

// Cost returns the combined cost of those entries.
func (f *FIFO) Cost() int64 { return f.cost.Load() }

// Name identifies the policy.
func (f *FIFO) Name() string { return "fifo" }
