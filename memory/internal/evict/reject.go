package evict

import (
	"sync"
	"sync/atomic"
)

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
