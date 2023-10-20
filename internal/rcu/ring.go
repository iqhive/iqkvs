package rcu

import (
	"runtime"
	"sync/atomic"
)

// Ring is a fixed ring of three generations that recycles their storage.
//
// The zero value is not usable; call NewRing. One writer publishes at a time,
// any number of readers hold guards concurrently, and no operation other than
// Reserve ever waits. The package documentation carries the argument for why a
// reader never observes a generation that has been reused.
type Ring[T any] struct {
	// published is the token of the current generation. It sits on its own
	// cache line because every reader loads it twice per acquisition while the
	// writer stores to it, and a writer's store into a line readers are
	// spinning on is the cost the padding buys off.
	published atomic.Uint64
	_         [CacheLine - 8]byte

	slots [Slots]Slot[T]

	// alloc builds a payload for a slot that has never held one. It is called
	// at most Slots times over the life of the ring, which is the whole point:
	// once every slot has held a generation the ring allocates nothing.
	alloc func() *T

	// next is the slot the search for a free one starts at. A search that
	// always began at the first slot would let an undisturbed writer alternate
	// between the first two for ever and leave the third cold, so the first
	// publication a reader overlapped would allocate, in a ring that had
	// already reported itself warm. Starting where the last claim left off
	// spends the slots in turn instead, so three publications warm all three.
	//
	// It is atomic rather than plain because a table may publish from a
	// different goroutine each time, and the handover should be visible to the
	// race detector even when the caller serialises publication with something
	// other than a mutex.
	next atomic.Uint64

	// The trailing padding rounds the ring to a whole number of cache lines.
	// Without it the allocator hands rings out on a stride that is not a
	// multiple of a line, so a good half of them would begin half way through
	// one and every hot word in the ring would share its line with the tail of
	// whatever object the allocator placed before it.
	_ [CacheLine - 16]byte
}

// NewRing returns a ring whose payloads are built by alloc, or with new(T) when
// alloc is nil. Payloads are built on first use rather than up front, because a
// table that is never written twice should not pay for three of them.
func NewRing[T any](alloc func() *T) *Ring[T] {
	r := &Ring[T]{alloc: alloc}
	if r.alloc == nil {
		r.alloc = func() *T { return new(T) }
	}
	var index uint64
	for i := range r.slots {
		r.slots[i].index = index
		index++
	}
	return r
}

// TryReserve claims a free slot for the next generation and reports whether it
// found one. It fails when all three slots are in use: one holds the published
// generation and the other two are still spoken for by readers.
//
// A reader never announces itself on a slot the writer has retired, so a slot
// that no reader is walking is not reported as in use. The one exception is a
// reader that announced itself on the published generation and had that
// generation superseded and retired before it rechecked the token: the slot it
// named counts as in use until that reader gets to its recheck and drops its
// guard, which is a few of its own instructions away.
//
// The payload it returns still holds the contents of an older generation. That
// is the recycling: the writer overwrites every field it will later read rather
// than allocating a fresh one.
func (r *Ring[T]) TryReserve() (*Slot[T], bool) {
	start := r.next.Load()

	count := uint64(Slots)
	for offset := uint64(0); offset < count; offset++ {

		index := (start + offset) % Slots
		s := &r.slots[index]
		if !s.state.CompareAndSwap(slotFree, slotOwned) {
			continue
		}
		r.next.Store((index + 1) % Slots)
		if s.value.Load() == nil {
			s.value.Store(r.alloc())
		}
		return s, true

	}

	return nil, false
}

// Reserve claims a free slot, waiting for one if all three are in use. It
// yields rather than spins hot, because the slot it is waiting for is freed by a
// reader that has to be scheduled to do it. A writer must never call Reserve
// while holding a guard, since the guard it holds may be the one it waits for.
func (r *Ring[T]) Reserve() *Slot[T] {
	for {
		if s, ok := r.TryReserve(); ok {
			return s
		}
		runtime.Gosched()
	}
}

// Publish installs a reserved slot as the current generation and returns the
// slot it superseded, or nil for the first publication. The caller retires the
// returned slot once it will not consult it again.
//
// Only one goroutine may publish at a time, which is why the read of the
// previous token needs no compare and swap. It panics on a slot that did not
// come from this ring, on one the writer does not currently hold, and on the
// slot that is already published, because each of those would leave the
// published token naming a slot the ring believes it may hand out again, and a
// panic here is far cheaper to diagnose than the corruption it prevents.
func (r *Ring[T]) Publish(s *Slot[T]) *Slot[T] {
	if s == nil || s.index >= Slots || &r.slots[s.index] != s {
		panic("rcu: Publish of a slot that does not belong to this ring")
	}
	if s.state.Load()&slotOwned == 0 {
		panic("rcu: Publish of a slot that is not reserved")
	}
	prev := r.published.Load()
	if prev != 0 && prev&indexMask == s.index {
		// Publishing the live generation again would make Publish return the
		// slot it was given, and the caller that retires what Publish returns
		// would then retire the generation it had just published.
		panic("rcu: Publish of the slot that is already published")
	}
	r.published.Store(token(prev>>indexBits+1, s.index))
	if prev == 0 {
		return nil
	}
	return &r.slots[prev&indexMask]
}

// Retire hands a superseded slot back for reuse. It never waits: it clears the
// slot's ownership bit, and whichever of Retire and the last Release brings the
// state word to zero is the one that makes the slot free.
//
// Retiring a slot that was never reserved, or retiring one twice, is a
// programming error that would let two writers build in the same slot, so it
// panics rather than corrupting the count in silence. It checks before it
// writes, so a caller that recovers from the panic gets its slot back exactly
// as it was, guards and all.
//
// It also refuses the generation that is currently published, which is the only
// retirement that would leave the published token naming a slot the ring counts
// as free. Every reader takes that token on trust, so the ring keeps the
// invariant itself rather than leaving it to the caller's discipline.
func (r *Ring[T]) Retire(s *Slot[T]) {
	if s == nil {
		return
	}
	if s.index >= Slots || &r.slots[s.index] != s {
		panic("rcu: Retire of a slot that does not belong to this ring")
	}
	if tok := r.published.Load(); tok != 0 && tok&indexMask == s.index {
		panic("rcu: Retire of the generation that is currently published")
	}
	for {
		state := s.state.Load()
		if state&slotOwned == 0 {
			panic("rcu: Retire of a slot that was not reserved or was already retired")
		}
		// The compare and swap turns only when a reader changed the guard count
		// between the load and the attempt, which is a reader making progress
		// rather than this one waiting on anybody.
		if s.state.CompareAndSwap(state, state&^slotOwned) {
			return
		}
	}
}

// Acquire pins the current generation in g and returns its payload, or nil if
// nothing has been published. The returned pointer is valid until the matching
// Release and not one instruction longer.
func (r *Ring[T]) Acquire(g *Guard) *T {
	for {
		tok := r.published.Load()
		if tok == 0 {
			return nil
		}
		s := &r.slots[tok&indexMask]
		if !s.announce() {
			// The slot has been retired, so the token named a generation the
			// ring has already finished with and a fresh load is the only way
			// forward. Announcing anyway would cost this reader nothing, since
			// it is about to fail the recheck regardless, but for as long as it
			// took to get to the recheck it would tell a writer that a
			// generation nobody is walking is still in use.
			continue
		}
		// The recheck is the whole protocol. An unchanged token means the
		// announcement fell inside an interval in which this slot held this
		// generation, so it landed on a slot that could not have been reused.
		if r.published.Load() == tok {
			g.token.Store(tok)
			return s.value.Load()
		}
		s.state.Add(dropGuard)
	}
}

// Release drops the pin g holds. It swaps the token out rather than clearing it
// afterwards, so that releasing a guard twice cannot decrement a count that a
// later acquisition owns.
func (r *Ring[T]) Release(g *Guard) {
	tok := g.token.Swap(0)
	if tok == 0 {
		return
	}
	r.slots[tok&indexMask].state.Add(dropGuard)
}
