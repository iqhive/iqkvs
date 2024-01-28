package rcu

import (
	"runtime"
	"sync/atomic"
)

// reserveYields is how many times Reserve offers the processor to somebody else
// before it gives up on the slots it has and allocates another one.
//
// The wait is worth making at all because the usual reason every slot is
// spoken for is a reader that is a few instructions from releasing one, and a
// ring that allocated on the first refusal would grow to the number of readers
// that ever overlapped a publication rather than to the number that ever held
// a generation for any length of time. The wait has to be bounded because the
// reader it is waiting for may be the caller itself, or a goroutine that is
// blocked behind a lock the caller holds, and those two cases are the whole of
// the deadlock this bound exists to make impossible. Sixteen yields is long
// enough for a reader that is running to finish a lookup and short enough that
// a caller which is waiting for itself notices in microseconds.
const reserveYields = 16

// Ring is a ring of three generations that recycles their storage, and that
// allocates a further generation rather than wait when all of them are held.
//
// The zero value is not usable; call NewRing. One writer publishes at a time,
// any number of readers hold guards concurrently, and no operation waits for a
// reader for longer than the handful of yields reserveYields allows. The
// package documentation carries the argument for why a reader never observes a
// generation that has been reused.
type Ring[T any] struct {
	// published is the token of the current generation. It sits on its own
	// cache line because every reader loads it twice per acquisition while the
	// writer stores to it, and a writer's store into a line readers are
	// spinning on is the cost the padding buys off.
	published atomic.Uint64

	// extra names the slots the ring allocated because a writer needed one
	// while all three of its own were held. It shares the published token's
	// line because a reader loads it only for a token that names one of those
	// slots, and that reader has just loaded the token from this line anyway.
	//
	// The slice only ever grows, and the slot at a given index never changes
	// once it is there, which is what lets a reader turn a token it loaded some
	// time ago into the slot that token named. Growing it costs a copy of a
	// slice of pointers, which happens only when a generation has been held
	// long enough to outlast the yields in Reserve.
	extra atomic.Pointer[[]*Slot[T]]
	_     [CacheLine - 16]byte

	slots [Slots]Slot[T]

	// alloc builds a payload for a slot that has never held one. It is called
	// once per slot, which is Slots times for a ring nobody starves and once
	// more for every generation a starved writer had to add.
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

// slot returns the slot an index names, or nil if this ring has no such slot.
//
// The three the ring was built with are answered from the array itself, which
// is every acquisition that is not overlapping a starved writer, so the common
// path is a comparison and an address rather than a load. A slot's index is
// fixed for the life of the ring and the extra slots are only ever appended, so
// an index that named a slot once names the same slot for ever, which is what a
// reader holding a token from some time ago depends on.
func (r *Ring[T]) slot(index uint64) *Slot[T] {
	if index < Slots {
		return &r.slots[index]
	}
	extra := r.extra.Load()
	if extra == nil {
		return nil
	}
	index -= Slots
	if index >= uint64(len(*extra)) {
		return nil
	}
	return (*extra)[index]
}

// TryReserve claims a free slot for the next generation and reports whether it
// found one. It fails when every slot is in use: one holds the published
// generation and the rest are still spoken for by readers. It never allocates a
// slot, so it is also the question "is this ring being starved", which is what
// a caller with something better to do than wait wants to know.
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
	count := uint64(Slots)
	if extra := r.extra.Load(); extra != nil {
		count += uint64(len(*extra))
	}
	start := r.next.Load()

	count2 := count
	for offset := uint64(0);
	// The wrap is a subtraction rather than a modulo because the count is
	// no longer a constant the compiler can turn into a multiplication, and
	// a division here would be a real instruction on the write path bought
	// for nothing: both operands are already less than the count.
	offset < count2; offset++ {

		index := start + offset
		if index >= count {
			index -= count
		}
		s := r.slot(index)
		if !s.state.CompareAndSwap(slotFree, slotOwned) {
			continue
		}
		next := index + 1
		if next == count {
			next = 0
		}
		r.next.Store(next)
		if s.value.Load() == nil {
			s.value.Store(r.alloc())
		}
		return s, true

	}

	return nil, false
}

// Reserve claims a free slot, allocating one if every slot the ring has is
// still in use after it has offered the processor to somebody else
// reserveYields times.
//
// It must not wait indefinitely, however tempting it is for a ring that exists
// to bound its memory. The generations it would be waiting for are released by
// readers, and a reader that writes what it reads is inside the caller's
// callback with a guard held, so the writer it is blocked behind is waiting for
// the guard the reader cannot drop until the write it is blocked on completes.
// Two goroutines in that pattern used to stall for ever, one of them spinning
// on a processor so that the runtime's own deadlock detector never fired.
// Allocating instead costs one generation, and only in the case where waiting
// would have been unbounded, which is also the case worth reporting: the
// allocation count is the measure of how long readers hold generations for.
func (r *Ring[T]) Reserve() *Slot[T] {
	for yields := 0; ; yields++ {
		if s, ok := r.TryReserve(); ok {
			return s
		}
		if yields < reserveYields {
			runtime.Gosched()
			continue
		}
		if s, ok := r.grow(); ok {
			return s
		}
		// Either another writer grew the ring first, in which case the next
		// attempt to reserve has a slot to find, or the index space is full,
		// which needs more live generations than the machine has memory for.
		runtime.Gosched()
	}
}

// grow adds a slot to the ring and returns it already reserved, or reports
// failure if another writer grew the ring first or the index space is full.
//
// The slot is claimed before it is published to the ring so that no other
// writer can take it, and the ring never gives a slot back, because an index
// that stopped naming the slot it once named would send a reader holding an
// older token to a generation that token never described. The slots it adds
// join the rotation like any other, so a ring that grew under load recycles
// what it grew rather than leaving a copy of an old generation in a corner.
func (r *Ring[T]) grow() (*Slot[T], bool) {
	old := r.extra.Load()
	count := 0
	if old != nil {
		count = len(*old)
	}
	index := uint64(Slots + count)
	if index > indexMask {
		return nil, false
	}
	s := &Slot[T]{index: index}
	s.state.Store(slotOwned)

	grown := make([]*Slot[T], 0, count+1)
	if old != nil {
		grown = append(grown, *old...)
	}
	grown = append(grown, s)
	if !r.extra.CompareAndSwap(old, &grown) {
		return nil, false
	}
	// The payload is built after the slot is in the ring rather than before, so
	// that a writer which lost the race above has not paid for a generation
	// nobody will use. Nothing can read the slot in between: it is owned, so no
	// other writer may take it, and only the publication that follows can send
	// a reader to it.
	s.value.Store(r.alloc())
	return s, true
}

// Generations returns how many payloads this ring is holding alive.
//
// It is the ring's own count of the memory it keeps reachable. Three is the
// warm figure. A ring never gives a payload back: a slot's payload is built on
// its first reservation and recycled from then on, and the slots a starved
// writer adds are appended and never removed, so every payload this ring has
// ever built is still reachable from it and the collector still marks all of
// them. That makes this the number a caller reporting garbage-collector cost
// has to multiply by, rather than the three slots the ring starts with.
//
// A caller that reports the figure on a hot path will want a counter of its own
// rather than this walk; what this is for is holding such a counter to the ring
// it stands for, so that a ring which ever began releasing payloads is caught
// by a failing test rather than by a report that flatters the caller. Heap has
// no counterpart: a heap's superseded generations are live for exactly as long
// as readers hold them and the collector has not yet swept them, which is not a
// number anybody can read.
func (r *Ring[T]) Generations() int {
	n := 0
	for i := range r.slots {
		i := i
		{
			if r.slots[i].value.Load() != nil {
				n++
			}
		}
	}
	if extra := r.extra.Load(); extra != nil {
		for _, s := range *extra {
			s := s
			{
				if s.value.Load() != nil {
					n++
				}
			}
		}
	}
	return n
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
	if s == nil || r.slot(s.index) != s {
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
	r.published.Store(token(nextGeneration(prev), s.index))
	if prev == 0 {
		return nil
	}
	return r.slot(prev & indexMask)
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
	if r.slot(s.index) != s {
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
		// The load of the token orders this lookup: a slot the ring grew was
		// added before the token that names it was published, so a reader that
		// sees such a token sees the slot as well, and an index the ring has
		// published is one it never takes back.
		s := r.slot(tok & indexMask)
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
	r.slot(tok & indexMask).state.Add(dropGuard)
}
