package rcu

import "sync/atomic"

// CacheLine is the coherence granule the padding in this package is measured
// against. It is 64 bytes on every architecture the module targets, and the
// layout tests pin it so that a machine with a wider line is a deliberate
// change rather than a silent regression.
const CacheLine = 64

// Slots is the number of generations a Ring holds without allocating another.
// The package documentation explains why the number is three and not two or
// four, and why a ring that is starved past that adds a slot rather than wait.
const Slots = 3

// The state word of a slot encodes ownership in its lowest bit and the number
// of guards holding the slot in the rest, so that a free slot is exactly a word
// of zero and can be claimed with one compare and swap.
const (
	slotFree   = 0
	slotOwned  = 1
	guardUnit  = 2
	guardShift = 1

	// Atomic addition is the only read-modify-write the standard library offers
	// on an unsigned word, so a decrement is the two's complement of the amount
	// to subtract.
	dropGuard = ^uint64(guardUnit - 1)
)

// The published token packs the index of the slot holding the current
// generation into its lowest bits and the generation number into the rest. The
// generation number is what makes a token unique, so a reader that sees the
// same token twice knows the slot did not change underneath it.
//
// Sixteen bits of index is far more than the three slots a ring starts with,
// because a starved ring adds slots and every one of them has to be nameable by
// a token. It is also more than any ring can plausibly reach: an index is spent
// only by a generation that was held while the writer wanted to publish twice,
// and a table with sixty-five thousand of those has run out of memory long
// before it runs out of indexes.
//
// That leaves forty-eight bits for the generation number, which is what stops a
// reader's recheck from being fooled. The right measure of those bits is not
// how long a process runs. It is how long one reader can be off the processor
// between loading the token and rechecking it, because the recheck is fooled
// only if the token has returned to the value that reader loaded, and the token
// returns to a value only after the counter has wrapped all the way round. Two
// to the forty-eight publications on one ring is three hundred and twenty-six
// days at ten million publications a second, so a reader would have to be
// descheduled for the better part of a year, on a ring being published to at
// that rate throughout, before its recheck could accept a slot that had moved.
//
// An earlier version of this comment said eight hundred years, which is the
// figure for eleven thousand publications a second rather than ten million. The
// conclusion survives the correction, and forty-eight bits stay, because the
// only place to take more bits from is the index and the index is what a
// starved ring spends: a ring that runs out of indexes cannot grow, and a
// writer that cannot grow the ring is back in the unbounded wait that Reserve
// exists to avoid. Bits that buy a longer descheduling window nobody can reach
// are not worth buying with a bound on liveness.
const (
	indexBits = 16
	indexMask = 1<<indexBits - 1

	genBits = 64 - indexBits
	genMask = 1<<genBits - 1

	// Slots and indexBits are separate decisions with no link the compiler can
	// see, so this declaration supplies one: it fails to compile if a slot
	// index ever stops fitting in the bits the token reserves for it, which
	// would otherwise pack a truncated index and a corrupted generation into a
	// token that nothing checks.
	_ = uint(indexMask + 1 - Slots)

	// The two fields have to fill the word exactly. A gap would leave bits that
	// a generation number could carry and does not, and an overlap would let a
	// generation number reach into the index and rename the slot the token
	// points at. Neither is visible at the point where the packing is written,
	// so both are refused here instead.
	_ = uint(indexBits + genBits - 64)
	_ = uint(64 - indexBits - genBits)
)

// token packs a generation number and a slot index into the word a reader
// rechecks. It is a function rather than a table because the packing is
// arithmetic and a table would be package-level state.
func token(generation, index uint64) uint64 { return (generation&genMask)<<indexBits | index }

// nextGeneration returns the generation number that follows the one packed in
// tok, skipping zero.
//
// Zero is skipped because a token of zero is how the ring says nothing has been
// published, and the generation number wraps: the counter is forty-eight bits
// wide and the publication after the last one it can hold starts again at the
// bottom. A wrap that landed on generation zero in slot zero would produce a
// published word of zero, and every reader would then be told the ring is
// empty, which for a table whose read path expects a published generation is a
// dereference of nothing rather than a stale answer. Skipping one value costs a
// comparison on the publication path and nothing at all on the read path.
func nextGeneration(tok uint64) uint64 {
	gen := (tok>>indexBits + 1) & genMask
	if gen == 0 {
		gen = 1
	}
	return gen
}

// Guard marks a generation in use for the duration of one read.
//
// Acquiring a guard is on the read path, so a guard is one atomic word and
// nothing else: the token of the generation it pins, or zero when it pins
// nothing. The word is atomic rather than plain because a guard may be acquired
// on one goroutine and released on another, which is what a snapshot or a
// long-lived iterator does, and because the race detector then sees the
// handover.
//
// The padding is not decoration. A guard's word is written on every read, so a
// guard that shares a cache line with another reader's guard turns a store into
// a private word into a coherence message between two cores, which is the cost
// this design exists to avoid. Callers that keep guards in an array or a struct
// get one guard to a line as long as the container itself is aligned.
type Guard struct {
	token atomic.Uint64
	_     [CacheLine - 8]byte
}

// Held reports whether the guard currently pins a generation. It exists for
// tests and for leak checks at shutdown, not for the read path.
func (g *Guard) Held() bool { return g.token.Load() != 0 }

// Slot holds one generation and the state that decides when it may be reused.
//
// A slot is fixed at one cache line, and the payload lives behind a pointer
// rather than inline, so that the size of a slot does not depend on the size of
// the generation it carries and two slots never share a line. Sharing would put
// the state word a reader increments in the same line as the state word another
// reader increments, and the whole point of a fixed ring is that those two
// readers do not disturb each other.
type Slot[T any] struct {
	// state is the word the scheme turns on: bit zero for ownership, the rest a
	// guard count, zero for free.
	state atomic.Uint64
	// value is the payload. It is atomic because a Ring fills it lazily on the
	// first reservation of the slot, so the store that fills it is ordered
	// against the loads readers make of it.
	value atomic.Pointer[T]
	// index is where the slot sits in its ring. It never changes after
	// construction, and it is stored rather than derived because deriving it
	// would mean pointer arithmetic.
	index uint64
	_     [CacheLine - 24]byte
}

// Value returns the generation's payload. A writer that has reserved the slot
// may overwrite everything the pointer addresses; a reader holding a guard on
// the slot may only read it, and only until the guard is released.
func (s *Slot[T]) Value() *T { return s.value.Load() }

// Guards returns the number of guards currently holding the slot. It is the
// retention measure criterion 9 asks for: a superseded generation with a
// non-zero count is a generation a reader is still walking.
//
// The count is an upper bound on the readers that go on to read the payload,
// because a reader announces itself on the published generation before it
// rechecks that it is still the published one, and a writer that supersedes and
// retires that generation in between leaves a reader in the count that is a few
// instructions away from dropping out of it. A count of zero is exact: a reader
// never announces itself on a slot the writer has retired.
func (s *Slot[T]) Guards() uint64 { return s.state.Load() >> guardShift }

// Reusable reports whether the slot is free for a writer to take again, which
// means it has been retired and no guard holds it. It describes a Ring slot; a
// Heap slot is reclaimed by the collector and never reports anything useful
// here.
func (s *Slot[T]) Reusable() bool { return s.state.Load() == slotFree }

// announce adds this reader to the slot's guard count unless the slot has been
// retired, and reports whether it did. The condition is what keeps the count
// honest: the published token names a slot that is still owned, so a reader
// that finds an unowned one is holding a token the ring has moved past, and a
// count raised on that slot would tell a writer that a generation nobody is
// walking is still in use.
//
// It is a compare and swap rather than an addition because an addition cannot
// be made conditional. The loop turns only when another reader changed the
// count in between, which is another reader making progress rather than this
// one waiting on anybody.
func (s *Slot[T]) announce() bool {
	for {
		state := s.state.Load()
		if state&slotOwned == 0 {
			return false
		}
		if s.state.CompareAndSwap(state, state+guardUnit) {
			return true
		}
	}
}

// Reclaimer is the operation set a copy-on-write table needs from a
// reclamation strategy. Ring and Heap both satisfy it so that the table is
// written once and criterion 9 is settled by measurement rather than by
// two implementations of the table.
type Reclaimer[T any] interface {
	// Reserve returns a slot the writer may build the next generation in. It
	// may pause briefly for a reader to release one, but it never waits
	// indefinitely: a caller that is itself holding a guard, or that holds a
	// lock the guard's reader needs, would otherwise wait for itself.
	Reserve() *Slot[T]
	// TryReserve returns a slot if one is free, and reports whether it did, so
	// that a writer which has something better to do than wait can do it.
	TryReserve() (*Slot[T], bool)
	// Publish installs a reserved slot as the current generation and returns
	// the slot it superseded, which is nil for the first publication. The
	// caller passes the returned slot to Retire once it will not consult it
	// again.
	Publish(s *Slot[T]) *Slot[T]
	// Retire gives a superseded slot back for reclamation. It does not wait,
	// and it does not free a generation a guard still holds. Retire of nil does
	// nothing, so that the idiom is one line.
	Retire(s *Slot[T])
	// Acquire pins the current generation in g and returns its payload, or nil
	// if nothing has been published yet.
	Acquire(g *Guard) *T
	// Release drops the pin g holds. Releasing a guard that holds nothing does
	// nothing.
	Release(g *Guard)
}
