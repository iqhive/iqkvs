package rmk

import "github.com/iqhive/iqkvs/memory/internal/pages"

// The two slot identifiers that name no payload.
//
// A slot's identifier carries its state, so a slot is eight bytes and needs no
// separate presence byte. Zero is free for the empty state because
// [pages.Vector] never issues it, and the all-ones value is free for the
// tombstone because [maxShardEntries] keeps the largest issued identifier well
// below it.
const (
	idEmpty uint32 = 0
	idDead  uint32 = ^uint32(0)
)

// The bounds on one shard's index.
//
// A slot holds a 32-bit identifier, so a shard addresses at most 2^32 payload
// slots, and the load bound leaves a quarter of them free. Both numbers are
// stated and enforced rather than assumed unreachable: an identifier that
// wrapped would name another key's payload and return its value rather than
// fail, which is the kind of defect that never surfaces as a crash.
const (
	// maxSlots is the number of slots a 32-bit identifier can address.
	maxSlots = 1 << 32
	// maxShardEntries is what the load bound leaves of that.
	maxShardEntries = maxSlots - maxSlots/4

	// maxPreallocEntries bounds what an ExpectedEntries hint may reserve per
	// shard.
	//
	// A hint is a hint. The arena reserves eight bytes an entry from it, so
	// sizing straight from the hint made a large one a crash: a billion asks
	// for eight gigabytes before a key is written, past about two to the
	// forty-fifth the allocation panics, and past two to the sixtieth the
	// product wraps and the table is built silently tiny. Every sibling engine
	// feeds this field to a map hint, where none of that happens.
	//
	// Four million an entry reserves at most thirty-two megabytes a shard. A
	// larger store still works; it grows into it.
	maxPreallocEntries = 4 << 20
	// minSlots is the smallest index, so that a table that is written to at
	// all does not rebuild its index for its first few keys.
	minSlots = 16
)

// slot is one index entry: a fingerprint and the dense identifier of the
// payload it names.
//
// Eight bytes, so eight slots share a cache line and a linear probe walks
// memory the prefetcher has already fetched. The fingerprint is what keeps the
// probe inside that line: a slot whose fingerprint differs is rejected without
// touching the payload vector or the arena, which is where the cache misses
// are.
type slot struct {
	// tag is the fingerprint, taken from the hash bits the slot index does not
	// use. It filters; it never decides. A key comparison against the arena is
	// what confirms a hit, so two keys sharing a tag cost one comparison and
	// never a wrong answer.
	tag uint32
	// id is the payload identifier, or [idEmpty] or [idDead].
	id uint32
}

// index is an immutable open-addressed map from a key's hash to the dense
// identifier of its payload.
//
// It is rebuilt, never written, once published: a structural write clones the
// slots, changes the clone and publishes it, so a reader holding an older index
// keeps probing exactly what it probed before. That is what makes a read need
// no lock, no reference count and no write to shared memory.
//
// Probing is linear over slots rather than over groups of eight. The structure
// this index is part of resolves a hit through two more dependent loads, into
// the payload vector and then into the arena, so shortening the probe by a
// group test would shorten the cheapest part of the read. A linear probe over
// eight-byte slots also makes backward-shift deletion unnecessary: a delete
// leaves a tombstone, and tombstones here cannot accumulate without bound the
// way a tombstoned table's usually do, because the only thing that creates one
// is the removal of a live slot, and the load bound counts live and dead slots
// together.
type index struct {
	// slots is the table, always a power of two in length so that the home
	// slot is a mask rather than a division.
	slots []slot
	// mask turns a hash into a slot index.
	mask uint64
	// live is the number of slots naming a payload.
	live int
	// dead is the number of tombstones, which occupy slots without naming a
	// payload and so count against the load bound exactly as live slots do.
	dead int
}

// tagOf returns the fingerprint of a hash.
//
// It takes the top 32 bits, while the home slot takes the low bits, so the two
// use disjoint parts of the hash. Sharing bits would make every key that lands
// in one slot share most of its fingerprint, and the fingerprint would reject
// nothing.
//
// The shard is chosen from the top bits as well, so within one shard a tag
// carries thirty-two bits less the shard count rather than a full thirty-two.
// That is twenty-six bits at the default shard count, which rejects everything
// a probe will ever meet; the alternative, taking the tag from the middle,
// would collide with the home slot as soon as an index grew past sixteen
// million slots, and that is the collision that costs a key comparison on
// every probe.
func tagOf(h uint64) uint32 { return uint32(h >> 32) }

// slotsFor returns the power-of-two slot count whose load bound admits n
// entries.
func slotsFor(n int) int {
	if n > maxShardEntries {
		n = maxShardEntries
	}
	// The bound keeps a quarter of the slots free, so n entries need n plus a
	// third of n slots, and the plus one covers the rounding.
	need := n + n/3 + 1
	slots := minSlots
	for slots < need && slots < maxSlots {
		slots *= 2
	}
	return slots
}

// newIndex returns an empty index sized to hold n entries without rebuilding.
func newIndex(n int) *index {
	slots := slotsFor(n)
	//nolint:gosec // slotsFor returns a power of two between minSlots and maxSlots, so the conversion cannot wrap.
	return &index{slots: make([]slot, slots), mask: uint64(slots) - 1}
}

// full reports whether one more entry would breach the load bound.
//
// The bound is three quarters, counting tombstones, and it is what guarantees
// every probe meets an empty slot and stops. Without it a full table would
// probe for ever rather than answer.
func (x *index) full() bool { return (x.live+x.dead+1)*4 > len(x.slots)*3 }

// clone returns an independent copy, which is the only way a structural write
// changes anything: the published index is never written.
func (x *index) clone() *index {
	next := &index{slots: make([]slot, len(x.slots)), mask: x.mask, live: x.live, dead: x.dead}
	copy(next.slots, x.slots)
	return next
}

// place stores id at the first slot on h's probe path that names no payload.
//
// It writes, so it may only be called on an index no reader can see: one that
// [index.clone] or [newIndex] has just produced. The caller must have made room
// first, because the load bound is what makes this terminate.
//
// Reusing a tombstone is safe here even though the key is a different one: a
// tombstone means "no key here, keep probing", so every probe that passed
// through this slot before still passes through it, and the key that now sits
// here is found by its own probe because this is the first free slot on it.
func (x *index) place(h uint64, id uint32) {
	i := h & x.mask

	for remaining := len(x.slots); remaining > 0; remaining-- {

		switch x.slots[i].id {
		case idEmpty:
			x.live++
		case idDead:
			x.live++
			x.dead--
		default:
			i = (i + 1) & x.mask
			continue
		}
		x.slots[i] = slot{tag: tagOf(h), id: id}
		return

	}

	panic("iqkvs: rmk: no free slot, so the index load bound has been broken")
}

// remove turns the slot at pos into a tombstone.
//
// Like [index.place] it writes, so it may only be called on an unpublished
// clone. A tombstone rather than an empty slot, because emptying the slot would
// end the probe of any key whose sequence runs through it, and that key would
// become unreachable while still occupying a payload slot.
func (x *index) remove(pos int) {
	x.slots[pos].id = idDead
	x.live--
	x.dead++
}

// bytes returns the memory the index occupies, for the statistics.
func (x *index) bytes() int64 { return int64(len(x.slots)) * int64(slotBytes) }

// slotBytes is the size of a slot, stated here so that the statistics do not
// depend on a layout the compiler chooses. TestIndexSlotLayout pins it.
const slotBytes = 8

// idFor narrows a payload identifier to what a slot holds, refusing the two
// values that name no payload.
//
// [pages.Vector] issues identifiers from one upwards and this package refuses
// to hold more than [maxShardEntries] of them, so neither refusal can happen.
// They are checked anyway, at the one point where the narrowing occurs, because
// a slot holding idDead for a real entry would lose the key silently.
func idFor(id pages.ID) (uint32, bool) {
	if id == 0 || uint32(id) == idDead {
		return 0, false
	}
	return uint32(id), true
}
