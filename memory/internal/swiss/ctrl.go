package swiss

import "math/bits"

// GroupBytes is what one group occupies: the control word and its eight entry
// references, rounded up to the cache line the group is padded to.
//
// It is a constant rather than an unsafe.Sizeof because unsafe is confined to
// internal/unsafeutil in this repository. The layout test pins the group
// against it, so a field added to the group fails a test rather than making
// every size this constant feeds silently wrong.
const GroupBytes = 64

// GroupSize is the number of slots one control word describes.
//
// It is eight because a control value is one byte and a group's control word is
// one 64-bit word: the whole point of the layout is that a probe loads a single
// word and tests every slot in it with ordinary integer arithmetic. Changing it
// would mean changing the word, and there is no wider ordinary integer.
const GroupSize = 8

// ctrlBits is how many bits of a hash a full slot's control value carries.
//
// Seven, because the eighth is spent separating the full state from the two
// markers. Seven bits reject about 127 of every 128 non-matching slots without
// touching the key, which is what keeps a probe inside the group's cache line.
const ctrlBits = 7

// The three control states.
//
// The high bit is the state bit: a full slot has it clear, so its remaining
// seven bits are free to carry hash, and both markers have it set. That single
// bit is why "which slots would take an insert" is one AND rather than a
// comparison per slot, and why a fingerprint, which never has the high bit set,
// can never be mistaken for a marker.
//
// The deleted marker is 0b1111_1110 rather than the other obvious choice so
// that it differs from the empty marker in more than one bit: a control word is
// the one piece of state a corrupted probe would silently follow, and two
// states one bit apart make a single flipped bit indistinguishable from a
// legitimate value.
const (
	ctrlEmpty   uint8 = 0b1000_0000
	ctrlDeleted uint8 = 0b1111_1110
)

// The SWAR constants: one bit per byte lane, in the three positions the byte
// tests need.
const (
	lsbs uint64 = 0x0101010101010101
	low7 uint64 = 0x7f7f7f7f7f7f7f7f
	msbs uint64 = 0x8080808080808080

	// emptyWord is the control word of a group whose eight slots are all empty,
	// and so the value a freshly allocated group is initialised to.
	emptyWord = uint64(ctrlEmpty) * lsbs
)

// ctrlFull returns the control value of a slot holding a key with hash h.
//
// It takes the low seven bits, while the group index takes the bits above them,
// so the two use disjoint parts of the hash. Sharing bits would make every key
// that lands in one group share most of its fingerprint, and the fingerprint
// would stop rejecting anything.
func ctrlFull(h uint64) uint8 { return uint8(h & 0x7f) }

// ctrlAt returns the control value of slot i of the word.
//
// Slot i lives in byte i counting from the least significant end. That is an
// arithmetic definition rather than a memory reinterpretation, so the layout is
// the same on a big-endian machine and no build tag is needed to say so.
func ctrlAt(w uint64, i int) uint8 { return uint8((w >> (uint(i) * 8)) & 0xff) }

// withCtrl returns w with slot i's control value replaced by c.
func withCtrl(w uint64, i int, c uint8) uint64 {
	shift := uint(i) * 8
	return (w &^ (0xff << shift)) | uint64(c)<<shift
}

// matchByte returns a word whose byte i has its high bit set exactly when slot
// i of w holds the control value b, and every other bit clear.
//
// This is the SWAR probe, and the reason this table is faster than a chained
// one: eight slots are tested in five instructions with no branch and no
// comparison per slot. Exclusive-or turns "equals b" into "is zero", and the
// rest detects a zero byte. Adding 0x7f to a byte's low seven bits sets that
// byte's high bit whenever those bits are not all zero, and 0x7f + 0x7f is
// still under 0x100, so no carry ever leaves a byte.
//
// That last property is the reason for this form rather than the shorter
// (x-lsbs) &^ x & msbs, which is one instruction cheaper but borrows across
// byte boundaries: a slot holding b^1 immediately above a slot holding b comes
// back as a match. That is only a wasted key comparison rather than a wrong
// answer, but it is a wasted comparison the caller cannot predict, and it makes
// the encoding's states testable only statistically. One instruction is not
// worth an approximate probe.
func matchByte(w uint64, b uint8) uint64 {
	x := w ^ (lsbs * uint64(b))
	return ^(((x & low7) + low7) | x) & msbs
}

// matchEmpty returns the empty slots of a group.
//
// A probe stops at the first group with an empty slot: an empty slot is proof
// that no later group holds a key whose probe passed through here, which is the
// invariant insertion maintains and deletion is careful to restore.
func matchEmpty(w uint64) uint64 { return matchByte(w, ctrlEmpty) }

// matchDeleted returns the deleted slots of a group.
func matchDeleted(w uint64) uint64 { return matchByte(w, ctrlDeleted) }

// matchFree returns the slots of a group that hold no key, empty and deleted
// alike, which are exactly the slots an insert may claim.
//
// Both markers have the high bit set and no fingerprint does, so this is one
// AND: the state bit was chosen to make the insert path this cheap.
func matchFree(w uint64) uint64 { return w & msbs }

// matchOccupied returns the slots of a group that hold a key.
func matchOccupied(w uint64) uint64 { return ^w & msbs }

// slotIndex returns the lowest slot in a match word, which is the only way a
// match word is ever read: a caller takes the lowest bit, acts on it, clears it
// with m &= m-1 and comes back.
func slotIndex(m uint64) int { return bits.TrailingZeros64(m) >> 3 }
