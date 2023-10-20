package hash

import "hash/maphash"

// mix64Golden is the 64-bit golden ratio, used only to fold the key length into
// the starting state. Any odd constant with a well-spread bit pattern would do:
// its job is to make the length contribute to every bit of the state before the
// first byte is read, not to mix, which is Mix64's job.
const mix64Golden = 0x9e3779b97f4a7c15

// Mix64Hasher adapts Mix64, the splitmix64 finaliser, to the Hasher interface.
//
// What it is for: keys whose bytes are already uniformly distributed. That
// means keys that are integers, so that all the entropy sits in one word and
// only needs spreading, and keys that are already the output of a hash, such as
// a digest or a content address, where a second full hash would be wasted work.
// For those, this is the least work anything in this package can do: two
// multiplies and three shifts per word, no table, no secret, and no memory
// touched beyond the key itself.
//
// What it is not for: general string keys. It is a bit finaliser, not a message
// schedule. It has never been analysed as a string hash, it consumes the key
// eight bytes at a time through a function designed to finalise one word rather
// than to absorb many, and its published guarantee, that it is a bijection on
// 64 bits, says nothing whatsoever about keys longer than eight bytes. It has
// no published test vectors as a byte-string hash because it is not one.
//
// It implements Hasher so that the criterion 3 bake-off can measure the
// floor: whatever a real hash costs above this is what the store pays for
// handling arbitrary keys. A caller who reaches for it should be able to say
// which of the two cases above their keys fall into.
type Mix64Hasher struct {
	// seed is retained so that a store can record it alongside a persisted
	// image and reconstruct the same hasher later.
	seed uint64
}

// NewMix64Hasher returns a hasher with a randomly chosen seed.
//
// The seed shifts the mapping between processes, which is worth having, but it
// is not flood resistance: an attacker who learns one output can invert Mix64
// and recover the seed, because the finaliser is a bijection with no secret
// state beyond it. Keys that an attacker chooses belong on a real hash.
func NewMix64Hasher() Mix64Hasher {
	return NewMix64HasherSeeded(maphash.String(maphash.MakeSeed(), "iqkvs/hash/mix64"))
}

// NewMix64HasherSeeded returns a hasher with a caller-chosen seed, for callers
// that need hashing to be reproducible across runs.
func NewMix64HasherSeeded(seed uint64) Mix64Hasher { return Mix64Hasher{seed: seed} }

// Seed returns the seed in use, so that a store can record it alongside a
// persisted image.
func (h Mix64Hasher) Seed() uint64 { return h.seed }

// Uint64 hashes an integer key, which is the case this type exists for. It is
// one seed exclusive-or and one finaliser, with no length handling and no loop.
func (h Mix64Hasher) Uint64(x uint64) uint64 { return Mix64(x ^ h.seed) }

// String returns the hash of s.
func (h Mix64Hasher) String(s string) uint64 { return mix64Hash(s, h.seed) }

// Bytes returns the hash of b.
func (h Mix64Hasher) Bytes(b []byte) uint64 { return mix64Hash(b, h.seed) }

// mix64Hash absorbs a key eight bytes at a time.
//
// Mix64 is a bijection, so chaining it over exclusive-ors of the input loses no
// entropy from any single word, and the length is folded in first so that a key
// and a longer key that begins with it start from different states. That is the
// whole construction, and stating it plainly is also the argument against using
// it on adversarial keys: there is no secret in the chain and no round beyond
// the finaliser itself.
func mix64Hash[T byteSource](d T, seed uint64) uint64 {
	n := len(d)
	h := seed ^ uint64(n)*mix64Golden
	i := 0
	for ; i+8 <= n; i += 8 {
		h = Mix64(h ^ readLE64(d, i))
	}
	if i < n {
		// The tail is assembled a byte at a time because a partial word cannot
		// be read as a word without reading past the end of the key. Packing
		// it most significant byte first is arbitrary, but it is fixed, so the
		// result does not depend on the machine's byte order.
		var tail uint64
		for ; i < n; i++ {
			tail = tail<<8 | uint64(d[i])
		}
		h = Mix64(h ^ tail)
	}
	return Mix64(h)
}
