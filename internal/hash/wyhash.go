package hash

import (
	"hash/maphash"
	"math/bits"
)

// The default secret of wyhash final version 3. The reference implementation
// calls it _wyp and can generate alternatives, but every published test vector
// is stated against these four words, so they are the ones this file uses.
//
// They are constants rather than an array because four named words are not a
// table, and expressing them this way keeps them out of memory entirely: each
// one becomes an immediate in the instruction stream.
const (
	wySecret0 = 0xa0761d6478bd642f
	wySecret1 = 0xe7037ed1a0b428db
	wySecret2 = 0x8ebc6af09c88c6e3
	wySecret3 = 0x589965cc75374cc3
)

// WyHash hashes with wyhash, final version 3, in pure Go.
//
// It is a candidate because of its short-key path, and short keys are the case
// that matters here: a cache key is usually tens of bytes, not thousands. A
// key of 16 bytes or fewer is two reads, one 128-bit multiply and a fold, with
// no loop, no table and no secret to load.
//
// The other side of that is a narrower long-key path than IQHash has. It
// carries three accumulator chains over 48 bytes a round against IQHash's four
// over 64, so it has less independent work to offer a wide machine as keys
// grow, and all of its diffusion comes from the 128-bit multiply, so an
// architecture where that multiply is slow has nothing else to fall back on;
// IQHash leans on the same multiply and has no more to fall back on either,
// which leaves the width of the loop as the difference. Which of those
// trade-offs wins on the machines this module runs on is what criterion 3
// measures, and it measures it end to end rather than here.
//
// The digest matches the reference implementation, which is what
// TestWyHashPublishedVectors pins.
type WyHash struct {
	// seed is retained so that a store can record it alongside a persisted
	// image and reconstruct the same hasher later.
	seed uint64
}

// NewWyHash returns a hasher with a randomly chosen seed.
//
// The seed is drawn from maphash, which the runtime seeds from the operating
// system, so two hashers in one process differ and a key set that floods one
// does not travel.
func NewWyHash() WyHash {
	return NewWyHashSeeded(maphash.String(maphash.MakeSeed(), "iqkvs/hash/wyhash"))
}

// NewWyHashSeeded returns a hasher with a caller-chosen seed, for callers that
// need hashing to be reproducible across runs. It trades flood resistance for
// reproducibility, so it is not the default.
func NewWyHashSeeded(seed uint64) WyHash { return WyHash{seed: seed} }

// Seed returns the seed in use, so that a store can record it alongside a
// persisted image.
func (h WyHash) Seed() uint64 { return h.seed }

// String returns the hash of s.
func (h WyHash) String(s string) uint64 { return wyhash(s, h.seed) }

// Bytes returns the hash of b.
func (h WyHash) Bytes(b []byte) uint64 { return wyhash(b, h.seed) }

// wyMix multiplies two words and folds the 128-bit product onto itself. It is
// the whole of wyhash's mixing: everything else is bookkeeping about which
// bytes to feed it.
func wyMix(a, b uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	return hi ^ lo
}

// wyRead3 reads a key of 1 to 3 bytes into one word.
//
// The three bytes are taken from the ends and the middle rather than in order,
// so that a 1-byte key and a 3-byte key of the same first byte differ before
// the mix rather than relying on the length to separate them.
func wyRead3[T byteSource](d T, n int) uint64 {
	return uint64(d[0])<<16 | uint64(d[n>>1])<<8 | uint64(d[n-1])
}

// wyhash is the reference algorithm, transcribed. The names of the locals
// follow the reference so that the two can be read side by side: seed, see1 and
// see2 are the three parallel accumulator chains of the long path.
func wyhash[T byteSource](d T, seed uint64) uint64 {
	n := len(d)
	// Mixing the seed with the secret before any input is read means a caller
	// who chooses a poor seed, zero say, still starts from a well-spread value.
	seed ^= wyMix(seed^wySecret0, wySecret1)

	var a, b uint64
	switch {
	case n <= 16:
		switch {
		case n >= 4:
			// The two four-byte reads overlap for a key of 4 to 7 bytes. The
			// shift by (n>>3)<<2 is zero below 8 bytes and four above it,
			// which is how one expression covers both cases without a branch.
			a = uint64(readLE32(d, 0))<<32 | uint64(readLE32(d, (n>>3)<<2))
			b = uint64(readLE32(d, n-4))<<32 | uint64(readLE32(d, n-4-((n>>3)<<2)))
		case n > 0:
			a = wyRead3(d, n)
		}
	default:
		i, p := n, 0
		// Three chains rather than one, so that the multiplies of consecutive
		// 48-byte groups do not serialise on each other.
		if i >= 48 {
			see1, see2 := seed, seed
			for i >= 48 {
				seed = wyMix(readLE64(d, p)^wySecret1, readLE64(d, p+8)^seed)
				see1 = wyMix(readLE64(d, p+16)^wySecret2, readLE64(d, p+24)^see1)
				see2 = wyMix(readLE64(d, p+32)^wySecret3, readLE64(d, p+40)^see2)
				p += 48
				i -= 48
			}
			seed ^= see1 ^ see2
		}
		for i > 16 {
			seed = wyMix(readLE64(d, p)^wySecret1, readLE64(d, p+8)^seed)
			i -= 16
			p += 16
		}
		// The tail is the last 16 bytes of the key, which overlap what the
		// loop has already read whenever the length is not a multiple of 16.
		a = readLE64(d, p+i-16)
		b = readLE64(d, p+i-8)
	}

	// The final round folds in the length, so that a key and a longer key
	// sharing its bytes cannot collide through the mixing alone.
	hi, lo := bits.Mul64(a^wySecret1, b^seed)
	return wyMix(lo^wySecret0^uint64(n), hi^wySecret1)
}
