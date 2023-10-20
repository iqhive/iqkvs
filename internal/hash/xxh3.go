package hash

import (
	"encoding/binary"
	"hash/maphash"
	"math/bits"
)

// The constants of the XXH3 algorithm, from the reference implementation. They
// are named after the reference so that this file can be read side by side with
// it: xxh3Prime64x1 is XXH_PRIME64_1, xxh3PrimeMx1 is XXH_PRIME_MX1, and so on.
const (
	xxh3Prime32x1 = 0x9E3779B1
	xxh3Prime32x2 = 0x85EBCA77
	xxh3Prime32x3 = 0xC2B2AE3D
	xxh3Prime64x1 = 0x9E3779B185EBCA87
	xxh3Prime64x2 = 0xC2B2AE3D27D4EB4F
	xxh3Prime64x3 = 0x165667B19E3779F9
	xxh3Prime64x4 = 0x85EBCA77C2B2AE63
	xxh3Prime64x5 = 0x27D4EB2F165667C5
	xxh3PrimeMx1  = 0x165667919E3779F9
	xxh3PrimeMx2  = 0x9FB21C651E98DF25
)

// The shape of the algorithm: how long a secret is, how much of it each part of
// the algorithm consumes, and where each part starts reading.
const (
	// xxh3SecretSize is the length of the default secret in bytes.
	xxh3SecretSize = 192
	// xxh3SecretMin is the length of secret the short paths read from, which is
	// less than the whole secret; the last-16-byte mix of the 129 to 240 byte
	// path is positioned relative to it rather than to the end of the secret.
	xxh3SecretMin = 136
	// xxh3Stripe is the width of one accumulation step, chosen to match a
	// 512-bit vector register in the reference implementation.
	xxh3Stripe = 64
	// xxh3StripesPerBlock is how many stripes are accumulated before the
	// accumulators are scrambled, which is what the secret length buys.
	xxh3StripesPerBlock = (xxh3SecretSize - xxh3Stripe) / 8
	// xxh3BlockLen is the number of input bytes consumed between scrambles.
	xxh3BlockLen = xxh3Stripe * xxh3StripesPerBlock
	// xxh3LastAccStart offsets the secret for the final stripe, so that the
	// last stripe of a long input is not keyed the same way as an aligned one.
	xxh3LastAccStart = 7
	// xxh3MergeAccsStart offsets the secret used to fold the eight accumulators
	// into one result.
	xxh3MergeAccsStart = 11
	// xxh3MidStart and xxh3MidLast offset the secret for the rounds of the 129
	// to 240 byte path that follow the first eight.
	xxh3MidStart = 3
	xxh3MidLast  = 17
)

// XXH3 hashes with XXH3, the 64-bit variant, in pure Go.
//
// It is a candidate for criterion 3 because of how much work it exposes
// per round: it consumes 64 bytes at a time through eight independent
// accumulators, so even this scalar transcription keeps eight multiply chains
// in flight and a superscalar machine can retire them in parallel. Short keys
// take a separate path that reads the input twice and multiplies once, so the
// eight-accumulator loop is not a cost the common case pays.
//
// This is a scalar implementation. The reference implementation reaches its
// headline throughput with AVX2 or AVX-512, which the root module cannot use:
// it has no assembly and no dependencies. The bake-off therefore measures what
// portable Go can do, not what the C library can do, and that is the honest
// comparison for this module.
//
// The digest matches the reference implementation, including for a non-zero
// seed, which is what TestXXH3PublishedVectors pins.
type XXH3 struct {
	// base is the default secret. The paths for keys of 240 bytes and shorter
	// read it directly and fold the seed into the key material as they go,
	// which is what the reference implementation does, so a seeded short key
	// and a seeded long key are seeded by different mechanisms.
	base [xxh3SecretSize]byte
	// secret is the seed-derived secret the long path reads. Deriving it once
	// per hasher rather than once per call is the whole reason this type holds
	// state: the derivation is 24 additions over 192 bytes, which would swamp
	// the cost of hashing a short key.
	secret [xxh3SecretSize]byte
	// seed is retained so that a store can record it alongside a persisted
	// image and reconstruct the same hasher later.
	seed uint64
}

// NewXXH3 returns a hasher with a randomly chosen seed.
//
// The seed is drawn from maphash, which the runtime seeds from the operating
// system, so two hashers in one process differ and a key set that floods one
// does not travel.
func NewXXH3() *XXH3 {
	return NewXXH3Seeded(maphash.String(maphash.MakeSeed(), "iqkvs/hash/xxh3"))
}

// NewXXH3Seeded returns a hasher with a caller-chosen seed, for callers that
// need hashing to be reproducible across runs. It trades flood resistance for
// reproducibility, so it is not the default.
func NewXXH3Seeded(seed uint64) *XXH3 {
	h := &XXH3{base: xxh3DefaultSecret(), seed: seed}
	h.secret = h.base
	// A zero seed leaves the secret alone, which is what makes a zero-seeded
	// XXH3 identical to the unseeded XXH3_64bits of the reference.
	if seed != 0 {

		count2 := xxh3SecretSize / 16
		for i := 0; i < count2; i++ {

			lo := binary.LittleEndian.Uint64(h.base[16*i:]) + seed
			hi := binary.LittleEndian.Uint64(h.base[16*i+8:]) - seed
			binary.LittleEndian.PutUint64(h.secret[16*i:], lo)
			binary.LittleEndian.PutUint64(h.secret[16*i+8:], hi)

		}

	}
	return h
}

// Seed returns the seed in use, so that a store can record it alongside a
// persisted image.
func (h *XXH3) Seed() uint64 { return h.seed }

// String returns the hash of s.
func (h *XXH3) String(s string) uint64 { return xxh3Hash(s, h.seed, &h.base, &h.secret) }

// Bytes returns the hash of b.
func (h *XXH3) Bytes(b []byte) uint64 { return xxh3Hash(b, h.seed, &h.base, &h.secret) }

// xxh3DefaultSecret returns the 192-byte default secret of XXH3.
//
// It is a function rather than a package-level array because a package-level
// table is package-level state whether or not anyone means to write to it
// . Callers keep the result in the hasher, so the array is built
// once per hasher and never on the hot path.
func xxh3DefaultSecret() [xxh3SecretSize]byte {
	return [xxh3SecretSize]byte{
		0xb8, 0xfe, 0x6c, 0x39, 0x23, 0xa4, 0x4b, 0xbe, 0x7c, 0x01, 0x81, 0x2c, 0xf7, 0x21, 0xad, 0x1c,
		0xde, 0xd4, 0x6d, 0xe9, 0x83, 0x90, 0x97, 0xdb, 0x72, 0x40, 0xa4, 0xa4, 0xb7, 0xb3, 0x67, 0x1f,
		0xcb, 0x79, 0xe6, 0x4e, 0xcc, 0xc0, 0xe5, 0x78, 0x82, 0x5a, 0xd0, 0x7d, 0xcc, 0xff, 0x72, 0x21,
		0xb8, 0x08, 0x46, 0x74, 0xf7, 0x43, 0x24, 0x8e, 0xe0, 0x35, 0x90, 0xe6, 0x81, 0x3a, 0x26, 0x4c,
		0x3c, 0x28, 0x52, 0xbb, 0x91, 0xc3, 0x00, 0xcb, 0x88, 0xd0, 0x65, 0x8b, 0x1b, 0x53, 0x2e, 0xa3,
		0x71, 0x64, 0x48, 0x97, 0xa2, 0x0d, 0xf9, 0x4e, 0x38, 0x19, 0xef, 0x46, 0xa9, 0xde, 0xac, 0xd8,
		0xa8, 0xfa, 0x76, 0x3f, 0xe3, 0x9c, 0x34, 0x3f, 0xf9, 0xdc, 0xbb, 0xc7, 0xc7, 0x0b, 0x4f, 0x1d,
		0x8a, 0x51, 0xe0, 0x4b, 0xcd, 0xb4, 0x59, 0x31, 0xc8, 0x9f, 0x7e, 0xc9, 0xd9, 0x78, 0x73, 0x64,
		0xea, 0xc5, 0xac, 0x83, 0x34, 0xd3, 0xeb, 0xc3, 0xc5, 0x81, 0xa0, 0xff, 0xfa, 0x13, 0x63, 0xeb,
		0x17, 0x0d, 0xdd, 0x51, 0xb7, 0xf0, 0xda, 0x49, 0xd3, 0x16, 0x55, 0x26, 0x29, 0xd4, 0x68, 0x9e,
		0x2b, 0x16, 0xbe, 0x58, 0x7d, 0x47, 0xa1, 0xfc, 0x8f, 0xf8, 0xb8, 0xd1, 0x7a, 0xd0, 0x31, 0xce,
		0x45, 0xcb, 0x3a, 0x8f, 0x95, 0x16, 0x04, 0x28, 0xaf, 0xd7, 0xfb, 0xca, 0xbb, 0x4b, 0x40, 0x7e,
	}
}

// xxh3Secret64 returns the little-endian 64-bit word of the secret at offset i.
func xxh3Secret64(s *[xxh3SecretSize]byte, i int) uint64 {
	return binary.LittleEndian.Uint64(s[i:])
}

// xxh3Secret32 returns the little-endian 32-bit word of the secret at offset i.
func xxh3Secret32(s *[xxh3SecretSize]byte, i int) uint32 {
	return binary.LittleEndian.Uint32(s[i:])
}

// xxh3Hash is the whole algorithm, split by length exactly as the reference
// splits it. The four paths are genuinely different functions rather than one
// loop with special cases, because the cost of hashing a 12-byte key is
// dominated by how few instructions the short path can get away with.
func xxh3Hash[T byteSource](d T, seed uint64, base, secret *[xxh3SecretSize]byte) uint64 {
	switch n := len(d); {
	case n <= 16:
		return xxh3Len0to16(d, seed, base)
	case n <= 128:
		return xxh3Len17to128(d, seed, base)
	case n <= 240:
		return xxh3Len129to240(d, seed, base)
	default:
		return xxh3Long(d, secret)
	}
}

// xxh3MulFold multiplies two words and folds the 128-bit product onto itself.
//
// This is where the algorithm's diffusion comes from: a 64 by 64 multiply
// spreads every input bit across the whole product, and folding the halves
// together keeps both.
func xxh3MulFold(a, b uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	return hi ^ lo
}

// xxh3Avalanche is the finaliser of the XXH3 paths.
func xxh3Avalanche(h uint64) uint64 {
	h ^= h >> 37
	h *= xxh3PrimeMx1
	h ^= h >> 32
	return h
}

// xxh64Avalanche is the finaliser XXH3 inherits from XXH64 for the shortest
// keys, where the input has too few bits for the cheaper avalanche to spread.
func xxh64Avalanche(h uint64) uint64 {
	h ^= h >> 33
	h *= xxh3Prime64x2
	h ^= h >> 29
	h *= xxh3Prime64x3
	h ^= h >> 32
	return h
}

// xxh3Rrmxmx finalises the 4 to 8 byte path. The two rotations before the first
// multiply matter because such a key contributes at most 64 bits and they are
// not evenly spread across the word.
func xxh3Rrmxmx(h, n uint64) uint64 {
	h ^= bits.RotateLeft64(h, 49) ^ bits.RotateLeft64(h, 24)
	h *= xxh3PrimeMx2
	h ^= (h >> 35) + n
	h *= xxh3PrimeMx2
	return h ^ h>>28
}

// xxh3Mix16 folds 16 bytes of input against 16 bytes of secret, with the seed
// added to one half and subtracted from the other so that a seed cannot cancel
// out of the pair.
func xxh3Mix16[T byteSource](d T, i int, s *[xxh3SecretSize]byte, so int, seed uint64) uint64 {
	return xxh3MulFold(
		readLE64(d, i)^(xxh3Secret64(s, so)+seed),
		readLE64(d, i+8)^(xxh3Secret64(s, so+8)-seed),
	)
}

// xxh3Len0to16 hashes a key of 16 bytes or fewer.
func xxh3Len0to16[T byteSource](d T, seed uint64, s *[xxh3SecretSize]byte) uint64 {
	n := len(d)
	switch {
	case n > 8:
		flip1 := (xxh3Secret64(s, 24) ^ xxh3Secret64(s, 32)) + seed
		flip2 := (xxh3Secret64(s, 40) ^ xxh3Secret64(s, 48)) - seed
		lo := readLE64(d, 0) ^ flip1
		hi := readLE64(d, n-8) ^ flip2
		// The two eight-byte reads overlap for a key of 9 to 15 bytes, so the
		// length is mixed in as well; without it the middle bytes of a 9-byte
		// key and a 10-byte key would contribute identically.
		return xxh3Avalanche(uint64(n) + bits.ReverseBytes64(lo) + hi + xxh3MulFold(lo, hi))
	case n >= 4:
		// Swapping the halves of the seed here stops a caller who controls the
		// seed's low word from steering the keyed value. Reversing the whole
		// word after masking off the high half is the same operation as the
		// reference's 32-bit byte swap shifted up: the four low bytes land in
		// the high half, reversed, and the rest is zero.
		seed ^= bits.ReverseBytes64(seed & 0xffffffff)
		flip := (xxh3Secret64(s, 8) ^ xxh3Secret64(s, 16)) - seed
		input := uint64(readLE32(d, n-4)) + uint64(readLE32(d, 0))<<32
		return xxh3Rrmxmx(input^flip, uint64(n))
	case n > 0:
		// Three bytes at most, positioned so that a permutation of the same
		// bytes lands in different byte lanes of the word.
		c1, c2, c3 := uint64(d[0]), uint64(d[n>>1]), uint64(d[n-1])
		combined := c1<<16 | c2<<24 | c3 | uint64(n)<<8
		flip := uint64(xxh3Secret32(s, 0)^xxh3Secret32(s, 4)) + seed
		return xxh64Avalanche(combined ^ flip)
	default:
		return xxh64Avalanche(seed ^ xxh3Secret64(s, 56) ^ xxh3Secret64(s, 64))
	}
}

// xxh3Len17to128 hashes a key of 17 to 128 bytes as up to eight overlapping
// 16-byte mixes, which is why it needs no loop and no length-dependent branch
// beyond the three nested comparisons.
func xxh3Len17to128[T byteSource](d T, seed uint64, s *[xxh3SecretSize]byte) uint64 {
	n := len(d)
	acc := uint64(n) * xxh3Prime64x1
	if n > 32 {
		if n > 64 {
			if n > 96 {
				acc += xxh3Mix16(d, 48, s, 96, seed)
				acc += xxh3Mix16(d, n-64, s, 112, seed)
			}
			acc += xxh3Mix16(d, 32, s, 64, seed)
			acc += xxh3Mix16(d, n-48, s, 80, seed)
		}
		acc += xxh3Mix16(d, 16, s, 32, seed)
		acc += xxh3Mix16(d, n-32, s, 48, seed)
	}
	acc += xxh3Mix16(d, 0, s, 0, seed)
	acc += xxh3Mix16(d, n-16, s, 16, seed)
	return xxh3Avalanche(acc)
}

// xxh3Len129to240 hashes a key of 129 to 240 bytes. The first eight rounds are
// avalanched before the rest are added, which stops the accumulator from
// growing linearly with the input across the whole range.
func xxh3Len129to240[T byteSource](d T, seed uint64, s *[xxh3SecretSize]byte) uint64 {
	n := len(d)
	acc := uint64(n) * xxh3Prime64x1

	count3 := 8
	for i := 0; i < count3; i++ {

		acc += xxh3Mix16(d, 16*i, s, 16*i, seed)

	}

	acc = xxh3Avalanche(acc)
	for i := 8; i < n/16; i++ {
		acc += xxh3Mix16(d, 16*i, s, 16*(i-8)+xxh3MidStart, seed)
	}
	acc += xxh3Mix16(d, n-16, s, xxh3SecretMin-xxh3MidLast, seed)
	return xxh3Avalanche(acc)
}

// xxh3Long hashes a key longer than 240 bytes through eight accumulators.
//
// The accumulators are independent, which is the point: eight multiply chains
// run in parallel on a superscalar machine, so throughput is bounded by issue
// width rather than by multiply latency.
func xxh3Long[T byteSource](d T, s *[xxh3SecretSize]byte) uint64 {
	acc := [8]uint64{
		xxh3Prime32x3, xxh3Prime64x1, xxh3Prime64x2, xxh3Prime64x3,
		xxh3Prime64x4, xxh3Prime32x2, xxh3Prime64x5, xxh3Prime32x1,
	}
	n := len(d)
	// The last stripe is always processed separately and always ends at the
	// last byte, so the block count is taken over n-1 rather than n. A key of
	// exactly one block is therefore one partial block, not one whole one.
	blocks := (n - 1) / xxh3BlockLen

	count4 := blocks
	for i := 0; i < count4; i++ {

		xxh3Accumulate(&acc, d, i*xxh3BlockLen, s, xxh3StripesPerBlock)
		xxh3Scramble(&acc, s)

	}

	stripes := ((n - 1) - xxh3BlockLen*blocks) / xxh3Stripe
	xxh3Accumulate(&acc, d, blocks*xxh3BlockLen, s, stripes)
	// The final stripe re-reads bytes the loop above has already consumed when
	// the length is not a multiple of 64. It is keyed from a deliberately
	// misaligned point in the secret so that those bytes are not mixed twice
	// the same way.
	xxh3Accumulate512(&acc, d, n-xxh3Stripe, s, xxh3SecretSize-xxh3Stripe-xxh3LastAccStart)
	return xxh3MergeAccs(&acc, s, uint64(n)*xxh3Prime64x1)
}

// xxh3Accumulate consumes count stripes, advancing through the secret by eight
// bytes per stripe so that consecutive stripes are keyed differently.
func xxh3Accumulate[T byteSource](acc *[8]uint64, d T, off int, s *[xxh3SecretSize]byte, count int) {

	count5 := count
	for i := 0; i < count5; i++ {

		xxh3Accumulate512(acc, d, off+i*xxh3Stripe, s, i*8)

	}

}

// xxh3Accumulate512 consumes one 64-byte stripe.
//
// Each lane adds its raw input word to its neighbour's accumulator and the
// product of the two halves of its keyed word to its own. The crossover is what
// stops the eight lanes from being eight independent 8-byte hashes.
func xxh3Accumulate512[T byteSource](acc *[8]uint64, d T, off int, s *[xxh3SecretSize]byte, so int) {

	count6 := 8
	for i := 0; i < count6; i++ {

		val := readLE64(d, off+8*i)
		key := val ^ xxh3Secret64(s, so+8*i)
		acc[i^1] += val
		acc[i] += (key & 0xffffffff) * (key >> 32)

	}

}

// xxh3Scramble breaks up the accumulators between blocks, so that the additions
// above cannot accumulate a bias over a long input.
func xxh3Scramble(acc *[8]uint64, s *[xxh3SecretSize]byte) {

	count7 := 8
	for i := 0; i < count7; i++ {

		v := acc[i]
		v ^= v >> 47
		v ^= xxh3Secret64(s, xxh3SecretSize-xxh3Stripe+8*i)
		v *= xxh3Prime32x1
		acc[i] = v

	}

}

// xxh3MergeAccs folds the eight accumulators into one result, pairwise, through
// the same 128-bit multiply the short paths use.
func xxh3MergeAccs(acc *[8]uint64, s *[xxh3SecretSize]byte, start uint64) uint64 {
	result := start

	count8 := 4
	for i := 0; i < count8; i++ {

		result += xxh3MulFold(
			acc[2*i]^xxh3Secret64(s, xxh3MergeAccsStart+16*i),
			acc[2*i+1]^xxh3Secret64(s, xxh3MergeAccsStart+16*i+8),
		)

	}

	return xxh3Avalanche(result)
}
