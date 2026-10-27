// This file is ported from github.com/iqhive/iqhash v1.0.2 (commit 5ccb2796),
// which is licensed under the Apache License, Version 2.0: its iqhash.go,
// methods.go and read.go, the module's portable core. The port is licensed
// under Apache-2.0 as well.
//
// Copyright (c) 2026 IQ Hive Limited
//
// SPDX-License-Identifier: Apache-2.0

package hash

import (
	"hash/maphash"
	"math/bits"
)

// The constants of the key schedule, from the module this file is ported from.
const (
	// iqWhiten is exclusive-ored into a seed before anything is drawn from
	// it. It is the first 64 bits of the fractional part of pi.
	iqWhiten = 0x243f6a8885a308d3
	// iqGolden is the 64-bit golden ratio, the increment of the splitmix64
	// stream the key words are drawn from.
	iqGolden = 0x9e3779b97f4a7c15
	// iqMinOnes and iqMaxOnes bound the number of bits set in a key word.
	iqMinOnes = 24
	iqMaxOnes = 40
)

// iqKeys holds the words derived from a seed, under the names the module's
// design gives them.
type iqKeys struct {
	// a masks the first word of a key of 9 to 16 bytes, and h the high half
	// of the product of every key of 16 bytes or fewer.
	a, h uint64
	// m and q are indexed by the length of a key of 16 bytes or fewer. m[n]
	// multiplies the one word of a key of n <= 8 bytes and masks the second
	// word of a longer one; q[n] masks the low half of the product. Nothing
	// here is indexed by the bytes of a key.
	m, q [17]uint64
	// k[0..15] mask the operands of the multiplies of a key of 17 bytes or
	// more, k[16] and k[17] are the values its two running words start from,
	// and k[18] is the odd multiplier through which its length enters.
	k [19]uint64
}

// IQHash hashes with iqhash, in pure Go.
//
// It is ported from github.com/iqhive/iqhash v1.0.2, and its digests are that
// release's bit for bit: NewIQHashSeeded(s) gives every key the digest the
// module's NewSeeded(s) gives it, for every seed. The module's v1.0.0 and
// v1.0.1 compute the same function. TestIQHashVectors pins that with the
// module's own test vectors, TestIQHashVerificationDigest with the one number
// that folds 257 seeds and every length up to 255 bytes together, and
// TestIQHashMatchesReference with the module's reference implementation of its
// design.
//
// It is a candidate for criterion 3 for its short-key path. A key of 16
// bytes or fewer is at most two reads and two 64 by 64 to 128-bit multiplies
// in sequence, with no loop and no table: the first multiplies a key of up to
// eight bytes, read as one word, by a key word chosen by the key's length, or
// a longer key's two words against each other under two key words, one of
// them chosen by the length; the second folds the halves of that product
// against each other under two more, the low half's also chosen by the
// length. The length of a key of 17 bytes or more enters through a multiply by
// a secret odd key word rather than an exclusive-or, so that no choice of key
// bytes can cancel a difference in length. A key of 17 to 128 bytes is read as
// 16-byte chunks taken in turn from the front and from the back, each folded
// under its own key words and independent of the others, and one fold joins
// them. A longer key runs four lanes, absorbing 32 bytes at a time into two of
// them and then the other two, so that several multiplies are in flight at
// once, and reads its last 32 bytes under key words of their own.
//
// The port differs from the module in three respects, none of which touches
// the digest of any seed. It has no integer entry point, because Hasher has
// none and the generic store selects its integer route by type; the module's
// Uint64 is its eight-byte path, which String and Bytes take here for an
// eight-byte key. NewIQHash draws its seed as every random constructor in this
// package does. And where the module generates String and Bytes as two copies
// of one method body, so that every key is hashed with no call beyond the
// method's own, here, as for every hasher in this package, the body is one
// generic function instantiated twice and each method calls it. What decision
// point 14 measures is therefore this port and not the module's own methods.
//
// The zero IQHash is not ready for use: its key words are all zero, and it
// hashes badly. Build one with NewIQHash or NewIQHashSeeded.
type IQHash struct {
	// u holds what an eight-byte key needs, m[8], h and q[8], side by side at
	// the head of the hasher, so that such a key reads them together rather
	// than from three places across it. It is the module's layout, which puts
	// the words there for its integer entry point; this port has none, but its
	// eight-byte path reads them.
	u [3]uint64
	// iqKeys is the key words, derived from the seed once per hasher.
	// Deriving them costs far more than hashing a short key, which is why
	// this type holds them rather than the seed alone, and why it is used
	// through a pointer: the words are read from one place and never copied.
	iqKeys
	// empty is the digest of the empty key, which depends on the seed alone.
	empty uint64
	// seed is retained so that a store can record it alongside a persisted
	// image and reconstruct the same hasher later.
	seed uint64
}

// NewIQHash returns a hasher with a randomly chosen seed.
//
// The seed is drawn from maphash, which the runtime seeds from the operating
// system, so two hashers in one process differ and a key set that floods one
// does not travel. The module draws its random seed from crypto/rand instead;
// how a random seed is drawn is not part of the digest, and this package draws
// every random seed the same way.
func NewIQHash() *IQHash {
	return NewIQHashSeeded(maphash.String(maphash.MakeSeed(), "iqkvs/hash/iqhash"))
}

// NewIQHashSeeded returns a hasher with a caller-chosen seed, for callers that
// need hashing to be reproducible across runs. It trades flood resistance for
// reproducibility, so it is not the default. Every uint64 is a valid seed,
// zero included.
func NewIQHashSeeded(seed uint64) *IQHash {
	h := &IQHash{iqKeys: iqExpand(seed), seed: seed}
	h.u = [3]uint64{h.m[8], h.h, h.q[8]}
	h.empty = iqFold(h.h, h.q[0])
	return h
}

// Seed returns the seed in use, so that a store can record it alongside a
// persisted image. Whoever knows the seed can choose keys that collide, so it
// belongs with the image and nowhere a key's author can read it.
func (h *IQHash) Seed() uint64 { return h.seed }

// String returns the hash of s.
func (h *IQHash) String(s string) uint64 { return iqhash(s, h) }

// Bytes returns the hash of b.
func (h *IQHash) Bytes(b []byte) uint64 { return iqhash(b, h) }

// iqExpand derives the key words from a seed.
//
// The seed is whitened first, so that seeds which differ by the stream's
// increment do not share key words shifted by one place. Each word is then
// drawn from a splitmix64 stream, Mix64 being its finaliser, and redrawn until
// between 24 and 40 of its bits are set. That rules out zero, and every other
// low-weight value, as a key word: a mask is exclusive-ored with data before a
// multiply, and a mask that ordinary data (zero bytes, small integers) could
// equal would let that data zero the multiply and erase what it carries.
//
// The words that multiply, each m[n] and the length multiplier k[18], are
// drawn until they are odd as well. An odd multiplier makes the low half of a
// product a one-to-one function of the word it multiplies; an even one would
// leave that word's top bits to the high half alone. The words are drawn in
// the order the module draws them, a and h, then m[n] and q[n] for each n in
// turn, then k[0] to k[18], and any other order is a different function.
func iqExpand(seed uint64) (k iqKeys) {
	x := Mix64(seed ^ iqWhiten)
	next := func() uint64 {
		for {
			x += iqGolden
			v := Mix64(x)
			if c := bits.OnesCount64(v); c >= iqMinOnes && c <= iqMaxOnes {
				return v
			}
		}
	}
	odd := func() uint64 {
		for {
			if v := next(); v&1 == 1 {
				return v
			}
		}
	}
	k.a, k.h = next(), next()
	for n := range k.m {
		k.m[n], k.q[n] = odd(), next()
	}
	for i := range 18 {
		k.k[i] = next()
	}
	k.k[18] = odd()
	return k
}

// iqFold multiplies two words to 128 bits and returns the two halves
// exclusive-ored together. It is the hash's only mixing step: one MUL on amd64,
// one MUL and UMULH pair on arm64.
func iqFold(a, b uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	return hi ^ lo
}

// iqhash is the algorithm for every key length. It is the body of the module's
// String and Bytes methods, which are one body generated twice, and it keeps
// that body's shape: each length class ends in a return of its own, and the
// rarest classes leave first, which is the order the module found mispredicts
// least on keys of mixed length.
func iqhash[T byteSource](s T, h *IQHash) uint64 {
	n := len(s)
	if n <= 16 {
		if n >= 4 {
			if n >= 8 {
				if n != 8 {
					// 9..16 bytes: two words, overlapping in the middle.
					hi, lo := bits.Mul64(readLE64(s, 0)^h.a, readLE64(s, n-8)^h.m[n])
					return iqFold(hi^h.h, lo^h.q[n])
				}
				// 8 bytes: the 4..8 byte word is the key itself, and
				// reading it whole saves the shift and the or.
				hi, lo := bits.Mul64(readLE64(s, 0), h.u[0])
				return iqFold(hi^h.u[1], lo^h.u[2])
			}
			// 4..7 bytes: two 32-bit words, overlapping in the middle.
			hi, lo := bits.Mul64(uint64(readLE32(s, 0))|uint64(readLE32(s, n-4))<<32, h.m[n])
			return iqFold(hi^h.h, lo^h.q[n])
		}
		if n == 0 {
			return h.empty
		}
		// 1..3 bytes: the first, the middle and the last byte. The first
		// and last are shifted and the middle is not, which keeps the word
		// two operations deep behind the reads; (n-1)>>1 is an index the
		// compiler can prove in range, where n>>1 is not.
		a := (uint64(s[0])<<16 | uint64(s[(n-1)>>1])) | uint64(s[n-1])<<8
		hi, lo := bits.Mul64(a, h.m[n])
		return iqFold(hi^h.h, lo^h.q[n])
	}
	// The length enters multiplied by a secret odd key, so that no choice of
	// data can cancel a difference in length.
	ln := uint64(n) * h.k[18]
	if n <= 128 {
		// 17..128 bytes: 16-byte chunks taken in turn from the front and
		// from the back, each folded under its own keys and independent of
		// the others, gathered into x (front) and y (back), and one fold to
		// join them. A product's low half is ready before its high half, so
		// it is the low half that meets the running value first.
		t := s[n-16:]
		hi, lo := bits.Mul64(readLE64(s, 0)^h.k[0], readLE64(s, 8)^h.k[1])
		x := hi ^ (lo ^ h.k[16])
		hi, lo = bits.Mul64(readLE64(t, 0)^h.k[2], readLE64(t, 8)^(h.k[3]^ln))
		y := hi ^ (lo ^ h.k[17])
		if n <= 32 {
			return iqFold(x, y)
		}
		hi, lo = bits.Mul64(readLE64(s, 16)^h.k[4], readLE64(s, 24)^h.k[5])
		x = hi ^ (lo ^ x)
		if n <= 48 {
			return iqFold(x, y)
		}
		t = s[n-32:]
		hi, lo = bits.Mul64(readLE64(t, 0)^h.k[6], readLE64(t, 8)^h.k[7])
		y = hi ^ (lo ^ y)
		if n <= 64 {
			return iqFold(x, y)
		}
		hi, lo = bits.Mul64(readLE64(s, 32)^h.k[8], readLE64(s, 40)^h.k[9])
		x = hi ^ (lo ^ x)
		if n <= 80 {
			return iqFold(x, y)
		}
		t = s[n-48:]
		hi, lo = bits.Mul64(readLE64(t, 0)^h.k[10], readLE64(t, 8)^h.k[11])
		y = hi ^ (lo ^ y)
		if n <= 96 {
			return iqFold(x, y)
		}
		hi, lo = bits.Mul64(readLE64(s, 48)^h.k[12], readLE64(s, 56)^h.k[13])
		x = hi ^ (lo ^ x)
		if n <= 112 {
			return iqFold(x, y)
		}
		t = s[n-64:]
		hi, lo = bits.Mul64(readLE64(t, 0)^h.k[14], readLE64(t, 8)^h.k[15])
		y = hi ^ (lo ^ y)
		return iqFold(x, y)
	}
	// 129 bytes and more: four lanes, each a chain of folds, absorbing 32
	// bytes at a time into two lanes and then the other two. The exit in the
	// middle of the loop is the module's: it keeps the body in two halves of
	// two folds each, which the module found the compiler can hold in
	// registers where four folds in one block cost it a stack slot.
	s0, s1, s2, s3 := h.k[0]^ln, h.k[1], h.k[2], h.k[3]
	p := s
	for len(p) > 32 {
		s0 = iqFold(readLE64(p, 0)^s0, readLE64(p, 8)^h.k[4])
		s1 = iqFold(readLE64(p, 16)^s1, readLE64(p, 24)^h.k[5])
		p = p[32:]
		if len(p) <= 32 {
			break
		}
		s2 = iqFold(readLE64(p, 0)^s2, readLE64(p, 8)^h.k[6])
		s3 = iqFold(readLE64(p, 16)^s3, readLE64(p, 24)^h.k[7])
		p = p[32:]
	}
	// The last 32 bytes of the key, which overlap what the loop absorbed
	// unless the length is a multiple of 32, under keys of their own.
	t := s[n-32:]
	hi, lo := bits.Mul64(readLE64(t, 0)^(s0^s2), readLE64(t, 8)^h.k[8])
	x := hi ^ (lo ^ h.k[16])
	hi, lo = bits.Mul64(readLE64(t, 16)^(s1^s3), readLE64(t, 24)^h.k[9])
	y := hi ^ (lo ^ h.k[17])
	return iqFold(x, y)
}
