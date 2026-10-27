// iqhashReference and iqhashReferenceKeys in this file are ported from
// github.com/iqhive/iqhash v1.0.2 (commit 5ccb2796), from its
// reference_test.go, which is licensed under the Apache License, Version 2.0.
//
// Copyright (c) 2026 IQ Hive Limited
//
// SPDX-License-Identifier: Apache-2.0

package hash

import (
	"encoding/binary"
	"math/bits"
	"math/rand/v2"
	"testing"
)

// iqhashEdgeSeeds returns the seeds the key schedule is checked at: the
// module's own list of edge cases, small and large integers, the stream's
// increment and its negation, the whitening constant, and alternating and
// half-set patterns, all of which are seeds a caller could plausibly choose
// and a schedule could plausibly mishandle.
func iqhashEdgeSeeds() []uint64 {
	g := uint64(iqGolden)
	return []uint64{
		0, 1, 2, 3, 255, 1 << 31, 1 << 32, 1<<63 - 1, 1 << 63, ^uint64(0), ^uint64(0) - 1,
		g, -g, 2 * g,
		iqWhiten,
		0x5555555555555555, 0xaaaaaaaaaaaaaaaa, 0x00000000ffffffff, 0xffffffff00000000,
		0x0123456789abcdef,
	}
}

// iqhashWords returns every key word of k, in the order the schedule draws
// them.
func iqhashWords(k *iqKeys) []uint64 {
	w := []uint64{k.a, k.h}
	for n := range k.m {
		w = append(w, k.m[n], k.q[n])
	}
	return append(w, k.k[:]...)
}

// The key schedule makes two promises, and every digest the hash computes
// leans on them: no key word has so few or so many bits set that ordinary data
// could equal it or its complement and zero a multiply; and every word that
// multiplies, each m[n] and the length multiplier k[18], is odd, so that the
// low half of its product is a one-to-one function of the word it multiplies.
// The hasher also copies three words to its head for the eight-byte path and
// computes the empty key's digest once, and both must be the words they stand
// for. The vectors and the verification digest pin the words of a few hundred
// seeds, and only through the digests they lead to. This checks the promises
// directly, at the edge seeds and at ten thousand seeds drawn from a
// splitmix64 stream, and checks that the expansion is a function of the seed
// alone.
func TestIQHashKeySchedule(t *testing.T) {
	seeds := iqhashEdgeSeeds()
	var x uint64
	for range 10_000 {
		x += iqGolden
		seeds = append(seeds, Mix64(x))
	}
	for _, seed := range seeds {
		h := NewIQHashSeeded(seed)
		if h.Seed() != seed {
			t.Fatalf("NewIQHashSeeded(%#x).Seed() = %#x", seed, h.Seed())
		}
		if *NewIQHashSeeded(seed) != *h {
			t.Fatalf("seed %#x: the expansion is not a function of the seed", seed)
		}
		for i, v := range iqhashWords(&h.iqKeys) {
			if c := bits.OnesCount64(v); c < iqMinOnes || c > iqMaxOnes {
				t.Fatalf("seed %#x: key word %d = %#x has %d bits set, outside [%d, %d]", seed, i, v, c, iqMinOnes, iqMaxOnes)
			}
		}
		for n, v := range h.m {
			if v&1 == 0 {
				t.Fatalf("seed %#x: the multiplier m[%d] = %#x is even", seed, n, v)
			}
		}
		if h.k[18]&1 == 0 {
			t.Fatalf("seed %#x: the length multiplier %#x is even", seed, h.k[18])
		}
		if h.u != [3]uint64{h.m[8], h.h, h.q[8]} {
			t.Fatalf("seed %#x: the eight-byte words %#x are not m[8], h and q[8]", seed, h.u)
		}
		if want := iqFold(h.h, h.q[0]); h.empty != want {
			t.Fatalf("seed %#x: the empty key's digest is %#x, want %#x", seed, h.empty, want)
		}
	}
}

// iqhashReference is the hash written from the module's design with no
// regard for speed: one branch per length class, explicit chunk arithmetic,
// encoding/binary for the reads, and none of the layout the port takes from
// the module's methods to get past Go's inliner and register allocator. It is
// the module's own reference function, and the port must agree with it
// everywhere.
func iqhashReference(d []byte, k *iqKeys) uint64 {
	n := len(d)
	le64 := func(i int) uint64 { return binary.LittleEndian.Uint64(d[i:]) }
	le32 := func(i int) uint64 { return uint64(binary.LittleEndian.Uint32(d[i:])) }
	f := func(a, b uint64) uint64 { hi, lo := bits.Mul64(a, b); return hi ^ lo }
	// finish is the second multiply of a key of 16 bytes or fewer.
	finish := func(hi, lo uint64) uint64 { return f(hi^k.h, lo^k.q[n]) }
	switch {
	case n == 0:
		return finish(bits.Mul64(0, k.m[n]))
	case n <= 3:
		return finish(bits.Mul64(uint64(d[0])<<16|uint64(d[n-1])<<8|uint64(d[(n-1)/2]), k.m[n]))
	case n <= 8:
		return finish(bits.Mul64(le32(0)|le32(n-4)<<32, k.m[n]))
	case n <= 16:
		return finish(bits.Mul64(le64(0)^k.a, le64(n-8)^k.m[n]))
	}
	ln := uint64(n) * k.k[18]
	if n <= 128 {
		// Chunk i of the front starts at 16i, chunk i of the back ends at
		// n-16i; the front has chunks 0..ceil(c/2)-1 and the back the rest,
		// where c = ceil(n/16) is the number of chunks.
		c := (n + 15) / 16
		x, y := k.k[16], k.k[17]
		for i := range (c + 1) / 2 {
			x ^= f(le64(16*i)^k.k[4*i], le64(16*i+8)^k.k[4*i+1])
		}
		for i := range c / 2 {
			last := k.k[4*i+3]
			if i == 0 {
				last ^= ln
			}
			y ^= f(le64(n-16*i-16)^k.k[4*i+2], le64(n-16*i-8)^last)
		}
		return f(x, y)
	}
	s := [4]uint64{k.k[0] ^ ln, k.k[1], k.k[2], k.k[3]}
	off := 0
	for pair := 0; n-off > 32; pair ^= 2 {
		for i := range 2 {
			s[pair+i] = f(le64(off+16*i)^s[pair+i], le64(off+16*i+8)^k.k[4+pair+i])
		}
		off += 32
	}
	x := k.k[16] ^ f(le64(n-32)^s[0]^s[2], le64(n-24)^k.k[8])
	y := k.k[17] ^ f(le64(n-16)^s[1]^s[3], le64(n-8)^k.k[9])
	return f(x, y)
}

// iqhashReferenceKeys is the key schedule written from the module's
// design with its own splitmix64 finaliser and its own bit count, so
// that the schedule has a check that shares no code with iqExpand. With
// iqhashReference it is the whole design: a seed and a key in, a digest
// out.
func iqhashReferenceKeys(seed uint64) *iqKeys {
	splitmix := func(z uint64) uint64 {
		z = (z ^ z>>30) * 0xbf58476d1ce4e5b9
		z = (z ^ z>>27) * 0x94d049bb133111eb
		return z ^ z>>31
	}
	popcount := func(v uint64) int {
		c := 0
		for ; v != 0; v >>= 1 {
			c += int(v & 1)
		}
		return c
	}
	x := splitmix(seed ^ 0x243f6a8885a308d3)
	draw := func(odd bool) uint64 {
		for {
			x += 0x9e3779b97f4a7c15
			v := splitmix(x)
			if c := popcount(v); 24 <= c && c <= 40 && (!odd || v%2 == 1) {
				return v
			}
		}
	}
	var k iqKeys
	k.a = draw(false)
	k.h = draw(false)
	for n := range 17 {
		k.m[n] = draw(true)
		k.q[n] = draw(false)
	}
	for i := range 18 {
		k.k[i] = draw(false)
	}
	k.k[18] = draw(true)
	return &k
}

// The key schedule decides every digest, and without this test only the
// pinned vectors and the verification digest would notice a change to it: a
// popcount bound moved by one, say, alters the keys of only the seeds that drew
// a word at the bound. The seeds are the edge seeds, the first sixteen
// negative multiples of the stream's increment, single bits and their
// complements, and twenty thousand drawn from a fixed stream.
func TestIQHashKeyScheduleMatchesReference(t *testing.T) {
	r := rand.New(rand.NewPCG(8, 13))
	seeds := iqhashEdgeSeeds()
	for i := range 16 {
		seeds = append(seeds, -uint64(i+1)*iqGolden)
	}
	for i := range 64 {
		seeds = append(seeds, 1<<i, ^uint64(1<<i))
	}
	for range 20_000 {
		seeds = append(seeds, r.Uint64())
	}
	for _, s := range seeds {
		if got, want := iqExpand(s), iqhashReferenceKeys(s); got != *want {
			t.Fatalf("seed %#x: iqExpand gave %#x, the design %#x", s, got, *want)
		}
	}
}

// The port's hash is the module's methods transcribed, and this holds it to
// the design end to end: every length up to 600, which crosses every
// boundary between paths and every step of the long path's loop to well past
// its first few, at unaligned offsets, under structured and random seeds, and
// a few lengths either side of 8 KiB. The keys come from the reference
// schedule, so nothing here shares code with what it checks.
func TestIQHashMatchesReference(t *testing.T) {
	r := rand.New(rand.NewPCG(31, 41))
	buf := make([]byte, 9000)
	for i := range buf {
		buf[i] = byte(r.Uint64())
	}
	seeds := make([]uint64, 0, 25)
	seeds = append(seeds, 0, 1, iqGolden, ^uint64(0), 1<<63)
	for range 20 {
		seeds = append(seeds, r.Uint64())
	}
	for _, seed := range seeds {
		h, rk := NewIQHashSeeded(seed), iqhashReferenceKeys(seed)
		for n := range 601 {
			off := r.IntN(64)
			k := buf[off : off+n]
			want := iqhashReference(k, rk)
			if got := h.Bytes(k); got != want {
				t.Fatalf("seed %#x n=%d: Bytes %#x, reference %#x", seed, n, got, want)
			}
			if got := h.String(string(k)); got != want {
				t.Fatalf("seed %#x n=%d: String %#x, reference %#x", seed, n, got, want)
			}
		}
		for _, n := range []int{8191, 8192, 8193, 8960} {
			k := buf[:n]
			if want := iqhashReference(k, rk); h.Bytes(k) != want || h.String(string(k)) != want {
				t.Fatalf("seed %#x n=%d: disagrees with the reference", seed, n)
			}
		}
	}
}
