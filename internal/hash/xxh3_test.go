package hash_test

import (
	"testing"

	"github.com/iqhive/iqkvs/internal/hash"
)

// xxh3SanitySeed is the seed the reference implementation's sanity check uses
// for its second pass over every input. It is XXH_PRIME64_1 of XXH64, which the
// sanity check calls PRIME64.
const xxh3SanitySeed = 11400714785074694797

// xxh3TestBuffer returns the input the reference implementation's sanity check
// hashes.
//
// The vectors below are stated against this buffer rather than against ASCII
// strings, so reproducing them means reproducing its generator exactly: start
// from PRIME32, take the top byte of the state for each byte of the buffer, and
// multiply the state by PRIME64. The top byte is taken rather than the bottom
// because the low bits of a multiplicative sequence have short periods, and a
// test buffer with a period of two would test almost nothing.
func xxh3TestBuffer(n int) []byte {
	const (
		prime32 = 2654435761
		prime64 = 11400714785074694797
	)
	b := make([]byte, n)
	gen := uint64(prime32)
	for i := range b {
		b[i] = byte(gen >> 56)
		gen *= prime64
	}
	return b
}

// A hash implementation without its published vectors is an implementation that
// is probably wrong: every property the rest of this file checks, determinism,
// distribution, sensitivity to every input bit, is satisfied by hash functions
// that are not XXH3, and a store whose hash is not the hash it claims to be
// cannot be swapped for another implementation of it or reasoned about from the
// algorithm's published analysis.
//
// These are the vectors of the reference implementation's own sanity check,
// which pins both the unseeded digest and the seeded one at each length. The
// pair matters: a seed folded in at the wrong point leaves the unseeded digest
// correct and the seeded one wrong.
func TestXXH3PublishedVectors(t *testing.T) {
	for _, v := range []struct {
		size int
		// unseeded is the digest with a zero seed, which is what the reference
		// calls XXH3_64bits; seeded is the digest with xxh3SanitySeed. Both are
		// listed for every length because a seed folded in at the wrong point
		// leaves the first correct and the second wrong.
		unseeded uint64
		seeded   uint64
	}{
		{0, 0x2D06800538D394C2, 0xA8A6B918B2F0364A},
		{1, 0xC44BDFF4074EECDB, 0x032BE332DD766EF8},
		{6, 0x27B56A84CD2D7325, 0x84589C116AB59AB9},
		{12, 0xA713DAF0DFBB77E7, 0xE7303E1B2336DE0E},
		{24, 0xA3FE70BF9D3510EB, 0x850E80FC35BDD690},
		{48, 0x397DA259ECBA1F11, 0xADC2CBAA44ACC616},
		{80, 0xBCDEFBBB2C47C90A, 0xC6DD0CB699532E73},
		{195, 0xCD94217EE362EC3A, 0xBA68003D370CB3D9},
		{403, 0xCDEB804D65C6DEA4, 0x6259F6ECFD6443FD},
		{512, 0x617E49599013CB6B, 0x3CE457DE14C27708},
		{2048, 0xDD59E2C3A5F038E0, 0x66F81670669ABABC},
		{2240, 0x6E73A90539CF2948, 0x757BA8487D1B5247},
		{2367, 0xCB37AEB9E5D361ED, 0xD2DB3415B942B42A},
	} {
		in := xxh3TestBuffer(v.size)
		for _, c := range []struct {
			seed uint64
			want uint64
		}{{0, v.unseeded}, {xxh3SanitySeed, v.seeded}} {
			h := hash.NewXXH3Seeded(c.seed)
			if got := h.Bytes(in); got != c.want {
				t.Errorf("Bytes(buffer(%d)) with seed %#x = %#016x, want %#016x", v.size, c.seed, got, c.want)
			}
			if got := h.String(string(in)); got != c.want {
				t.Errorf("String(buffer(%d)) with seed %#x = %#016x, want %#016x", v.size, c.seed, got, c.want)
			}
		}
	}
}

// The published vectors above skip most of the lengths at which XXH3 changes
// path, and a transcription error at a boundary is the likeliest way to get
// this algorithm wrong: it has four length paths, a nested set of comparisons
// inside the third, and a final stripe that re-reads bytes the loop has already
// consumed. These digests come from the reference implementation, at every
// length where the code takes a different branch and at the length either side
// of it.
func TestXXH3BoundaryLengths(t *testing.T) {
	for _, v := range []struct {
		size int
		// The two digests of each length, as above.
		unseeded uint64
		seeded   uint64
	}{
		{2, 0x7A9978044CB8A8BB, 0x764B35C90519AD88},
		{3, 0x54247382A8D6B94D, 0x634B8990B4976373},
		{4, 0xE5DC74BC51848A51, 0xAA2E7ECCB0C8F747},
		{8, 0x24CCC9ACAA9F65E4, 0x8F973410999B8F6B},
		{9, 0x14D5001C15DD3F2B, 0xB3AE7333D9013F60},
		{16, 0x981B17D36C7498C9, 0x663F29333B4DB6B1},
		{17, 0x796F5ACD3A60F862, 0xF3EC5067F4306DB3},
		{32, 0x9FEADDBDBF57EED3, 0x2199FAB1534893D9},
		{64, 0x9CB48487720EC49D, 0x4FE8895DB9B8C077},
		{96, 0x935A769A7F94776F, 0x70CF51937E500540},
		{128, 0xFCFF24126754D861, 0x73FDE75280646649},
		{129, 0x98F1B0A679A2CA29, 0x21FFFDBCA099C844},
		{240, 0x81C3C2B67F568CCF, 0xCC0F58C27EF3D8EE},
		{241, 0xC5A639ECD2030E5E, 0xDDA9B0A161D4829A},
		{1024, 0xDD85C9B5C1109C5C, 0xEF368A8A2EBABAEF},
		{1025, 0xD870C0FA13211C6A, 0x96792BCF9AF88519},
	} {
		in := xxh3TestBuffer(v.size)
		if got := hash.NewXXH3Seeded(0).Bytes(in); got != v.unseeded {
			t.Errorf("Bytes(buffer(%d)) unseeded = %#016x, want %#016x", v.size, got, v.unseeded)
		}
		if got := hash.NewXXH3Seeded(xxh3SanitySeed).Bytes(in); got != v.seeded {
			t.Errorf("Bytes(buffer(%d)) with seed %#x = %#016x, want %#016x", v.size, uint64(xxh3SanitySeed), got, v.seeded)
		}
	}
}

// A seed that reaches only the short paths would leave long keys hashing
// identically in every process, which is the flooding weakness the seeding
// exists to remove. XXH3 seeds long keys by deriving a whole new secret, so this
// is the check that the derivation actually happens and is actually used.
func TestXXH3SeedReachesEveryLengthPath(t *testing.T) {
	unseeded := hash.NewXXH3Seeded(0)
	seeded := hash.NewXXH3Seeded(fixedSeed)
	for _, n := range []int{0, 1, 4, 9, 17, 64, 129, 241, 1025, 4096} {
		in := xxh3TestBuffer(n)
		if unseeded.Bytes(in) == seeded.Bytes(in) {
			t.Errorf("a key of %d bytes hashed the same seeded and unseeded", n)
		}
	}
}

// The seed is recorded so that a store can reconstruct the same hasher for a
// persisted image; a hasher that forgot it would leave the image unreadable.
func TestXXH3RemembersItsSeed(t *testing.T) {
	h := hash.NewXXH3Seeded(fixedSeed)
	if h.Seed() != fixedSeed {
		t.Errorf("Seed() = %#x, want %#x", h.Seed(), uint64(fixedSeed))
	}
	same := hash.NewXXH3Seeded(h.Seed())
	if h.String("key") != same.String("key") {
		t.Error("two hashers built from the same seed disagreed")
	}
}
