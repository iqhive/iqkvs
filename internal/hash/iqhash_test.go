package hash_test

import (
	"encoding/binary"
	"testing"

	"github.com/iqhive/iqkvs/internal/hash"
)

// The vectors in this file are github.com/iqhive/iqhash's own, copied unchanged
// from its vectors_test.go at v1.0.2 (commit 5ccb2796), and they are stated
// against its inputs; v1.0.0 and v1.0.1 carry the same vectors. IQHash is a
// port of that module, and a port is worth having only if it computes the
// function it is a port of: every property the rest of this package checks,
// determinism, distribution, sensitivity to every input bit, is satisfied by
// hash functions that are not iqhash, and a digest only this package can
// produce could not be reproduced by the module or reasoned about from its
// design. The vectors are what hold the port to the module, and every
// one of them is compared on its own, so a single digest that differs from the
// module's fails here.

// iqhashVectorInput returns the input the module's vectors are stated against.
//
// Byte i is the top byte of the i-th step of a 64-bit linear congruential
// generator, with Knuth's MMIX constants, started at the golden ratio. The top
// byte is taken rather than the bottom one because the low bits of such a
// generator have short periods, and a test buffer with a short period would
// test almost nothing. Reproducing the vectors means reproducing this
// generator exactly.
func iqhashVectorInput(n int) []byte {
	b := make([]byte, n)
	x := uint64(0x9e3779b97f4a7c15)
	for i := range b {
		x = x*6364136223846793005 + 1442695040888963407
		b[i] = byte(x >> 56)
	}
	return b
}

// iqhashByteVectors are the module's byteVectors: the digest of a prefix of
// the vector input under two seeds, at every length up to 70, which crosses
// the 3/4, 7/8, 8/9, 16/17, 32/33, 48/49 and 64/65 byte boundaries between
// paths; at the lengths either side of the 80/81, 96/97, 112/113 and 128/129
// boundaries; on the long path, either side of the lengths at which its loop
// takes one more step, 160, 192, 256 and 512 bytes; and at longer lengths up
// to 10000 bytes. The pair of seeds matters: a key word derived at the wrong
// point leaves one seed's digests right and the other's wrong.
func iqhashByteVectors() []struct {
	seed uint64
	n    int
	want uint64
} {
	return []struct {
		seed uint64
		n    int
		want uint64
	}{
		// seed 0x0
		{0x0, 0, 0xf234136efbf6887d},
		{0x0, 1, 0xee6dfab4aaf6a5ea},
		{0x0, 2, 0x099e8ff5d3076c3b},
		{0x0, 3, 0xf21aedb6a96051fd},
		{0x0, 4, 0x731c02b8768c056c},
		{0x0, 5, 0x1a3b23360b373eb9},
		{0x0, 6, 0x6250c49793fd1fb7},
		{0x0, 7, 0x6a84004002f85a1e},
		{0x0, 8, 0x5b0ae7baf283e4c6},
		{0x0, 9, 0x126b56fce6dd908d},
		{0x0, 10, 0xc71ea1f6ad0c6a56},
		{0x0, 11, 0x4813ada5285b0fc9},
		{0x0, 12, 0x0624266b2c667c8f},
		{0x0, 13, 0xd9a8e9533914af68},
		{0x0, 14, 0x4c5612475d78cb5f},
		{0x0, 15, 0x605ebb494e74365f},
		{0x0, 16, 0xa31b812d0df2a652},
		{0x0, 17, 0xc77bf296200021d2},
		{0x0, 18, 0xa3d29409797fc2a0},
		{0x0, 19, 0x9c4777c0df81d85a},
		{0x0, 20, 0x679a09b94c64fd44},
		{0x0, 21, 0x9a4cc3e868aaa7e6},
		{0x0, 22, 0x0a7b001cbb696e70},
		{0x0, 23, 0xe60c9e4371958b79},
		{0x0, 24, 0xc8b3f0bb76029656},
		{0x0, 25, 0x4068605bca106f76},
		{0x0, 26, 0x333e5c175e7f1acd},
		{0x0, 27, 0x45a3f1d1d387c84a},
		{0x0, 28, 0x9242fb6b04eb013d},
		{0x0, 29, 0x8e4359f00d43b574},
		{0x0, 30, 0x257a622ff2655ada},
		{0x0, 31, 0xedbebe427a598222},
		{0x0, 32, 0xa405bbfe402b72ac},
		{0x0, 33, 0x8ee684c0ef026cee},
		{0x0, 34, 0x3dc9e268dc8d21cd},
		{0x0, 35, 0xa6d1eca42c0e8f76},
		{0x0, 36, 0x1349f32c9571cef4},
		{0x0, 37, 0x5d64746162035251},
		{0x0, 38, 0x9fbbbba2e2317cdc},
		{0x0, 39, 0x81a38dac22de8042},
		{0x0, 40, 0xc605a61961753bea},
		{0x0, 41, 0x8559a57f0575e275},
		{0x0, 42, 0xe3bfd95109576840},
		{0x0, 43, 0xddd68501ea2ab55e},
		{0x0, 44, 0xe8ef8dafeaae63af},
		{0x0, 45, 0x8fd4cdd5d13068ad},
		{0x0, 46, 0x18c0323a7fbcccc3},
		{0x0, 47, 0x5f892292e22c7a7c},
		{0x0, 48, 0x22fddefb286cd181},
		{0x0, 49, 0xc53b9ad0728ebc9d},
		{0x0, 50, 0x1381de2719dd0988},
		{0x0, 51, 0x967c541dd1ec30c3},
		{0x0, 52, 0xfaeb85c8042d55f4},
		{0x0, 53, 0x526dcf85e4b1e919},
		{0x0, 54, 0x3662e51df15f9040},
		{0x0, 55, 0xfbbc6f0b321ee6e1},
		{0x0, 56, 0x89dedb11ac0e4a23},
		{0x0, 57, 0x586771e738b3e8a0},
		{0x0, 58, 0xe0ddf831b6dbf88e},
		{0x0, 59, 0x99d338af7488f99a},
		{0x0, 60, 0xe0ae8a6cf7409d06},
		{0x0, 61, 0xd61af6c1d14e5b6c},
		{0x0, 62, 0xd66ce09a4712f41b},
		{0x0, 63, 0xc2f7414908169818},
		{0x0, 64, 0x065c0221d62fd3d1},
		{0x0, 65, 0xecb8b0982d8f2f71},
		{0x0, 66, 0x3f8da87298f27932},
		{0x0, 67, 0x258176a198402e95},
		{0x0, 68, 0x9ad72cd11313d184},
		{0x0, 69, 0x6dedae62a768c77e},
		{0x0, 70, 0xc0dfdc9555407308},
		{0x0, 80, 0xbb6182332458d6d6},
		{0x0, 81, 0x38d7a97ef00b022e},
		{0x0, 96, 0x9a3b7690241815f7},
		{0x0, 97, 0xf8e5393736a00d40},
		{0x0, 112, 0x718cf2ca0abf1ad5},
		{0x0, 113, 0xb28d41d4d0a79255},
		{0x0, 128, 0xc879866c81b9ce6b},
		{0x0, 129, 0xb6a9bad9fcf1b48b},
		{0x0, 160, 0xa9fd8af34bf898f0},
		{0x0, 161, 0x0abb304b4e992fb0},
		{0x0, 192, 0xf9de141717e44ae2},
		{0x0, 193, 0x835a3705b9e795d9},
		{0x0, 256, 0xa228a57d808e3e2a},
		{0x0, 257, 0x85e99f4e0c155e29},
		{0x0, 511, 0x98591623322832b8},
		{0x0, 512, 0x1087e0bef591b9c4},
		{0x0, 513, 0x017304e3a30fd989},
		{0x0, 1000, 0x5a0929ed6f063cc6},
		{0x0, 1024, 0x1855c1e7d9b76aa0},
		{0x0, 1025, 0xb8b257cc40e15981},
		{0x0, 4096, 0xe37b65de1476b6e1},
		{0x0, 10000, 0x8f2c4d405fa57f9e},
		// seed 0x9e3779b97f4a7c15
		{0x9e3779b97f4a7c15, 0, 0x34cba7d7e93db864},
		{0x9e3779b97f4a7c15, 1, 0xf49003d8b2b1e3c2},
		{0x9e3779b97f4a7c15, 2, 0x931ef855490694bc},
		{0x9e3779b97f4a7c15, 3, 0x37a8737aadb67557},
		{0x9e3779b97f4a7c15, 4, 0x35b16ae2370e90ae},
		{0x9e3779b97f4a7c15, 5, 0xb2057ad6ecf53b93},
		{0x9e3779b97f4a7c15, 6, 0xee7aa098f6d4978c},
		{0x9e3779b97f4a7c15, 7, 0x641c112298e78204},
		{0x9e3779b97f4a7c15, 8, 0xf2ff5ddb9e467df9},
		{0x9e3779b97f4a7c15, 9, 0x2169ae39435c5bf0},
		{0x9e3779b97f4a7c15, 10, 0x37414f77afc3861c},
		{0x9e3779b97f4a7c15, 11, 0xe56cefdfbc7b1894},
		{0x9e3779b97f4a7c15, 12, 0x5d385a8e82f302e6},
		{0x9e3779b97f4a7c15, 13, 0x8b00402c79a2f72b},
		{0x9e3779b97f4a7c15, 14, 0x716167feeba0ecdc},
		{0x9e3779b97f4a7c15, 15, 0x5eacdf66123edc5c},
		{0x9e3779b97f4a7c15, 16, 0x39fa96c7239ed096},
		{0x9e3779b97f4a7c15, 17, 0xfdfde63a63d6a649},
		{0x9e3779b97f4a7c15, 18, 0xe11a5cdd16f11c86},
		{0x9e3779b97f4a7c15, 19, 0xa19fc012c618a8cb},
		{0x9e3779b97f4a7c15, 20, 0x40204324c810178a},
		{0x9e3779b97f4a7c15, 21, 0x9219a6e998405390},
		{0x9e3779b97f4a7c15, 22, 0x78b53bd8839f5c5d},
		{0x9e3779b97f4a7c15, 23, 0x35ed55eb75afa90f},
		{0x9e3779b97f4a7c15, 24, 0x0ee7026bad721460},
		{0x9e3779b97f4a7c15, 25, 0x39ea49c6b28147fb},
		{0x9e3779b97f4a7c15, 26, 0xdd8660b4ff986bbf},
		{0x9e3779b97f4a7c15, 27, 0x267eaaa8921dccde},
		{0x9e3779b97f4a7c15, 28, 0xdf99a846973307f9},
		{0x9e3779b97f4a7c15, 29, 0xebae53850832ef31},
		{0x9e3779b97f4a7c15, 30, 0x5c10d05f477f1e87},
		{0x9e3779b97f4a7c15, 31, 0xd412a02a9bd21ca9},
		{0x9e3779b97f4a7c15, 32, 0x0e84856de06c8ae9},
		{0x9e3779b97f4a7c15, 33, 0x9c24d20b7cb30b02},
		{0x9e3779b97f4a7c15, 34, 0x906d760af76c7915},
		{0x9e3779b97f4a7c15, 35, 0x9b24059c121fc11a},
		{0x9e3779b97f4a7c15, 36, 0x52b694cd158770ca},
		{0x9e3779b97f4a7c15, 37, 0xa03ed9ba61582d9b},
		{0x9e3779b97f4a7c15, 38, 0xb16f184faf434699},
		{0x9e3779b97f4a7c15, 39, 0xbc2b06829f2359a0},
		{0x9e3779b97f4a7c15, 40, 0x81e44b755d7ab274},
		{0x9e3779b97f4a7c15, 41, 0xb5e0ce9815bad1ab},
		{0x9e3779b97f4a7c15, 42, 0x8f8a6c18418abc80},
		{0x9e3779b97f4a7c15, 43, 0x52fce8179700476b},
		{0x9e3779b97f4a7c15, 44, 0x1aa86dfbcf59ba0a},
		{0x9e3779b97f4a7c15, 45, 0x6b0add0fe7612652},
		{0x9e3779b97f4a7c15, 46, 0x5a76ca0a61b5582e},
		{0x9e3779b97f4a7c15, 47, 0xa6fe61fa9c3d11ba},
		{0x9e3779b97f4a7c15, 48, 0x90632655e8c683b0},
		{0x9e3779b97f4a7c15, 49, 0x905ee9ad61caaee1},
		{0x9e3779b97f4a7c15, 50, 0xaa701fbc692ff218},
		{0x9e3779b97f4a7c15, 51, 0xb9c1d980f638cea0},
		{0x9e3779b97f4a7c15, 52, 0x20af0bb216d3e792},
		{0x9e3779b97f4a7c15, 53, 0x85aaab738337617c},
		{0x9e3779b97f4a7c15, 54, 0xec71ef0112bfc3b5},
		{0x9e3779b97f4a7c15, 55, 0x9854ab6e372601f4},
		{0x9e3779b97f4a7c15, 56, 0xa61c8d0964c3703d},
		{0x9e3779b97f4a7c15, 57, 0x1b14dd11b3107ed5},
		{0x9e3779b97f4a7c15, 58, 0xc3c72fe14bdb231b},
		{0x9e3779b97f4a7c15, 59, 0xc4b8c417ae632681},
		{0x9e3779b97f4a7c15, 60, 0xf63ef0c112697e2d},
		{0x9e3779b97f4a7c15, 61, 0xe1ed457d79239bf2},
		{0x9e3779b97f4a7c15, 62, 0xb65a63059f4f0c59},
		{0x9e3779b97f4a7c15, 63, 0xd2d472c24b36d9f1},
		{0x9e3779b97f4a7c15, 64, 0x5a351bb1feb9f22c},
		{0x9e3779b97f4a7c15, 65, 0x48bc68d50968e517},
		{0x9e3779b97f4a7c15, 66, 0x5a147b5e0daad0cb},
		{0x9e3779b97f4a7c15, 67, 0x5fb3f43763c50262},
		{0x9e3779b97f4a7c15, 68, 0xa165a0058af9c16a},
		{0x9e3779b97f4a7c15, 69, 0x7e3fd8b400eb6194},
		{0x9e3779b97f4a7c15, 70, 0xc649373bd369a738},
		{0x9e3779b97f4a7c15, 80, 0x652656842808d48d},
		{0x9e3779b97f4a7c15, 81, 0x8b340de7c92ecaf4},
		{0x9e3779b97f4a7c15, 96, 0x9e1c2a53f0e2f104},
		{0x9e3779b97f4a7c15, 97, 0x42fd896660e0c7b8},
		{0x9e3779b97f4a7c15, 112, 0x94aea5b357cb4687},
		{0x9e3779b97f4a7c15, 113, 0x8625b9522638c0cd},
		{0x9e3779b97f4a7c15, 128, 0x33a319baf0181097},
		{0x9e3779b97f4a7c15, 129, 0x9c162ffac13bfbe6},
		{0x9e3779b97f4a7c15, 160, 0x047dad601ebcc41e},
		{0x9e3779b97f4a7c15, 161, 0x7340871341601efe},
		{0x9e3779b97f4a7c15, 192, 0x26ade9a23fa2cd37},
		{0x9e3779b97f4a7c15, 193, 0xe20ff50c6a0cbc60},
		{0x9e3779b97f4a7c15, 256, 0x58392027fe723810},
		{0x9e3779b97f4a7c15, 257, 0x4c388130b6783c10},
		{0x9e3779b97f4a7c15, 511, 0x1d1dabebc308f301},
		{0x9e3779b97f4a7c15, 512, 0x004bad3d6e1fc19a},
		{0x9e3779b97f4a7c15, 513, 0x8b3b42ee27836e75},
		{0x9e3779b97f4a7c15, 1000, 0xdc67a9e6e919f3ba},
		{0x9e3779b97f4a7c15, 1024, 0xf1e44cd5d0743a24},
		{0x9e3779b97f4a7c15, 1025, 0xbce17bf827f25dd3},
		{0x9e3779b97f4a7c15, 4096, 0xe04437d3450d89a4},
		{0x9e3779b97f4a7c15, 10000, 0xbc9acf4b4e110b06},
	}
}

// The module promises that a given seed gives a given key the same digest on
// every machine and in every release of its major version, and states that
// promise as these vectors.
func TestIQHashVectors(t *testing.T) {
	in := iqhashVectorInput(10000)
	hashers := map[uint64]*hash.IQHash{}
	for _, v := range iqhashByteVectors() {
		h := hashers[v.seed]
		if h == nil {
			h = hash.NewIQHashSeeded(v.seed)
			hashers[v.seed] = h
		}
		if got := h.Bytes(in[:v.n]); got != v.want {
			t.Errorf("seed %#x: Bytes(input[:%d]) = %#016x, want %#016x", v.seed, v.n, got, v.want)
		}
		if got := h.String(string(in[:v.n])); got != v.want {
			t.Errorf("seed %#x: String(input[:%d]) = %#016x, want %#016x", v.seed, v.n, got, v.want)
		}
	}
}

// The table above is held to the module's own: 93 vectors under each of its
// two seeds, at the lengths the module lists. A row deleted, or a length
// mistyped, in this file fails here rather than leaving a path unpinned.
func TestIQHashVectorsCoverTheModulesLengths(t *testing.T) {
	want := make([]int, 0, 93)
	for n := range 71 {
		want = append(want, n)
	}
	want = append(want, 80, 81, 96, 97, 112, 113, 128, 129, 160, 161, 192, 193,
		256, 257, 511, 512, 513, 1000, 1024, 1025, 4096, 10000)
	got := map[uint64][]int{}
	for _, v := range iqhashByteVectors() {
		got[v.seed] = append(got[v.seed], v.n)
	}
	if len(got) != 2 {
		t.Fatalf("the vectors cover %d seeds, want the module's two", len(got))
	}
	for _, seed := range []uint64{0, 0x9e3779b97f4a7c15} {
		lengths := got[seed]
		if len(lengths) != len(want) {
			t.Fatalf("seed %#x: %d vectors, want the module's %d", seed, len(lengths), len(want))
		}
		for i := range want {
			if lengths[i] != want[i] {
				t.Fatalf("seed %#x: vector %d is at length %d, want %d", seed, i, lengths[i], want[i])
			}
		}
	}
}

// The module pins its integer entry point with these vectors, and documents
// that entry point as equal to its Bytes of the integer's eight-byte
// little-endian encoding, which its own tests hold. This port has no integer
// entry point, so the same vectors pin its eight-byte path instead: each is the
// digest of x's encoding under the seed. They are twelve more eight-byte
// digests, at encodings the vector input never produces, zero and all ones
// among them.
func TestIQHashEightByteVectors(t *testing.T) {
	for _, v := range []struct {
		seed, x, want uint64
	}{
		{0x0, 0x0, 0xd18a9a601b640ac2},
		{0x0, 0x1, 0x0b7bf42a926ea6ee},
		{0x0, 0x2a, 0x274655e11d28235a},
		{0x0, 0x100000000, 0x0b520d1169db5a3d},
		{0x0, 0xffffffffffffffff, 0x791ac7d9360b03ca},
		{0x0, 0x123456789abcdef, 0x2a42c1a20cd3e02e},
		{0x9e3779b97f4a7c15, 0x0, 0x223bddaf5fe70368},
		{0x9e3779b97f4a7c15, 0x1, 0x657e347dda45e47d},
		{0x9e3779b97f4a7c15, 0x2a, 0xdc662b0d59b9b48c},
		{0x9e3779b97f4a7c15, 0x100000000, 0x21cb7b8f834b03a1},
		{0x9e3779b97f4a7c15, 0xffffffffffffffff, 0x9e22d54a25479f9a},
		{0x9e3779b97f4a7c15, 0x123456789abcdef, 0x92a62ddcf9eb3d61},
	} {
		var le [8]byte
		binary.LittleEndian.PutUint64(le[:], v.x)
		h := hash.NewIQHashSeeded(v.seed)
		if got := h.Bytes(le[:]); got != v.want {
			t.Errorf("seed %#x: Bytes of the encoding of %#x = %#016x, want %#016x", v.seed, v.x, got, v.want)
		}
		if got := h.String(string(le[:])); got != v.want {
			t.Errorf("seed %#x: String of the encoding of %#x = %#016x, want %#016x", v.seed, v.x, got, v.want)
		}
	}
}

// The vectors above pin two seeds. This pins 257 more, and every key length up
// to 255, in one number: it is SMHasher's verification construction applied
// with seed s meaning NewIQHashSeeded(s). The key of i bytes 0, 1, ..., i-1 is
// hashed under seed 256-i for each i from 0 to 255, the 256 digests are written
// little-endian one after another, and those 2048 bytes are hashed under seed
// zero. The module states the same construction and the same number in its
// own tests, and SMHasher would report the low 32 bits of it, 0xff6948ae, as
// the verification code, so a port that does not reproduce it computes a
// different function for some seed, which is what the vectors alone could not
// rule out.
func TestIQHashVerificationDigest(t *testing.T) {
	const want = 0x9d8aa8deff6948ae
	key := make([]byte, 256)
	digests := make([]byte, 0, 8*256)
	for i := range 256 {
		key[i] = byte(i)
		digests = binary.LittleEndian.AppendUint64(digests, hash.NewIQHashSeeded(uint64(256-i)).Bytes(key[:i]))
	}
	if got := hash.NewIQHashSeeded(0).Bytes(digests); got != want {
		t.Fatalf("verification digest %#016x, want %#016x", got, uint64(want))
	}
}

// A seed that reaches only some of the paths would leave keys of the other
// lengths hashing identically in every process, which is the flooding weakness
// the seeding exists to remove. Every path reads key words derived from the
// seed, a different selection of them on each, so a key of every length should
// move when the seed moves. The lengths are one on each side of every path
// boundary, and one well into the long path.
func TestIQHashSeedReachesEveryLengthPath(t *testing.T) {
	a := hash.NewIQHashSeeded(0)
	b := hash.NewIQHashSeeded(fixedSeed)
	in := iqhashVectorInput(4096)
	for _, n := range []int{
		0, 1, 3, 4, 7, 8, 9, 16, 17, 32, 33, 48, 49, 64, 65, 80, 81, 96, 97,
		112, 113, 128, 129, 160, 161, 4096,
	} {
		if a.Bytes(in[:n]) == b.Bytes(in[:n]) {
			t.Errorf("a key of %d bytes hashed the same under two seeds", n)
		}
	}
}

// The seed is recorded so that a store can reconstruct the same hasher for a
// persisted image; a hasher that forgot it would leave the image unreadable.
func TestIQHashRemembersItsSeed(t *testing.T) {
	h := hash.NewIQHashSeeded(fixedSeed)
	if h.Seed() != fixedSeed {
		t.Errorf("Seed() = %#x, want %#x", h.Seed(), uint64(fixedSeed))
	}
	same := hash.NewIQHashSeeded(h.Seed())
	if h.String("key") != same.String("key") {
		t.Error("two hashers built from the same seed disagreed")
	}
	random := hash.NewIQHash()
	if hash.NewIQHashSeeded(random.Seed()).String("key") != random.String("key") {
		t.Error("a hasher rebuilt from a random hasher's seed disagreed with it")
	}
}
