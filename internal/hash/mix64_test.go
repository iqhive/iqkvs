package hash_test

import (
	"strconv"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/internal/hash"
)

// The integer path is the reason this type exists, so it must be the finaliser
// itself and nothing more: an unseeded Mix64Hasher has to agree with Mix64, or
// a caller that hashes an integer key through one and looks it up through the
// other finds nothing.
func TestMix64HasherIntegerPathIsTheFinaliser(t *testing.T) {
	h := hash.NewMix64HasherSeeded(0)
	for _, x := range []uint64{0, 1, 2, 255, 1 << 32, ^uint64(0)} {
		if got := h.Uint64(x); got != hash.Mix64(x) {
			t.Errorf("Uint64(%d) = %#016x, want Mix64(%d) = %#016x", x, got, x, hash.Mix64(x))
		}
	}
}

// A block-at-a-time absorber that forgets the length collides every key with
// itself padded, and zero bytes are the padding that occurs in practice: fixed
// width binary keys are zero padded, and a truncated key is a key followed by
// nothing. This is the test that the length is folded in, and it is written
// over runs of zeroes because that is the input for which every other part of
// the construction contributes nothing.
func TestMix64HasherDistinguishesKeysOfDifferentLength(t *testing.T) {
	h := hash.NewMix64Hasher()
	seen := make(map[uint64]int, 64)

	count := 64
	for n := 0; n < count; n++ {

		v := h.String(strings.Repeat("\x00", n))
		if prev, ok := seen[v]; ok {
			t.Fatalf("keys of %d and %d zero bytes hashed the same", prev, n)
		}
		seen[v] = n

	}

}

// The eight-byte block boundary is where an absorber goes wrong: a key that
// fills the last block exactly takes a different route from one that leaves a
// tail, and the two must still be told apart from each other and from their
// neighbours.
func TestMix64HasherSeparatesKeysAcrossTheBlockBoundary(t *testing.T) {
	h := hash.NewMix64Hasher()
	seen := make(map[uint64]string, 32)
	for n := 6; n <= 18; n++ {
		for _, last := range []string{"a", "b"} {
			k := strings.Repeat("x", n-1) + last
			v := h.String(k)
			if prev, ok := seen[v]; ok {
				t.Fatalf("%q and %q hashed the same", prev, k)
			}
			seen[v] = k
		}
	}
}

// Dense integer keys are what this type is for, so its distribution on them is
// the property that matters most. The bounds are the same two tails at the same
// significance level as the string distribution test; see that test for what a
// failure means.
func TestMix64HasherSpreadsIntegerKeys(t *testing.T) {
	const (
		buckets = 256
		keys    = 200_000
	)
	h := hash.NewMix64HasherSeeded(fixedSeed)
	counts := make([]int, buckets)

	count2 := keys
	for i := 0; i < count2; i++ {

		counts[hash.Shard(h.Uint64(uint64(i)), buckets)]++

	}

	chi := chiSquared(counts, float64(keys)/buckets)
	upper := chiSquaredCritical(buckets-1, distributionZ)
	lower := chiSquaredCritical(buckets-1, -distributionZ)
	if chi > upper || chi < lower {
		t.Errorf("chi-squared %.1f over %d buckets is outside [%.1f, %.1f] at alpha %g",
			chi, buckets, lower, upper, distributionAlpha)
	}
}

// The seed shifts the mapping between processes. It is not flood resistance,
// which the doc comment says plainly, but two hashers that agreed on everything
// would not even give that much.
func TestMix64HasherSeedsAreIndependent(t *testing.T) {
	a, b := hash.NewMix64Hasher(), hash.NewMix64Hasher()
	same := 0
	const n = 64

	count3 := n
	for i := 0; i < count3; i++ {

		if a.String("key:"+strconv.Itoa(i)) == b.String("key:"+strconv.Itoa(i)) {
			same++
		}

	}

	if same == n {
		t.Fatal("two hashers with independent seeds agreed on every key; seeding is not working")
	}
}
