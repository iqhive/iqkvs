package hash_test

import (
	"fmt"
	"hash/maphash"
	"math"
	"strconv"
	"testing"

	"github.com/iqhive/iqkvs/internal/hash"
)

// fixedSeed is the seed the seeded hashers below are built with. Any value
// would do; a fixed one makes every property in this file reproducible, so a
// failure can be investigated rather than merely re-run.
const fixedSeed = 0x9e3779b97f4a7c15

// hashers returns every implementation, so that the invariants below are
// checked against all of them rather than against whichever is the default.
//
// The candidates of criterion 3 all appear here, seeded and unseeded,
// because the seeding is exactly where an implementation is most likely to
// diverge from the others: a seed that is folded in at the wrong point can
// leave the digest unchanged, or leave part of the key unread.
func hashers() map[string]hash.Hasher {
	seed := maphash.MakeSeed()
	return map[string]hash.Hasher{
		"maphash":        hash.NewMaphash(),
		"maphash/seeded": hash.NewMaphashSeeded(seed),
		"xxh3":           hash.NewXXH3(),
		"xxh3/seeded":    hash.NewXXH3Seeded(fixedSeed),
		"wyhash":         hash.NewWyHash(),
		"wyhash/seeded":  hash.NewWyHashSeeded(fixedSeed),
		"mix64":          hash.NewMix64Hasher(),
	}
}

// keyLengths returns one key of every length that sits on a boundary inside one
// of the implementations: the ends of the four length paths of XXH3, the 16 and
// 48 byte cases of wyhash, the eight-byte block of Mix64Hasher, and the 1024
// byte block XXH3 scrambles its accumulators between. An implementation that is
// wrong is nearly always wrong at a boundary, so the invariants below are
// checked at all of them rather than at a few round numbers.
func keyLengths() []string {
	sizes := []int{
		0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 31, 32, 33, 47, 48, 49,
		63, 64, 65, 80, 96, 97, 127, 128, 129, 143, 240, 241, 255,
		1023, 1024, 1025, 2048, 4096,
	}
	keys := make([]string, 0, len(sizes)+2)
	for _, n := range sizes {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(i*31 + 7)
		}
		keys = append(keys, string(b))
	}
	return append(keys, "\x00\xff", "hello")
}

// The engines take a key as a string on one path and as bytes on another. If
// the two disagree, a key written one way is invisible when read the other, and
// the store silently loses data.
func TestStringAndBytesAgree(t *testing.T) {
	for name, h := range hashers() {
		h := h
		{
			t.Run(name, func(t *testing.T) {
				for _, s := range keyLengths() {
					if h.String(s) != h.Bytes([]byte(s)) {
						t.Errorf("String and Bytes disagree on %q", s)
					}
				}
			})
		}
	}
}

func TestHashingIsDeterministicWithinAnInstance(t *testing.T) {
	for name, h := range hashers() {
		h := h
		{
			t.Run(name, func(t *testing.T) {
				first := h.String("stable")

				for remaining := 100; remaining > 0; remaining-- {

					if h.String("stable") != first {
						t.Fatal("the same key hashed differently within one instance")
					}

				}

			})
		}
	}
}

// Two independently constructed hashers must disagree, or a key set that floods
// one process floods every process.
func TestSeedsAreIndependent(t *testing.T) {
	a, b := hash.NewMaphash(), hash.NewMaphash()
	same := 0
	const n = 64

	count := n
	for i := 0; i < count; i++ {

		k := "key:" + strconv.Itoa(i)
		if a.String(k) == b.String(k) {
			same++
		}

	}

	if same == n {
		t.Fatal("two hashers with independent seeds agreed on every key; seeding is not working")
	}
}

// An explicit seed exists so that hashing can be reproduced across runs, for a
// persisted image or a deterministic test.
func TestExplicitSeedIsReproducible(t *testing.T) {
	seed := maphash.MakeSeed()
	a := hash.NewMaphashSeeded(seed)
	b := hash.NewMaphashSeeded(a.Seed())

	count2 := 64
	for i := 0; i < count2; i++ {

		k := "key:" + strconv.Itoa(i)
		if a.String(k) != b.String(k) {
			t.Fatalf("hashers with the same seed disagreed on %q", k)
		}

	}

}

// A hash that clusters lengthens probe sequences, so quality is measured, not
// assumed. What this test actually detects is a hash that ignores part of its
// input: a key schedule that drops the tail, a seed folded in where it cancels,
// or a mix that never reaches the high bits will all leave keys piled into some
// buckets and absent from others, and that shows up as a chi-squared statistic
// far above the number of buckets. The three key shapes exist because each
// hides a different flaw: sequential keys vary only in their last few bytes, a
// common prefix moves that variation away from the start, and a fixed-width
// decimal key varies in only four bits per byte.
//
// The bounds are the two tails of the chi-squared distribution at
// distributionAlpha, so a correct hash fails this test by chance with that
// probability and no more. The lower bound matters as much as the upper one: a
// statistic far below expectation means the keys are being spread more evenly
// than chance allows, which is what a permutation of the key looks like rather
// than a hash of it.
func TestDistributionIsNotClustered(t *testing.T) {
	const (
		buckets = 256
		keys    = 200_000
	)
	// A chi-squared statistic over b buckets has b-1 degrees of freedom,
	// because the counts are constrained to sum to the number of keys.
	upper := chiSquaredCritical(buckets-1, distributionZ)
	lower := chiSquaredCritical(buckets-1, -distributionZ)

	for name, h := range hashers() {
		h := h
		{
			t.Run(name, func(t *testing.T) {
				for _, shape := range keyShapes() {
					shape := shape
					{
						t.Run(shape.name, func(t *testing.T) {
							counts := make([]int, buckets)

							count3 := keys
							for i := 0; i < count3; i++ {

								counts[hash.Shard(h.String(shape.key(i)), buckets)]++

							}

							chi := chiSquared(counts, float64(keys)/buckets)
							if chi > upper || chi < lower {
								t.Errorf("chi-squared %.1f over %d buckets is outside [%.1f, %.1f], the interval a fair hash stays inside with probability 1-%g",
									chi, buckets, lower, upper, distributionAlpha)
							}
						})
					}
				}
			})
		}
	}
}

// keyShapes returns the key patterns the distribution tests hash. Real keys are
// not random: they share prefixes, they carry sequence numbers, and they are
// often fixed-width decimal, and each of those hides a different weakness.
func keyShapes() []struct {
	name string
	key  func(int) string
} {
	return []struct {
		name string
		key  func(int) string
	}{
		{"sequential", strconv.Itoa},
		{"common prefix", func(i int) string { return "user:session:token:" + strconv.Itoa(i) }},
		{"low entropy", func(i int) string { return fmt.Sprintf("%08d", i) }},
	}
}

const (
	// distributionAlpha is the significance level of every distribution test in
	// this package, per tail. It is one in a million rather than the customary
	// one in twenty because the suite checks a dozen or so combinations of
	// implementation and key shape on every run: at one in twenty the suite
	// would fail spuriously every other run, and a test that cries wolf stops
	// being read. At one in a million a spurious failure is a once in forty
	// thousand run event, which is rare enough that a failure is worth
	// investigating. Nothing is lost by the choice, because the flaw this test
	// looks for, a hash that ignores part of its input, does not produce a
	// statistic that is marginally too large; it produces one that is orders of
	// magnitude too large.
	distributionAlpha = 1e-6
	// distributionZ is the standard normal quantile for distributionAlpha,
	// which is what the approximation below is parameterised by.
	distributionZ = 4.753
)

// chiSquared returns the goodness-of-fit statistic of counts against a uniform
// expectation.
func chiSquared(counts []int, expected float64) float64 {
	chi := 0.0
	for _, c := range counts {
		d := float64(c) - expected
		chi += d * d / expected
	}
	return chi
}

// chiSquaredCritical returns the chi-squared value with df degrees of freedom
// that is exceeded with the probability whose standard normal quantile is z; a
// negative z gives the lower tail.
//
// It is the Wilson-Hilferty approximation, which is within a fraction of a
// percent for the degrees of freedom used here. Computing the value keeps the
// significance level visible in the test rather than buried in a number nobody
// can check, and it saves this std-only package from carrying a quantile table.
func chiSquaredCritical(df int, z float64) float64 {
	n := float64(df)
	t := 1 - 2/(9*n) + z*math.Sqrt(2/(9*n))
	return n * t * t * t
}

// This is the direct form of the failure the distribution test detects
// statistically: a hash that ignores part of its input. A key schedule that
// drops the tail of a partial block, a loop that stops one word early, or a
// seed folded in where it cancels all show up here as a bit of the key that can
// be flipped without moving the digest, and they show up at the exact bit
// rather than as a suspicious number in a chi-squared statistic.
//
// The lengths are chosen to leave a partial block in each implementation, since
// a whole-block key would exercise only the loop and never the tail.
func TestEveryInputBitChangesTheHash(t *testing.T) {
	for name, h := range hashers() {
		h := h
		{
			t.Run(name, func(t *testing.T) {
				for _, n := range []int{1, 7, 8, 9, 16, 17, 33, 64, 129, 250, 1100} {
					key := make([]byte, n)
					for i := range key {
						key[i] = byte(i*31 + 7)
					}
					want := h.Bytes(key)

					count4 := n * 8
					for bit := 0; bit < count4; bit++ {

						key[bit/8] ^= 1 << (bit % 8)
						if h.Bytes(key) == want {
							t.Errorf("flipping bit %d of a %d-byte key left the hash unchanged", bit, n)
						}
						key[bit/8] ^= 1 << (bit % 8)

					}

				}
			})
		}
	}
}

func TestShardIsInRangeForEveryCount(t *testing.T) {
	h := hash.NewMaphash()
	for _, n := range []int{0, 1, 2, 3, 7, 16, 17, 64, 100, 1024, 4096} {

		count5 := 1000
		for i := 0; i < count5; i++ {

			got := hash.Shard(h.String(strconv.Itoa(i)), n)
			limit := max(n, 1)
			if got < 0 || got >= limit {
				t.Fatalf("Shard(_, %d) = %d, outside [0, %d)", n, got, limit)
			}

		}

	}
}

// Shard counts that are not powers of two must work, so that a shard count can
// be tuned to the machine rather than to the arithmetic.
func TestShardCoversEveryBucketForAwkwardCounts(t *testing.T) {
	h := hash.NewMaphash()
	for _, n := range []int{3, 7, 17, 100} {
		seen := make([]bool, n)

		count6 := 100_000
		for i := 0; i < count6; i++ {

			seen[hash.Shard(h.String(strconv.Itoa(i)), n)] = true

		}

		for j, ok := range seen {
			if !ok {
				t.Errorf("with %d shards, shard %d never occurred", n, j)
			}
		}
	}
}

func TestFingerprintIsNeverZero(t *testing.T) {
	// Zero means "empty slot", so a real fingerprint must never be zero.
	if got := hash.Fingerprint(0); got == 0 {
		t.Error("Fingerprint(0) = 0")
	}
	h := hash.NewMaphash()

	count7 := 100_000
	for i := 0; i < count7; i++ {

		if hash.Fingerprint(h.String(strconv.Itoa(i))) == 0 {
			t.Fatalf("Fingerprint returned zero for key %d", i)
		}

	}

}

// The fingerprint must vary among keys that land in the same shard, or it
// filters nothing and every candidate's key is compared.
func TestFingerprintVariesWithinAShard(t *testing.T) {
	const shards = 64
	h := hash.NewMaphash()
	tags := map[uint8]int{}
	for i := 0; len(tags) < 200 && i < 1_000_000; i++ {
		k := strconv.Itoa(i)
		v := h.String(k)
		if hash.Shard(v, shards) == 0 {
			tags[hash.Fingerprint(v)]++
		}
	}
	if len(tags) < 200 {
		t.Errorf("only %d distinct fingerprints within one shard; the tag is correlated with the shard", len(tags))
	}
}

func TestMix64SpreadsSequentialIntegers(t *testing.T) {
	// Dense integer keys are the case a raw identity hash handles worst.
	const buckets = 256
	counts := make([]int, buckets)

	count8 := 200_000
	for i := 0; i < count8; i++ {

		counts[hash.Shard(hash.Mix64(uint64(i)), buckets)]++

	}

	expected := 200_000.0 / buckets
	chi := 0.0
	for _, c := range counts {
		d := float64(c) - expected
		chi += d * d / expected
	}
	if chi > 400 {
		t.Errorf("chi-squared %.1f: Mix64 clusters on sequential input", chi)
	}
}

func TestMix64IsReversibleEnoughToBeInjective(t *testing.T) {
	// The finaliser must not collide on small inputs, or dense integer keys
	// collide before they even reach the table.
	seen := make(map[uint64]uint64, 1<<16)

	count9 := uint64(1 << 16)
	for i := uint64(0); i < count9; i++ {

		v := hash.Mix64(i)
		if prev, ok := seen[v]; ok {
			t.Fatalf("Mix64 collided: %d and %d both give %d", prev, i, v)
		}
		seen[v] = i

	}

}

// FuzzHasher is a table over every implementation, because the properties it
// checks are properties of the Hasher contract rather than of any one hash: the
// string and byte paths agree, hashing is deterministic, and no input crashes.
// The last of those is the reason the corpus carries keys longer than any
// internal block size. Every one of these implementations reads its input in
// blocks and re-reads the final bytes of a partial one, so an off-by-one in the
// tail handling is an out-of-range index rather than a wrong digest, and it
// only appears at a length that no round-numbered example happens to hit.
func FuzzHasher(f *testing.F) {
	for _, s := range []string{"", "a", "hello", "\x00", "\xff\xfe", "a longer key with spaces"} {
		f.Add(s)
	}
	for _, s := range keyLengths() {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		for name, h := range hashers() {
			// The invariant the engines depend on.
			if h.String(s) != h.Bytes([]byte(s)) {
				t.Fatalf("%s: String and Bytes disagree on %q", name, s)
			}
			// Determinism.
			if first, second := h.String(s), h.String(s); first != second {
				t.Fatalf("%s: hashing %q is not deterministic", name, s)
			}
			// Equal keys hash equally, including when one is a fresh copy.
			if h.String(s) != h.String(string([]byte(s))) {
				t.Fatalf("%s: a copy of %q hashed differently", name, s)
			}
			// The empty slice and the nil slice are the same key.
			if s == "" && h.Bytes(nil) != h.Bytes([]byte{}) {
				t.Fatalf("%s: the nil key and the empty key hashed differently", name)
			}

			v := h.String(s)
			if fp := hash.Fingerprint(v); fp == 0 {
				t.Fatalf("%s: fingerprint is zero, which means empty", name)
			}
			for _, n := range []int{1, 2, 7, 64, 1000} {
				if got := hash.Shard(v, n); got < 0 || got >= n {
					t.Fatalf("%s: Shard(_, %d) = %d", name, n, got)
				}
			}
		}
	})
}

func FuzzMix64(f *testing.F) {
	f.Add(uint64(0))
	f.Add(uint64(1))
	f.Add(uint64(math.MaxUint64))
	f.Fuzz(func(t *testing.T, x uint64) {
		first, second := hash.Mix64(x), hash.Mix64(x)
		if first != second {
			t.Fatal("Mix64 is not deterministic")
		}
		if x != 0 && hash.Mix64(x) == hash.Mix64(0) {
			t.Fatalf("Mix64(%d) collided with Mix64(0)", x)
		}
	})
}

// The three consumers of one hash must not overlap. This is the general form of
// the bug TestFingerprintVariesWithinAShard found: any pair that reads the same
// bits carries the same information twice, and one of them stops doing its job.
func TestHashConsumersDoNotOverlap(t *testing.T) {
	const (
		shards  = 64
		buckets = 1024 // a table's bucket index, taken from the low bits
	)
	h := hash.NewMaphash()

	type cell struct{ tag, bucket int }
	perShard := map[int]map[cell]int{}

	count10 := 200_000
	for i := 0; i < count10; i++ {

		v := h.String("key:" + strconv.Itoa(i))
		s := hash.Shard(v, shards)
		c := cell{
			tag:    int(hash.Fingerprint(v)),
			bucket: int(v & (buckets - 1)),
		}
		if perShard[s] == nil {
			perShard[s] = map[cell]int{}
		}
		perShard[s][c]++

	}

	for s, cells := range perShard {
		tags := map[int]bool{}
		bucketsSeen := map[int]bool{}
		for c := range cells {
			tags[c.tag] = true
			bucketsSeen[c.bucket] = true
		}
		// Roughly 3000 keys land in each shard, so both dimensions should be
		// well populated. A collapse in either means the bits overlap.
		if len(tags) < 200 {
			t.Fatalf("shard %d saw only %d distinct fingerprints", s, len(tags))
		}
		if len(bucketsSeen) < 512 {
			t.Fatalf("shard %d saw only %d distinct bucket indices", s, len(bucketsSeen))
		}
	}
}
