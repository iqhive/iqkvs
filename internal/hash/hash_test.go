package hash_test

import (
	"fmt"
	"hash/maphash"
	"math"
	"strconv"
	"testing"

	"github.com/iqhive/iqkvs/internal/hash"
)

// hashers returns every implementation, so that the invariants below are
// checked against all of them rather than against whichever is the default.
func hashers() map[string]hash.Hasher {
	seed := maphash.MakeSeed()
	return map[string]hash.Hasher{
		"maphash":        hash.NewMaphash(),
		"maphash/seeded": hash.NewMaphashSeeded(seed),
	}
}

// The engines take a key as a string on one path and as bytes on another. If
// the two disagree, a key written one way is invisible when read the other, and
// the store silently loses data.
func TestStringAndBytesAgree(t *testing.T) {
	for name, h := range hashers() {
		h := h
		{
			t.Run(name, func(t *testing.T) {
				for _, s := range []string{"", "a", "hello", "\x00\xff", string(make([]byte, 1024))} {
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
				for rangeIndex := 0; rangeIndex < 100; rangeIndex++ {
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
	for i := 0; i < n; i++ {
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
	for i := 0; i < 64; i++ {
		k := "key:" + strconv.Itoa(i)
		if a.String(k) != b.String(k) {
			t.Fatalf("hashers with the same seed disagreed on %q", k)
		}
	}
}

// A hash that clusters lengthens probe sequences, so quality is measured, not
// assumed. This is a chi-squared test over bucket occupancy: a good hash gives
// a statistic near the number of buckets.
func TestDistributionIsNotClustered(t *testing.T) {
	const (
		buckets = 256
		keys    = 200_000
	)
	for name, h := range hashers() {
		h := h
		{
			t.Run(name, func(t *testing.T) {
				for _, shape := range []struct {
					name string
					key  func(int) string
				}{
					{"sequential", strconv.Itoa},
					{"common prefix", func(i int) string { return "user:session:token:" + strconv.Itoa(i) }},
					{"low entropy", func(i int) string { return fmt.Sprintf("%08d", i) }},
				} {
					shape := shape
					{
						t.Run(shape.name, func(t *testing.T) {
							counts := make([]int, buckets)
							for i := 0; i < keys; i++ {
								counts[hash.Shard(h.String(shape.key(i)), buckets)]++
							}
							expected := float64(keys) / buckets
							chi := 0.0
							for _, c := range counts {
								d := float64(c) - expected
								chi += d * d / expected
							}
							// For 255 degrees of freedom the 99.9th percentile is
							// around 330. A hash that clusters produces a statistic far
							// above that; a suspiciously uniform one falls far below.
							if chi > 400 || chi < 150 {
								t.Errorf("chi-squared %.1f over %d buckets suggests a distribution problem", chi, buckets)
							}
						})
					}
				}
			})
		}
	}
}

func TestShardIsInRangeForEveryCount(t *testing.T) {
	h := hash.NewMaphash()
	for _, n := range []int{0, 1, 2, 3, 7, 16, 17, 64, 100, 1024, 4096} {
		for i := 0; i < 1000; i++ {
			got := hash.Shard(h.String(strconv.Itoa(i)), n)
			limit := n
			if limit < 1 {
				limit = 1
			}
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
		for i := 0; i < 100_000; i++ {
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
	for i := 0; i < 100_000; i++ {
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
	for i := 0; i < 200_000; i++ {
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
	for i := uint64(0); i < uint64(1<<16); i++ {
		v := hash.Mix64(i)
		if prev, ok := seen[v]; ok {
			t.Fatalf("Mix64 collided: %d and %d both give %d", prev, i, v)
		}
		seen[v] = i
	}
}

func FuzzHasher(f *testing.F) {
	for _, s := range []string{"", "a", "hello", "\x00", "\xff\xfe", "a longer key with spaces"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		h := hash.NewMaphash()

		// The invariant the engines depend on.
		if h.String(s) != h.Bytes([]byte(s)) {
			t.Fatalf("String and Bytes disagree on %q", s)
		}
		// Determinism.
		first, second := h.String(s), h.String(s)
		if first != second {
			t.Fatalf("hashing %q is not deterministic", s)
		}
		// Equal keys hash equally, including when one is a fresh copy.
		if h.String(s) != h.String(string([]byte(s))) {
			t.Fatalf("a copy of %q hashed differently", s)
		}

		v := h.String(s)
		if fp := hash.Fingerprint(v); fp == 0 {
			t.Fatal("fingerprint is zero, which means empty")
		}
		for _, n := range []int{1, 2, 7, 64, 1000} {
			if got := hash.Shard(v, n); got < 0 || got >= n {
				t.Fatalf("Shard(_, %d) = %d", n, got)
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

	for i := 0; i < 200_000; i++ {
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
