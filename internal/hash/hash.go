package hash

import "hash/maphash"

// Hasher maps a key to a 64-bit hash.
//
// One hash per operation is computed and then reused for everything that needs
// one: the directory index, the bucket index and the tag or fingerprint. Callers
// must not assume any relationship between the value and the key beyond
// determinism and the equivalence invariant.
type Hasher interface {
	// String returns the hash of s.
	String(s string) uint64
	// Bytes returns the hash of b. It must equal String(string(b)).
	Bytes(b []byte) uint64
}

// Maphash hashes with the standard library's hash/maphash.
//
// It is the default: it is in the standard library, so it costs the root module
// no dependency; it is seeded, so it resists hash flooding; and it is
// maintained by the Go team, so it tracks the architectures Go supports.
type Maphash struct {
	seed maphash.Seed
}

// NewMaphash returns a hasher with a randomly chosen seed.
func NewMaphash() Maphash { return Maphash{seed: maphash.MakeSeed()} }

// NewMaphashSeeded returns a hasher with a caller-chosen seed, for callers that
// need hashing to be reproducible across runs. It trades flood resistance for
// reproducibility, so it is not the default.
func NewMaphashSeeded(seed maphash.Seed) Maphash { return Maphash{seed: seed} }

// Seed returns the seed in use, so that a store can record it alongside a
// persisted image.
func (h Maphash) Seed() maphash.Seed { return h.seed }

// String returns the hash of s.
func (h Maphash) String(s string) uint64 { return maphash.String(h.seed, s) }

// Bytes returns the hash of b.
func (h Maphash) Bytes(b []byte) uint64 { return maphash.Bytes(h.seed, b) }

// Comparable returns a hash function for any comparable key type, for the
// generic in-process store.
//
// It is a separate constructor rather than part of Hasher because Hasher is
// about byte-shaped keys: an integer key should be mixed, not hashed as bytes,
// and forcing it through a byte interface would cost a conversion on the hot
// path. It is the route that store takes by default and under a Maphash it is
// given; Mix64Hasher.Uint64 is the other route it offers, for a key that is
// one machine word.
func Comparable[K comparable](seed maphash.Seed) func(K) uint64 {
	return func(k K) uint64 { return maphash.Comparable(seed, k) }
}

// Mix64 is a bit finaliser for keys that are already integers.
//
// Integer keys frequently arrive dense and sequential, and a table that indexes
// by the low bits of such a key clusters badly. This spreads entropy across all
// 64 bits for the cost of a few arithmetic instructions and no memory access.
// It is the splitmix64 finaliser.
//
// It is not seeded, so it does not resist hash flooding on its own, and
// nothing hashes a key through it directly. Mix64Hasher is the seeded form,
// folding a per-instance seed into the word before this finalises it, and it
// is what the generic store hashes an integer key through when a configuration
// selects it.
func Mix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

// Fingerprint derives a small tag from a hash, for tables that compare tags
// before touching a key.
//
// The three consumers of a hash must not overlap, or they carry the same
// information twice. Shard takes the top 32 bits; a table's bucket index takes
// the low bits; so the tag takes bits 24 to 31, which neither of the others
// reads. Drawing the tag from the same end as the shard would make it nearly
// constant within a shard, and it would filter nothing: every candidate's key
// would still be compared. The test that discovered exactly that failure is
// TestFingerprintVariesWithinAShard.
//
// The result is never zero, so that zero can mean "empty slot" without a
// separate occupancy bitmap. Forcing zero to one gives that one value twice the
// frequency of the others, which costs an occasional extra key comparison and
// saves a whole bitmap.
func Fingerprint(h uint64) uint8 {
	tag := uint8((h >> 24) & 0xff)
	if tag == 0 {
		return 1
	}
	return tag
}

// Shard maps a hash onto one of n shards, for any n, not only powers of two.
//
// It uses the multiply-shift reduction: take the high 32 bits of the hash,
// multiply by n, and keep the high half of the product. That is one multiply
// and one shift, against a division for a modulo, and unlike masking it does
// not require n to be a power of two, so shard counts can be tuned to the
// machine rather than to the arithmetic.
//
// It draws from the top 32 bits, leaving the low bits for a table's bucket
// index and bits 24 to 31 for the fingerprint, so that the three uses of one
// hash do not carry overlapping information.
func Shard(h uint64, n int) int {
	if n <= 1 {
		return 0
	}
	return int((h >> 32) * uint64(n) >> 32)
}
