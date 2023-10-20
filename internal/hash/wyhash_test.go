package hash_test

import (
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/internal/hash"
)

// These are the test vectors published with wyhash final version 3, each with
// the seed the reference states it against. They are the only evidence that
// this file implements wyhash rather than something that merely behaves like a
// hash, which is what every other test in this package would accept.
//
// Between them they exercise every path of the algorithm: the empty key, the
// one to three byte key, the four to sixteen byte key, the seventeen to
// forty-eight byte key that runs only the sixteen-byte loop, and two keys past
// forty-eight bytes that run the three parallel chains and then fall into that
// loop with different amounts left over. The seeds differ from vector to vector
// in the reference, which is deliberate here too: a seed folded in at the wrong
// point would pass a table that used one seed throughout.
func TestWyHashPublishedVectors(t *testing.T) {
	for _, v := range []struct {
		in   string
		seed uint64
		want uint64
	}{
		{"", 0, 0x0409638ee2bde459},
		{"a", 1, 0xa8412d091b5fe0a9},
		{"abc", 2, 0x32dd92e4b2915153},
		{"message digest", 3, 0x8619124089a3a16b},
		{"abcdefghijklmnopqrstuvwxyz", 4, 0x7a43afb61d7f5f40},
		{"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789", 5, 0xff42329b90e50d58},
		{strings.Repeat("1234567890", 8), 6, 0xc39cab13b115aad3},
	} {
		h := hash.NewWyHashSeeded(v.seed)
		if got := h.String(v.in); got != v.want {
			t.Errorf("String(%d bytes) with seed %d = %#016x, want %#016x", len(v.in), v.seed, got, v.want)
		}
		if got := h.Bytes([]byte(v.in)); got != v.want {
			t.Errorf("Bytes(%d bytes) with seed %d = %#016x, want %#016x", len(v.in), v.seed, got, v.want)
		}
	}
}

// The seed must reach keys of every length. wyhash mixes it into the state
// before it reads any input and carries it to the final round, so a key of any
// length should move when the seed moves; a length that does not is a length
// whose path has lost the seed somewhere.
func TestWyHashSeedReachesEveryLengthPath(t *testing.T) {
	unseeded := hash.NewWyHashSeeded(0)
	seeded := hash.NewWyHashSeeded(fixedSeed)
	for _, n := range []int{0, 1, 3, 4, 16, 17, 48, 49, 97, 1024} {
		in := strings.Repeat("k", n)
		if unseeded.String(in) == seeded.String(in) {
			t.Errorf("a key of %d bytes hashed the same seeded and unseeded", n)
		}
	}
}

// The seed is recorded so that a store can reconstruct the same hasher for a
// persisted image; a hasher that forgot it would leave the image unreadable.
func TestWyHashRemembersItsSeed(t *testing.T) {
	h := hash.NewWyHashSeeded(fixedSeed)
	if h.Seed() != fixedSeed {
		t.Errorf("Seed() = %#x, want %#x", h.Seed(), uint64(fixedSeed))
	}
	if h.String("key") != hash.NewWyHashSeeded(h.Seed()).String("key") {
		t.Error("two hashers built from the same seed disagreed")
	}
}
