package hash

import (
	"strconv"
	"testing"
	"unsafe"
)

// The cache line every layout claim in this file is stated against.
const cacheLine = 64

// A hasher is on the hot path of every lookup, and its layout is part of its
// cost. Three of the four implementations are held by value, so their size is
// copied wherever the store is copied and wants to stay in one register; the
// fourth carries a secret and is held by pointer for exactly that reason. These
// tests pin the sizes and offsets so that a field added or reordered in a later
// change fails here, in the commit that did it, rather than turning up months
// later as a benchmark that has quietly regressed.

// A hasher that fits in one word is passed in a register rather than copied
// through memory, which is why these three carry a seed and nothing else.
func TestSingleWordHashersStayOneWord(t *testing.T) {
	for _, c := range []struct {
		name string
		size uintptr
	}{
		{"Maphash", unsafe.Sizeof(Maphash{})},
		{"WyHash", unsafe.Sizeof(WyHash{})},
		{"Mix64Hasher", unsafe.Sizeof(Mix64Hasher{})},
	} {
		if c.size != 8 {
			t.Errorf("%s is %d bytes, want 8: a hasher held by value must fit in one word", c.name, c.size)
		}
	}
}

// Maphash holds a hash/maphash seed, so its size is the standard library's to
// choose. The check above pins it anyway: if a release of Go widens the seed,
// this module's hashers stop fitting in a register, and that is worth being
// told about rather than discovering in a profile.
func TestMaphashHoldsNothingButItsSeed(t *testing.T) {
	if got := unsafe.Offsetof(Maphash{}.seed); got != 0 {
		t.Errorf("Maphash.seed is at offset %d, want 0", got)
	}
}

// XXH3 is the one implementation with state worth laying out. It holds two
// 192-byte secrets, which is why it is constructed by pointer: copying 392
// bytes per call would cost more than hashing a short key.
//
// The two secrets sit at multiples of the cache line so that they share
// whatever alignment the allocator gives the struct. The long path reads the
// secret 64 bytes at a time, in step with the 64-byte stripes it reads from the
// key, so a secret starting mid-line would touch one extra line per stripe for
// the whole of a long key.
func TestXXH3Layout(t *testing.T) {
	// The packing this pins is a property of the 64-bit builds these engines are
	// tuned for. On a 32-bit target a uint64 aligns to four bytes and a pointer
	// is four bytes wide, so the sizes, offsets and alignments differ by
	// construction, and asserting the 64-bit numbers there would be testing the
	// compiler rather than this code. The library must still build and pass on
	// those targets, which is what the cross-build job checks.
	if strconv.IntSize != 64 {
		t.Skip("the layout is pinned for 64-bit builds")
	}

	var h XXH3

	if got := unsafe.Sizeof(h); got != 392 {
		t.Errorf("XXH3 is %d bytes, want 392 (two 192-byte secrets and a seed)", got)
	}
	for _, c := range []struct {
		name string
		off  uintptr
		want uintptr
	}{
		{"base", unsafe.Offsetof(h.base), 0},
		{"secret", unsafe.Offsetof(h.secret), 192},
		{"seed", unsafe.Offsetof(h.seed), 384},
	} {
		if c.off != c.want {
			t.Errorf("XXH3.%s is at offset %d, want %d", c.name, c.off, c.want)
		}
	}
	for _, c := range []struct {
		name string
		off  uintptr
	}{
		{"base", unsafe.Offsetof(h.base)},
		{"secret", unsafe.Offsetof(h.secret)},
	} {
		if c.off%cacheLine != 0 {
			t.Errorf("XXH3.%s starts at offset %d, which is not a multiple of the %d-byte cache line", c.name, c.off, cacheLine)
		}
	}
	if got := unsafe.Alignof(h); got != 8 {
		t.Errorf("XXH3 is %d-byte aligned, want 8", got)
	}
	// The secret is read as 64-bit words at fixed offsets, so its length must
	// stay a whole number of them as well as a whole number of cache lines.
	if xxh3SecretSize%cacheLine != 0 || xxh3SecretSize%8 != 0 {
		t.Errorf("the secret is %d bytes, which is not a whole number of cache lines", xxh3SecretSize)
	}
}

// The stripe, the block and the secret are one shape, not three constants that
// happen to work: a block is as many stripes as the secret can key at eight
// bytes of secret per stripe. A change to one of them that is not a change to
// the others produces a hash that is no longer XXH3, and the published vectors
// would catch that, but this says why rather than merely that.
func TestXXH3ConstantsAgree(t *testing.T) {
	if xxh3StripesPerBlock != (xxh3SecretSize-xxh3Stripe)/8 {
		t.Error("the stripes per block no longer follow from the secret size")
	}
	if xxh3BlockLen != xxh3Stripe*xxh3StripesPerBlock {
		t.Error("the block length no longer follows from the stripe count")
	}
	if xxh3SecretMin > xxh3SecretSize {
		t.Error("the short paths read past the end of the secret")
	}
}
