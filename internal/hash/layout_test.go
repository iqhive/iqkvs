package hash

import (
	"testing"
	"unsafe"
)

// A hasher is on the hot path of every lookup, and its layout is part of its
// cost. Three of the four implementations are held by value, so their size is
// copied wherever the store is copied and wants to stay in one register; the
// fourth carries key words derived from its seed and is held by pointer for
// exactly that reason. These tests pin the sizes and offsets so that a field
// added or reordered in a later change fails here, in the commit that did it,
// rather than turning up months later as a benchmark that has quietly
// regressed.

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

// IQHash is the one implementation held by pointer. It holds the key words its
// seed expands into, 55 of them, three of those again at its head, the empty
// key's digest and the seed: sixty words, 480 bytes, which is the layout of
// the module it is ported from. The expansion is a loop of redrawn splitmix64
// draws that costs far more than hashing a short key, so the words are kept
// rather than derived per call; and at sixty words the hasher is not one to
// copy wherever a store is copied, so the words are read through the pointer
// from one place.
//
// The three words an eight-byte key needs come first, side by side, so that
// such a key reads them together rather than from three places across the
// hasher, and the seed comes last, because no hash reads it; only Seed does. Pinning the offsets means that a field added
// in front of the words, which every hash reads, fails here rather than in a
// benchmark.
func TestIQHashLayout(t *testing.T) {
	var h IQHash

	if got := unsafe.Sizeof(h); got != 480 {
		t.Errorf("IQHash is %d bytes, want 480 (three head words, 55 key words, the empty digest and a seed)", got)
	}
	for _, c := range []struct {
		name string
		off  uintptr
		want uintptr
	}{
		{"u", unsafe.Offsetof(h.u), 0},
		{"iqKeys", unsafe.Offsetof(h.iqKeys), 24},
		{"empty", unsafe.Offsetof(h.empty), 464},
		{"seed", unsafe.Offsetof(h.seed), 472},
	} {
		if c.off != c.want {
			t.Errorf("IQHash.%s is at offset %d, want %d", c.name, c.off, c.want)
		}
	}
	if got := unsafe.Alignof(h); got != 8 {
		t.Errorf("IQHash is %d-byte aligned, want 8", got)
	}
}
