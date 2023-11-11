package swiss

import (
	"math/rand"
	"testing"
)

// The encoding's whole job is that its three states cannot be mistaken for one
// another. A fingerprint that could equal a marker would make a probe read a
// slot holding no key; a marker that could equal a fingerprint would make a
// probe stop where a key still lies beyond. Both are silent: the table returns
// a wrong answer and nothing crashes.
//
// This is driven from the encoding rather than from the literal values, so it
// still holds if the markers are renumbered.
func TestControlStatesCannotBeConfused(t *testing.T) {
	if ctrlEmpty == ctrlDeleted {
		t.Fatal("the empty and deleted markers are the same value, so a probe cannot tell a hole from a passage")
	}

	seen := make(map[uint8]bool, 1<<ctrlBits)

	count :=
		// Far more hashes than there are fingerprints, so a fingerprint that
		// escaped its seven bits for some hash would show up here.
		uint64(1) << 16
	for h := uint64(0); h < count; h++ {

		fp := ctrlFull(h)
		switch fp {
		case ctrlEmpty:
			t.Fatalf("hash %#x has fingerprint %#08b, which is the empty marker", h, fp)
		case ctrlDeleted:
			t.Fatalf("hash %#x has fingerprint %#08b, which is the deleted marker", h, fp)
		}
		if fp&0x80 != 0 {
			t.Fatalf("hash %#x has fingerprint %#08b, which sets the state bit", h, fp)
		}
		seen[fp] = true

	}

	if len(seen) != 1<<ctrlBits {
		t.Errorf("the encoding produced %d distinct fingerprints, want %d: it is not using all %d hash bits",
			len(seen), 1<<ctrlBits, ctrlBits)
	}

	// Both markers must carry the state bit, because the insert path decides
	// what a slot holds from that bit alone.
	if ctrlEmpty&0x80 == 0 || ctrlDeleted&0x80 == 0 {
		t.Error("a marker does not set the state bit, so matchFree would miss it")
	}
}

// A probe is only as good as its match: this drives every matcher against a
// scalar reading of the same control word, over words built from the encoding
// itself. A false negative loses a key that is present. A false positive costs
// a key comparison, and would let the cheaper SWAR form that borrows across
// byte boundaries pass unnoticed, which is exactly the difference this package
// documents and relies on.
func TestMatchersAgreeWithReadingTheBytes(t *testing.T) {
	rng := rand.New(rand.NewSource(1))

	for remaining := 20000; remaining > 0; remaining-- {

		var want [GroupSize]uint8
		w := emptyWord

		count2 := GroupSize
		for s := 0; s < count2; s++ {

			var c uint8
			switch rng.Intn(3) {
			case 0:
				c = ctrlEmpty
			case 1:
				c = ctrlDeleted
			default:
				c = ctrlFull(rng.Uint64())
			}
			want[s] = c
			w = withCtrl(w, s, c)

		}

		count3 := GroupSize
		for s := 0; s < count3; s++ {

			if got := ctrlAt(w, s); got != want[s] {
				t.Fatalf("ctrlAt(%#016x, %d) = %#08b, want %#08b", w, s, got, want[s])
			}

		}

		count4 :=

			// Probe for every fingerprint the encoding can make, plus both markers.
			uint64(1) << ctrlBits
		for probe := uint64(0); probe < count4; probe++ {

			checkMatch(t, w, want, ctrlFull(probe), matchByte(w, ctrlFull(probe)))

		}

		checkMatch(t, w, want, ctrlEmpty, matchEmpty(w))
		checkMatch(t, w, want, ctrlDeleted, matchDeleted(w))

		var free, occupied uint64

		count5 := GroupSize
		for s := 0; s < count5; s++ {

			if want[s]&0x80 != 0 {
				free |= 0x80 << (s * 8)
			} else {
				occupied |= 0x80 << (s * 8)
			}

		}

		if got := matchFree(w); got != free {
			t.Fatalf("matchFree(%#016x) = %#016x, want %#016x", w, got, free)
		}
		if got := matchOccupied(w); got != occupied {
			t.Fatalf("matchOccupied(%#016x) = %#016x, want %#016x", w, got, occupied)
		}

	}

}

// checkMatch compares a match word against the slots that actually hold c.
func checkMatch(t *testing.T, w uint64, want [GroupSize]uint8, c uint8, got uint64) {
	t.Helper()

	var expect uint64

	count6 := GroupSize
	for s := 0; s < count6; s++ {

		if want[s] == c {
			expect |= 0x80 << (s * 8)
		}

	}

	if got != expect {
		t.Fatalf("match for %#08b in %#016x = %#016x, want %#016x", c, w, got, expect)
	}
}

// A match word is read one slot at a time, lowest first, and this is the loop
// every caller writes. It is checked here so that the callers do not each have
// to be trusted to have written it correctly.
func TestSlotIndexWalksAMatchWordInOrder(t *testing.T) {

	count7 := uint64(1) << GroupSize
	for bits := uint64(0); bits < count7; bits++ {

		var m uint64
		var want []int

		count8 := GroupSize
		for s := 0; s < count8; s++ {

			if bits&(1<<s) != 0 {
				m |= 0x80 << (s * 8)
				want = append(want, s)
			}

		}

		var got []int
		for x := m; x != 0; x &= x - 1 {
			got = append(got, slotIndex(x))
		}
		if len(got) != len(want) {
			t.Fatalf("walking %#016x visited %v, want %v", m, got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("walking %#016x visited %v, want %v", m, got, want)
			}
		}

	}

}
