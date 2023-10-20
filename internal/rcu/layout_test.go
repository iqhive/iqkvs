package rcu

import (
	"strconv"
	"testing"
	"unsafe"
)

// TestGuardIsOneCacheLine pins the shape of the word a reader writes on every
// read. A guard that grew past a line, or lost the padding that keeps it alone
// on one, would put one reader's store in the line another reader loads, and
// the false sharing that follows is the failure this design exists to avoid. It
// would cost throughput on a benchmark rather than fail anything, which is why
// it is pinned here instead.
func TestGuardIsOneCacheLine(t *testing.T) {
	if CacheLine != 64 {
		t.Fatalf("the padding is sized for a %d byte cache line, want 64", CacheLine)
	}
	var g Guard
	if got := unsafe.Sizeof(g); got != CacheLine {
		t.Errorf("a guard is %d bytes, want %d", got, uintptr(CacheLine))
	}
	if got := unsafe.Offsetof(g.token); got != 0 {
		t.Errorf("a guard's token is at offset %d, want 0 so that an aligned guard aligns its word", got)
	}
	if got := unsafe.Alignof(g); got != 8 {
		t.Errorf("a guard aligns to %d bytes, want 8", got)
	}
}

// TestSlotHeaderIsOneCacheLine pins the other half of the separation. The state
// word of one slot is written by every reader that acquires or releases that
// generation, so two slots sharing a line would make readers of different
// generations, and the writer recycling a third, contend on one line.
//
// The size of a slot does not depend on the size of the generation it carries,
// because the payload sits behind a pointer. That is deliberate: an inline
// payload would set the distance between two state words by the size of a
// table, which is exactly the sort of accident this test catches.
func TestSlotHeaderIsOneCacheLine(t *testing.T) {
	// The packing this pins is a property of the 64-bit builds these engines are
	// tuned for. On a 32-bit target a uint64 aligns to four bytes and a pointer
	// is four bytes wide, so the sizes, offsets and alignments differ by
	// construction, and asserting the 64-bit numbers there would be testing the
	// compiler rather than this code. The library must still build and pass on
	// those targets, which is what the cross-build job checks.
	if strconv.IntSize != 64 {
		t.Skip("the layout is pinned for 64-bit builds")
	}

	var (
		small Slot[uint64]
		large Slot[[9]string]
	)
	if got := unsafe.Sizeof(small); got != CacheLine {
		t.Errorf("a slot is %d bytes, want %d", got, uintptr(CacheLine))
	}
	if got := unsafe.Sizeof(large); got != CacheLine {
		t.Errorf("a slot carrying a large payload is %d bytes, want %d, so the payload must be behind a pointer", got, uintptr(CacheLine))
	}
	if got := unsafe.Offsetof(small.state); got != 0 {
		t.Errorf("a slot's state word is at offset %d, want 0", got)
	}
	if got := unsafe.Offsetof(small.value); got != 8 {
		t.Errorf("a slot's payload pointer is at offset %d, want 8", got)
	}
	if got := unsafe.Offsetof(small.index); got != 16 {
		t.Errorf("a slot's index is at offset %d, want 16", got)
	}
}

// TestNoTwoHotWordsOfARingShareACacheLine checks the separation the ring's
// padding is for, rather than the offsets that padding produces. The published
// token is stored by the writer and loaded twice by every reader on every
// acquisition, and a slot's state word is written by every reader that acquires
// or releases that generation, so two of those words in one line would make
// readers of different generations, and the writer recycling a third, contend
// on a line none of them share anything else with.
//
// Offsets alone do not say that, which is what makes this worth measuring on
// real rings. A ring whose size is not a whole number of cache lines is handed
// out by the allocator on a stride that is not one either, so a good half of
// all rings would begin part way through a line however carefully the fields
// inside them were spaced, and every hot word in those rings would share its
// line with the tail of whatever object came before it.
func TestNoTwoHotWordsOfARingShareACacheLine(t *testing.T) {
	// The packing this pins is a property of the 64-bit builds these engines are
	// tuned for. On a 32-bit target a uint64 aligns to four bytes and a pointer
	// is four bytes wide, so the sizes, offsets and alignments differ by
	// construction, and asserting the 64-bit numbers there would be testing the
	// compiler rather than this code. The library must still build and pass on
	// those targets, which is what the cross-build job checks.
	if strconv.IntSize != 64 {
		t.Skip("the layout is pinned for 64-bit builds")
	}

	if CacheLine != 64 {
		t.Fatalf("the padding is sized for a %d byte cache line, want 64", CacheLine)
	}
	// Enough rings that an allocator stride which happened to align only some
	// of them could not plausibly align all of these.
	const rings = 256
	kept := make([]*Ring[generation], 0, rings)

	for remaining := rings; remaining > 0; remaining-- {

		r := NewRing[generation](nil)
		kept = append(kept, r)

		if over := unsafe.Sizeof(*r) % CacheLine; over != 0 {
			t.Fatalf("a ring is %d bytes, which is %d past a whole number of cache lines, so the allocator cannot place every ring on a line boundary", unsafe.Sizeof(*r), over)
		}
		if into := uintptr(unsafe.Pointer(r)) % CacheLine; into != 0 {
			t.Fatalf("a ring begins %d bytes into a cache line, so its hot words share lines with whatever the allocator placed around it", into)
		}

		lines := make(map[uintptr]string)
		claim := func(word unsafe.Pointer, name string) {
			line := uintptr(word) / CacheLine
			if other, taken := lines[line]; taken {
				t.Fatalf("%s shares a cache line with %s", name, other)
			}
			lines[line] = name
		}
		claim(unsafe.Pointer(&r.published), "the published token")
		for i := range r.slots {
			i := i
			{
				claim(unsafe.Pointer(&r.slots[i].state), "the state word of slot "+strconv.Itoa(i))
			}
		}

	}

	if len(kept) != rings {
		t.Fatalf("the test measured %d rings, want %d", len(kept), rings)
	}
}
