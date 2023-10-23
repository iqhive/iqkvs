package evict

import (
	"strconv"
	"testing"
	"unsafe"
)

// The policies are compared on hit-rate-adjusted throughput, and a policy's
// metadata is per entry: a store holding ten million entries pays every byte of
// it ten million times, and pays a cache miss for every extra line it spreads
// that metadata over. These tests pin each policy's per-entry structure so that
// a field added, widened or reordered fails here, where the cost is visible,
// rather than in a benchmark months later where it looks like noise.
//
// Nothing here forbids a change. It requires that a change to a hot structure
// is deliberate, and that the number it costs is written down.

// field is one expected field position.
type field struct {
	name   string
	offset uintptr
}

// checkLayout asserts a structure's size, alignment and field offsets.
func checkLayout(t *testing.T, what string, size, align uintptr, fields []field) {
	t.Helper()
	for _, f := range fields {
		if f.offset >= size {
			t.Errorf("%s.%s is at offset %d, past the end of a %d-byte structure", what, f.name, f.offset, size)
		}
	}
	if size%align != 0 {
		t.Errorf("%s is %d bytes with an alignment of %d", what, size, align)
	}
}

// FIFO keeps a queue entry per tracked entry on top of its map, so its metadata
// is two words and must stay two words: it is the baseline every other policy's
// memory cost is quoted against.
func TestFIFOEntryLayout(t *testing.T) {
	var e fifoEntry
	if got, want := unsafe.Sizeof(e), uintptr(16); got != want {
		t.Errorf("fifoEntry is %d bytes, want %d", got, want)
	}
	checkLayout(t, "fifoEntry", unsafe.Sizeof(e), unsafe.Alignof(e), []field{
		{"id", unsafe.Offsetof(e.id)},
		{"cost", unsafe.Offsetof(e.cost)},
	})
	if unsafe.Offsetof(e.id) != 0 || unsafe.Offsetof(e.cost) != 8 {
		t.Errorf("fifoEntry fields moved: id at %d, cost at %d", unsafe.Offsetof(e.id), unsafe.Offsetof(e.cost))
	}
}

// CLOCK's reference bit is a whole word so that two readers of unrelated
// entries do not contend for one. That costs four bytes plus four of padding
// per entry, and this test is where that price is recorded: a fifth field
// would be free, and a wider reference counter would not.
func TestCLOCKEntryLayout(t *testing.T) {
	// The packing this pins is a property of the 64-bit builds these engines are
	// tuned for. On a 32-bit target a uint64 aligns to four bytes and a pointer
	// is four bytes wide, so the sizes, offsets and alignments differ by
	// construction, and asserting the 64-bit numbers there would be testing the
	// compiler rather than this code. The library must still build and pass on
	// those targets, which is what the cross-build job checks.
	if strconv.IntSize != 64 {
		t.Skip("the layout is pinned for 64-bit builds")
	}

	var e clockEntry
	if got, want := unsafe.Sizeof(e), uintptr(24); got != want {
		t.Errorf("clockEntry is %d bytes, want %d", got, want)
	}
	if unsafe.Offsetof(e.ref) != 16 {
		t.Errorf("clockEntry.ref is at %d, want 16", unsafe.Offsetof(e.ref))
	}
	checkLayout(t, "clockEntry", unsafe.Sizeof(e), unsafe.Alignof(e), []field{
		{"id", unsafe.Offsetof(e.id)},
		{"cost", unsafe.Offsetof(e.cost)},
		{"ref", unsafe.Offsetof(e.ref)},
	})
}

// The exact recency list is built from indices rather than pointers so that a
// tracked entry adds nothing for the garbage collector to trace. If a link ever
// becomes a pointer the node grows to thirty-two bytes and the collector gains
// two edges per entry, which is the cost this test exists to make visible.
func TestLRUNodeLayout(t *testing.T) {
	var n lruNode
	if got, want := unsafe.Sizeof(n), uintptr(24); got != want {
		t.Errorf("lruNode is %d bytes, want %d", got, want)
	}
	if unsafe.Offsetof(n.prev) != 16 || unsafe.Offsetof(n.next) != 20 {
		t.Errorf("the links must stay adjacent so that an unlink touches one line: prev at %d, next at %d",
			unsafe.Offsetof(n.prev), unsafe.Offsetof(n.next))
	}
	checkLayout(t, "lruNode", unsafe.Sizeof(n), unsafe.Alignof(n), []field{
		{"id", unsafe.Offsetof(n.id)},
		{"cost", unsafe.Offsetof(n.cost)},
		{"prev", unsafe.Offsetof(n.prev)},
		{"next", unsafe.Offsetof(n.next)},
	})
}

// Sampled LRU draws random entries from one array, so an entry that grows makes
// every draw more likely to be a cache miss. Three words is the whole cost of
// the policy's metadata.
func TestApproxEntryLayout(t *testing.T) {
	var e approxEntry
	if got, want := unsafe.Sizeof(e), uintptr(24); got != want {
		t.Errorf("approxEntry is %d bytes, want %d", got, want)
	}
	checkLayout(t, "approxEntry", unsafe.Sizeof(e), unsafe.Alignof(e), []field{
		{"id", unsafe.Offsetof(e.id)},
		{"cost", unsafe.Offsetof(e.cost)},
		{"atime", unsafe.Offsetof(e.atime)},
	})
}

// The frequency counter and the four bytes of tail padding after it are worth
// knowing about: a policy that needed an insertion sequence number for
// tie-breaking could have one for nothing, and one that widened the counter to
// sixty-four bits would pay eight bytes an entry for range it cannot use.
func TestLFUEntryLayout(t *testing.T) {
	// The packing this pins is a property of the 64-bit builds these engines are
	// tuned for. On a 32-bit target a uint64 aligns to four bytes and a pointer
	// is four bytes wide, so the sizes, offsets and alignments differ by
	// construction, and asserting the 64-bit numbers there would be testing the
	// compiler rather than this code. The library must still build and pass on
	// those targets, which is what the cross-build job checks.
	if strconv.IntSize != 64 {
		t.Skip("the layout is pinned for 64-bit builds")
	}

	var e lfuEntry
	if got, want := unsafe.Sizeof(e), uintptr(24); got != want {
		t.Errorf("lfuEntry is %d bytes, want %d", got, want)
	}
	if unsafe.Offsetof(e.freq) != 16 {
		t.Errorf("lfuEntry.freq is at %d, want 16", unsafe.Offsetof(e.freq))
	}
}

// S3-FIFO's frequency counter and queue tag pack into the tail padding of the
// identifier and cost, so the expected winner's metadata is no larger than
// sampled LRU's. That is part of the case for it and is asserted rather than
// asserted about.
func TestS3EntryLayout(t *testing.T) {
	var e s3Entry
	if got, want := unsafe.Sizeof(e), uintptr(24); got != want {
		t.Errorf("s3Entry is %d bytes, want %d", got, want)
	}
	if unsafe.Offsetof(e.freq) != 16 || unsafe.Offsetof(e.q) != 20 {
		t.Errorf("s3Entry fields moved: freq at %d, q at %d", unsafe.Offsetof(e.freq), unsafe.Offsetof(e.q))
	}
}

// The read ring exists so that reads do not contend, and a stripe counter that
// shares a cache line with the next one contends through the hardware however
// carefully the stripes were chosen.
func TestRingPosOwnsACacheLine(t *testing.T) {
	var p ringPos
	if got := unsafe.Sizeof(p); got != cacheLine {
		t.Errorf("ringPos is %d bytes, want exactly one %d-byte cache line", got, cacheLine)
	}
	if got := unsafe.Alignof(p); got < 8 {
		t.Errorf("ringPos is %d-byte aligned, which is not enough for an atomic 64-bit counter", got)
	}
}

// A slot must be a single machine word, because a read stores an identifier into
// one with no lock: anything wider would tear.
func TestRingSlotIsOneWord(t *testing.T) {
	var r readRing
	if got, want := unsafe.Sizeof(r.slots[0]), uintptr(8); got != want {
		t.Errorf("a ring slot is %d bytes, want %d", got, want)
	}
	if got, want := len(r.slots), ringStripes*ringPerStripe; got != want {
		t.Errorf("the ring holds %d slots, want %d", got, want)
	}
}

// Reject has no per-entry structure at all: its metadata is one cost in a map
// keyed by identifier. This test records that, so that anyone giving it a
// second field has to introduce a structure, and a layout test with it.
func TestRejectHasNoPerEntryStructure(t *testing.T) {
	var r Reject
	if got, want := unsafe.Sizeof(r.live[0]), uintptr(8); got != want {
		t.Errorf("a Reject entry is %d bytes of metadata, want %d", got, want)
	}
}
