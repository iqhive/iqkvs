package swiss

import (
	"testing"
	"unsafe"

	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// A group is the unit a probe touches, and this test says it is exactly one
// cache line. That is the claim the whole structure rests on: eight slots
// tested from one loaded line, with no second miss to reach the references.
//
// A field added or reordered here costs 24 bytes of padding or, worse, pushes
// the group to 72 bytes, at which point every probe straddles a line boundary
// and the read path quietly costs two misses instead of one. That is a
// benchmark regression discovered months later unless it is a test now.
func TestGroupIsOneCacheLine(t *testing.T) {
	// GroupBytes feeds IndexBytes, which the bake-off ranks candidates on, and
	// it is a constant because unsafe is confined to internal/unsafeutil. This
	// is what keeps the constant honest.
	if GroupBytes != cacheLine {
		t.Errorf("GroupBytes is %d and a cache line is %d", GroupBytes, cacheLine)
	}
	if got := unsafe.Sizeof(group{}); got != GroupBytes {
		t.Errorf("a group is %d bytes but GroupBytes says %d; IndexBytes is now wrong",
			got, GroupBytes)
	}
	if got := unsafe.Sizeof(group{}); got != cacheLine {
		t.Errorf("sizeof(group) = %d, want %d: a probe must touch exactly one cache line", got, cacheLine)
	}

	var g group
	for _, f := range []struct {
		name string
		got  uintptr
		want uintptr
	}{
		{"ctrl", unsafe.Offsetof(g.ctrl), 0},
		{"ids", unsafe.Offsetof(g.ids), 8},
	} {
		if f.got != f.want {
			t.Errorf("offsetof(group.%s) = %d, want %d", f.name, f.got, f.want)
		}
	}

	// The control word carries exactly one byte per slot. If a group ever held
	// more slots than the word has bytes, the SWAR probe would silently test
	// only the first eight of them.
	if got := unsafe.Sizeof(g.ctrl); got != GroupSize {
		t.Errorf("the control word is %d bytes for %d slots; it must be one byte per slot", got, GroupSize)
	}
	if got := len(g.ids); got != GroupSize {
		t.Errorf("a group has %d entry references for %d slots", got, GroupSize)
	}

	// Groups sit in a slice, so consecutive groups sit end to end. A group
	// whose size is not a whole number of its own alignment would be padded
	// between elements, and a group that is not aligned as its widest field is
	// would have been padded inside.
	if got, want := unsafe.Alignof(group{}), unsafe.Alignof(uint64(0)); got != want {
		t.Errorf("alignof(group) = %d, want %d, the alignment of its widest field", got, want)
	}
	if unsafe.Sizeof(group{})%unsafe.Alignof(group{}) != 0 {
		t.Error("a group is not a whole number of its own alignment, so a slice of them pads between elements")
	}
	if cacheLine%unsafe.Alignof(group{}) != 0 {
		t.Error("a group's alignment does not divide a cache line, so groups cannot pack one per line")
	}
}

// The entries the engines will store are records, and this pins what one costs
// in the entry vector. Sixty-four bytes is one cache line per entry, so the one
// comparison a fingerprint match costs reads one line and no more. A field
// added to the entry, or a wider back reference, spills into a second line and
// doubles the miss count of every confirmed match.
func TestEntryForARecordIsOneCacheLine(t *testing.T) {
	if got := unsafe.Sizeof(entry[engine.Record]{}); got != cacheLine {
		t.Errorf("sizeof(entry[engine.Record]) = %d, want %d", got, cacheLine)
	}

	var e entry[engine.Record]
	for _, f := range []struct {
		name string
		got  uintptr
		want uintptr
	}{
		{"key", unsafe.Offsetof(e.key), 0},
		{"val", unsafe.Offsetof(e.val), 16},
		{"hash", unsafe.Offsetof(e.hash), 48},
		{"pos", unsafe.Offsetof(e.pos), 56},
	} {
		if f.got != f.want {
			t.Errorf("offsetof(entry[engine.Record].%s) = %d, want %d", f.name, f.got, f.want)
		}
	}
}

// The load bound is what makes probe length a function of occupancy rather than
// of size, and it is stated in one place. This checks that place against the
// arithmetic the rest of the package assumes: at least one slot per group's
// worth of capacity is always free, so a probe always meets an empty slot.
func TestLoadBoundAlwaysLeavesAFreeSlot(t *testing.T) {
	for groups := 1; groups <= 1<<12; groups *= 2 {
		slots := groups * GroupSize
		free := slots - maxLoadFor(groups)
		if free < 1 {
			t.Fatalf("%d groups leave %d free slots; a probe would never terminate", groups, free)
		}
		if free != groups {
			t.Errorf("%d groups leave %d free slots, want %d (one eighth)", groups, free, groups)
		}
	}
}
