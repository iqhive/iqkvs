package expire

import (
	"strconv"
	"testing"
	"unsafe"
)

// cacheLine is the unit the hardware moves, and therefore the unit these
// assertions are written in.
const cacheLine = 64

// The wheel's bucket array is the structure the whole design is built around:
// its cost is fixed, paid whether or not any key ever expires, and every
// advance of the hand walks it. A field added or reordered here changes both
// the fixed cost and how many buckets a cascade touches per cache line, which
// is exactly the sort of change that shows up as a slower benchmark months
// later rather than as a failing test now.
//
// Two buckets to a cache line is the property worth keeping. It means a level
// of sixty-four slots is thirty-two lines, and that scanning the bounds to
// answer next reads each line once.
func TestWheelBucketLayout(t *testing.T) {
	// The packing this pins is a property of the 64-bit builds these engines are
	// tuned for. On a 32-bit target a uint64 aligns to four bytes and a pointer
	// is four bytes wide, so the sizes, offsets and alignments differ by
	// construction, and asserting the 64-bit numbers there would be testing the
	// compiler rather than this code. The library must still build and pass on
	// those targets, which is what the cross-build job checks.
	if strconv.IntSize != 64 {
		t.Skip("the layout is pinned for 64-bit builds")
	}

	var b bucket

	if got := unsafe.Sizeof(b); got != 32 {
		t.Errorf("a bucket is %d bytes, not 32: the wheel's fixed cost and its scan density have both changed", got)
	}
	if got := unsafe.Offsetof(b.entries); got != 0 {
		t.Errorf("bucket.entries is at offset %d, not 0", got)
	}
	if got := unsafe.Offsetof(b.earliest); got != 24 {
		t.Errorf("bucket.earliest is at offset %d, not 24: the slice header no longer packs against it", got)
	}
	if got := unsafe.Alignof(b); got != 8 {
		t.Errorf("a bucket aligns to %d, not 8", got)
	}
	if cacheLine%unsafe.Sizeof(b) != 0 {
		t.Errorf("a bucket of %d bytes does not divide a %d byte cache line, so buckets straddle lines",
			unsafe.Sizeof(b), cacheLine)
	}

	// The whole wheel, buckets only, is what a store pays for holding one
	// expiring key. It is worth knowing when that number moves.
	if got := unsafe.Sizeof(b) * wheelBuckets; got != 10272 {
		t.Errorf("the wheel's fixed bucket cost is %d bytes, not 10272", got)
	}
}

// A wheel entry is copied every time it cascades, once per level on its way
// down, so its size is multiplied by the number of levels on the hot path.
// Sixteen bytes of string header and eight of deadline should pack with no
// padding at all.
func TestWheelEntryLayout(t *testing.T) {
	// The packing this pins is a property of the 64-bit builds these engines are
	// tuned for. On a 32-bit target a uint64 aligns to four bytes and a pointer
	// is four bytes wide, so the sizes, offsets and alignments differ by
	// construction, and asserting the 64-bit numbers there would be testing the
	// compiler rather than this code. The library must still build and pass on
	// those targets, which is what the cross-build job checks.
	if strconv.IntSize != 64 {
		t.Skip("the layout is pinned for 64-bit builds")
	}

	var e wheelEntry

	if got := unsafe.Sizeof(e); got != 24 {
		t.Errorf("a wheel entry is %d bytes, not 24: it has gained padding or a field", got)
	}
	if got := unsafe.Offsetof(e.key); got != 0 {
		t.Errorf("wheelEntry.key is at offset %d, not 0", got)
	}
	if got := unsafe.Offsetof(e.deadline); got != 16 {
		t.Errorf("wheelEntry.deadline is at offset %d, not 16", got)
	}
}

// The heap's entry is moved on every sift, which is log n moves per insert and
// per pop, so it is the most copied structure in the package. It carries one
// pointer for the garbage collector to trace, in the string header; adding a
// second would double the mark cost of a heap of a million deadlines.
func TestHeapEntryLayout(t *testing.T) {
	// The packing this pins is a property of the 64-bit builds these engines are
	// tuned for. On a 32-bit target a uint64 aligns to four bytes and a pointer
	// is four bytes wide, so the sizes, offsets and alignments differ by
	// construction, and asserting the 64-bit numbers there would be testing the
	// compiler rather than this code. The library must still build and pass on
	// those targets, which is what the cross-build job checks.
	if strconv.IntSize != 64 {
		t.Skip("the layout is pinned for 64-bit builds")
	}

	var e heapEntry

	if got := unsafe.Sizeof(e); got != 32 {
		t.Errorf("a heap entry is %d bytes, not 32: every sift now moves more", got)
	}
	if got := unsafe.Offsetof(e.key); got != 0 {
		t.Errorf("heapEntry.key is at offset %d, not 0", got)
	}
	if got := unsafe.Offsetof(e.deadline); got != 16 {
		t.Errorf("heapEntry.deadline is at offset %d, not 16: the comparison the sift makes is no longer the first word after the key", got)
	}
	if got := unsafe.Offsetof(e.seq); got != 24 {
		t.Errorf("heapEntry.seq is at offset %d, not 24", got)
	}
	if got := unsafe.Alignof(e); got != 8 {
		t.Errorf("a heap entry aligns to %d, not 8", got)
	}
	if cacheLine%unsafe.Sizeof(e) != 0 {
		t.Errorf("a heap entry of %d bytes does not divide a %d byte cache line, so a sift can touch two lines to read one entry",
			unsafe.Sizeof(e), cacheLine)
	}
}

// The incremental sweeper's list is walked linearly, so entries per cache line
// is the whole of its scan cost.
func TestIncrementalEntryLayout(t *testing.T) {
	// The packing this pins is a property of the 64-bit builds these engines are
	// tuned for. On a 32-bit target a uint64 aligns to four bytes and a pointer
	// is four bytes wide, so the sizes, offsets and alignments differ by
	// construction, and asserting the 64-bit numbers there would be testing the
	// compiler rather than this code. The library must still build and pass on
	// those targets, which is what the cross-build job checks.
	if strconv.IntSize != 64 {
		t.Skip("the layout is pinned for 64-bit builds")
	}

	var e incrEntry

	if got := unsafe.Sizeof(e); got != 24 {
		t.Errorf("an incremental entry is %d bytes, not 24", got)
	}
	if got := unsafe.Offsetof(e.deadline); got != 16 {
		t.Errorf("incrEntry.deadline is at offset %d, not 16", got)
	}
}

// The lazy sweeper must stay empty. A field on it would be a field every store
// that has chosen to do no reclamation carries for nothing, and it would stop
// the value being free to copy into an interface.
func TestLazyIsEmpty(t *testing.T) {
	if got := unsafe.Sizeof(Lazy{}); got != 0 {
		t.Errorf("the lazy sweeper is %d bytes; it holds no state and should occupy none", got)
	}
}
