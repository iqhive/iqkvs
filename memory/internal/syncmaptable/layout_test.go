package syncmaptable

import (
	"sync"
	"testing"
	"unsafe"

	ihash "github.com/iqhive/iqkvs/internal/hash"
)

// The whole point of this table is that readers do not write to shared memory.
// If the writer's counters share a cache line with anything a reader loads,
// every write invalidates that line on every core that is reading, and the read
// path pays for the write path through the hardware rather than through a lock.
// The padding is what prevents that, and padding that is silently dropped by a
// field reordering is worse than no padding at all, because nothing else would
// notice.
func TestWriteStateIsPaddedAwayFromTheReadPath(t *testing.T) {
	var w writeState

	if got := unsafe.Offsetof(w.mu); got != cacheLine {
		t.Errorf("the writer's fields start at offset %d, not %d: the leading padding is gone, so the mutex can share a line with the sync.Map header",
			got, cacheLine)
	}

	end := unsafe.Offsetof(w.contentions) + unsafe.Sizeof(w.contentions)
	if tail := unsafe.Sizeof(w) - end; tail != cacheLine {
		t.Errorf("the writer's fields are followed by %d bytes of padding, not %d: a neighbouring allocation can share their last line",
			tail, cacheLine)
	}

	// They need not start on a line boundary, because Go gives a heap object no
	// cache-line alignment, but they must be small enough to touch at most two
	// lines however they land.
	if span := end - unsafe.Offsetof(w.mu); span > cacheLine {
		t.Errorf("the writer's fields span %d bytes, more than one %d-byte line: a single write can now dirty two lines",
			span, cacheLine)
	}
}

// The read path loads the sync.Map header and, once per operation, the hasher.
// Pinning their offsets is how a change that puts a written field in front of
// them, or between them, gets noticed.
func TestTableLayout(t *testing.T) {
	var tbl Table

	if got := unsafe.Offsetof(tbl.m); got != 0 {
		t.Errorf("the sync.Map is at offset %d, not 0", got)
	}
	if got, want := unsafe.Offsetof(tbl.hasher), unsafe.Sizeof(sync.Map{}); got != want {
		t.Errorf("the hasher is at offset %d, not %d: something has been inserted between the map and it", got, want)
	}
	if got, want := unsafe.Sizeof(tbl.hasher), uintptr(16); got != want {
		t.Errorf("the hasher interface is %d bytes, not %d", got, want)
	}
	if got, want := unsafe.Offsetof(tbl.w), unsafe.Offsetof(tbl.hasher)+unsafe.Sizeof(tbl.hasher); got != want {
		t.Errorf("the write state is at offset %d, not %d", got, want)
	}
	// The write state must be the last field, or its trailing padding protects
	// whatever follows it instead of protecting it.
	if got, want := unsafe.Sizeof(tbl), unsafe.Offsetof(tbl.w)+unsafe.Sizeof(tbl.w); got != want {
		t.Errorf("the table is %d bytes, not %d: a field has been added after the write state", got, want)
	}
}

// This module packs against a 64-bit word, and the padding arithmetic above is
// written for one. On a 32-bit platform the numbers would be wrong rather than
// merely suboptimal, so the assumption is pinned rather than documented.
func TestSixtyFourBitWord(t *testing.T) {
	if got := unsafe.Sizeof(uintptr(0)); got != 8 {
		t.Fatalf("a word is %d bytes; this package is written for 8", got)
	}
	var h ihash.Hasher
	if got := unsafe.Sizeof(h); got != 16 {
		t.Errorf("an interface is %d bytes, not two words", got)
	}
}
