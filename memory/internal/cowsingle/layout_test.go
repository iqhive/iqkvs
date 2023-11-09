package cowsingle

import (
	"testing"
	"unsafe"
)

// The read path's cost is decided by this layout, not by the code around it.
// These constants are the layout, written down: if a field is added, moved or
// resized, this test fails and whoever moved it has to say what the new
// arrangement does to a reader.
const (
	wantSize    = 192
	wantEntries = 64
	wantHasher  = 72
	wantMu      = 128
)

// A table must occupy whole cache lines, or the allocator can place another
// object's hot field on the same line as the pointer every reader loads, and
// the read path pays for a write it has nothing to do with.
func TestLayoutTableFitsWholeCacheLines(t *testing.T) {
	size := unsafe.Sizeof(Table{})
	if size != wantSize {
		t.Errorf("a Table is %d bytes, want %d: the layout changed and the padding no longer says what it meant", size, wantSize)
	}
	if size%cacheLine != 0 {
		t.Errorf("a Table is %d bytes, which is not a multiple of %d", size, cacheLine)
	}
	if align := unsafe.Alignof(Table{}); align != 8 {
		t.Errorf("a Table is %d-byte aligned; this module packs against a 64-bit word", align)
	}
}

// The pointer readers load constantly must not share a cache line with the
// mutex and counters writers touch. If it did, every write would invalidate
// that line on every reading core, and this engine's one genuine advantage over
// the sharded table would be lost to a neighbouring field.
func TestLayoutTableIsolatesThePublishedPointer(t *testing.T) {
	var tbl Table

	entries := unsafe.Offsetof(tbl.entries)
	hasher := unsafe.Offsetof(tbl.hasher)
	mu := unsafe.Offsetof(tbl.mu)

	if entries != wantEntries || hasher != wantHasher || mu != wantMu {
		t.Errorf("offsets entries=%d hasher=%d mu=%d, want %d, %d, %d",
			entries, hasher, mu, wantEntries, wantHasher, wantMu)
	}
	if entries < cacheLine {
		t.Errorf("the published pointer is at offset %d, inside the first cache line, so an object placed before this one can share it", entries)
	}
	if mu-entries < cacheLine {
		t.Errorf("the mutex is %d bytes after the published pointer; they share a cache line", mu-entries)
	}
	// The hasher is written once at construction and read on every operation,
	// so it belongs on the readers' line rather than the writers'.
	if hasher/cacheLine != entries/cacheLine {
		t.Errorf("the hasher is on line %d and the published pointer on line %d; a read touches two lines where one would do",
			hasher/cacheLine, entries/cacheLine)
	}
}
