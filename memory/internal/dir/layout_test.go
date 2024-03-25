package dir

import (
	"testing"
	"unsafe"
)

// The read path loads one pointer per operation and writers touch nothing a
// reader reads, so the shard's layout is the difference between readers costing
// each other nothing and readers costing each other a cache miss per write.
// These are the assertions that keep that true when somebody adds a counter.
func TestShardFitsWholeCacheLines(t *testing.T) {
	if size := unsafe.Sizeof(shard{}); size%cacheLine != 0 {
		t.Errorf("a shard is %d bytes, which is not a multiple of %d: two shards will share a cache line",
			size, cacheLine)
	}
}

func TestShardIsolatesThePublishedPointer(t *testing.T) {
	var s shard

	if off := unsafe.Offsetof(s.dir); off < cacheLine {
		t.Errorf("the published pointer is at offset %d, inside the first cache line, so whatever precedes the shards can share a line with it",
			off)
	}
	if gap := unsafe.Offsetof(s.mu) - unsafe.Offsetof(s.dir); gap < cacheLine {
		t.Errorf("the writer's mutex is %d bytes after the published pointer, so a write invalidates the line every reader loads",
			gap)
	}
}

// The writer's fields belong together. Spread over several lines, one write
// invalidates several lines instead of one, which costs the writer nothing on
// one core and a great deal on many.
func TestWriterFieldsShareOneCacheLine(t *testing.T) {
	var s shard

	first := unsafe.Offsetof(s.mu)
	last := unsafe.Offsetof(s.resizes) + unsafe.Sizeof(s.resizes)
	if span := last - first; span > cacheLine {
		t.Errorf("the writer's fields span %d bytes, which is more than one %d-byte line", span, cacheLine)
	}
	if unsafe.Offsetof(s.rev) < first || unsafe.Offsetof(s.minExp) < first || unsafe.Offsetof(s.publications) < first {
		t.Error("a writer field sits before the mutex, so the layout no longer says what this test checks")
	}
}

// The directory is dereferenced on every single read, so its header is as hot as
// the shard's pointer. Keeping it inside one cache line means a read that hits
// the directory at all pays for one line and not two.
func TestDirectoryHeaderIsOneCacheLine(t *testing.T) {
	var d directory

	if size := unsafe.Sizeof(d); size > cacheLine {
		t.Errorf("a directory header is %d bytes, which is more than one %d-byte line", size, cacheLine)
	}
	// The slice header and the mask are what a lookup reads; the totals are what
	// Len and Bytes read. Pinning the order records that the lookup's two fields
	// come first.
	if unsafe.Offsetof(d.mask) < unsafe.Offsetof(d.segs) {
		t.Error("the mask sits before the segment slice, so a lookup reads them out of order")
	}
	// The slice header, the mask, the entry count and the two byte totals. The
	// totals are two rather than one because the front end reports bytes of
	// keys and bytes of values separately; see [engine.Engine.Bytes]. Keeping
	// them in the generation is what makes a size and the entries it describes
	// belong to the same directory, and the header still fits the one line a
	// read pays for.
	if want := unsafe.Sizeof(d.segs) + 4*8; unsafe.Sizeof(d) != want {
		t.Errorf("a directory header is %d bytes, want %d: a field was added and the read path now touches more",
			unsafe.Sizeof(d), want)
	}
}

// A segment reference in the directory is an interface value, and a write clones
// the whole slice of them, so its width is the write cost this design pays for
// choosing the segment type at construction. Stats reports the directory's size
// using this constant, and a wrong constant makes that report wrong.
func TestSegmentReferenceWidthMatchesTheReportedOne(t *testing.T) {
	var ref segment

	if got := int(unsafe.Sizeof(ref)); got != segmentRefBytes {
		t.Errorf("a directory entry is %d bytes, but Stats reports %d per segment", got, segmentRefBytes)
	}
}
