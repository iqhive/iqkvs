package clht

import (
	"reflect"
	"testing"
	"unsafe"

	"github.com/iqhive/iqkvs/internal/goutil"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// The whole design rests on a bucket being one cache line. If it is not, a probe
// of six slots touches two lines instead of one, the lock and the tags it reads
// are no longer in the line the entries are in, and every claim in the package
// documentation about what a read costs stops being true.
func TestBucketIsOneCacheLine(t *testing.T) {
	if size := unsafe.Sizeof(bucket{}); size != cacheLine {
		t.Errorf("a bucket is %d bytes, want exactly %d", size, cacheLine)
	}
	// Stated the other way round, so that a change to either constant is caught
	// rather than silently absorbed by the other.
	want := unsafe.Sizeof(uint64(0)) + unsafe.Sizeof(uintptr(0)) + slotsPerBucket*unsafe.Sizeof(uintptr(0))
	if unsafe.Sizeof(bucket{}) != want {
		t.Errorf("a bucket is %d bytes but its parts come to %d, so there is hidden padding",
			unsafe.Sizeof(bucket{}), want)
	}
}

// Six is what fits, and the package documentation says six. If somebody adds a
// field to the bucket the honest response is to say five, not to let the line
// grow.
func TestSixEntriesAreWhatIsLeftOverAfterTheLockAndTheChain(t *testing.T) {
	const overhead = 8 + 8 // the metadata word and the overflow pointer
	if got := (cacheLine - overhead) / 8; got != slotsPerBucket {
		t.Errorf("a cache line leaves room for %d entry references, but the design claims %d",
			got, slotsPerBucket)
	}
}

// The metadata word carries six tags, the lock and the moved marker. If the
// flags overlapped a tag, a locked bucket would report a key that is not there
// and an unlocked one would hide a key that is.
func TestTheMetadataWordHasRoomForTheTagsAndTheFlags(t *testing.T) {
	if lockBit&tagMaskAll != 0 {
		t.Error("the lock bit overlaps a tag, so locking a bucket rewrites a key's fingerprint")
	}
	if movedBit&tagMaskAll != 0 {
		t.Error("the moved bit overlaps a tag, so freezing a bucket rewrites a key's fingerprint")
	}
	if lockBit == movedBit {
		t.Error("the lock and the moved marker are the same bit")
	}
	full := ^uint64(0)

	count := slotsPerBucket
	for i := 0; i < count; i++ {

		if tagAt(withTag(full, i, 0), i) != 0 {
			t.Errorf("clearing slot %d's tag did not clear it", i)
		}
		if tagAt(withTag(0, i, 0xab), i) != 0xab {
			t.Errorf("slot %d's tag did not round trip", i)
		}
		if withTag(full, i, 0xff) != full {
			t.Errorf("writing slot %d's tag disturbed another field", i)
		}

	}

}

// An entry is what a write allocates, so its size is part of the write cost the
// package documentation quotes. A constant nobody checks is a number that drifts.
func TestEntryMatchesTheReportedSize(t *testing.T) {
	if got := unsafe.Sizeof(entry{}); got != entryBytes {
		t.Errorf("an entry is %d bytes, but the documentation and Stats say %d", got, entryBytes)
	}
}

// The counters are per shard so that counting a contention does not create one.
// Two shards sharing a line would put every shard's accounting back on one line
// and undo that.
func TestCountersAreOneCacheLine(t *testing.T) {
	if size := unsafe.Sizeof(counters{}); size != cacheLine {
		t.Errorf("a shard's counters are %d bytes, want exactly %d: shards will share a line", size, cacheLine)
	}
}

// A resize writes claimed and done from every helper at once, while every
// ordinary operation reads the bucket slice and the mask. On one line, a resize
// would slow down every read in the table for as long as it lasted.
func TestResizeBookkeepingIsOffTheReadPath(t *testing.T) {
	var g generation

	if unsafe.Sizeof(g)%cacheLine != 0 {
		t.Errorf("a generation is %d bytes, which is not a whole number of %d-byte lines", unsafe.Sizeof(g), cacheLine)
	}
	if gap := unsafe.Offsetof(g.claimed) - unsafe.Offsetof(g.buckets); gap < cacheLine {
		t.Errorf("the migration counters are %d bytes after the bucket slice, so a resize invalidates the line every read touches", gap)
	}
}

// Traits.GCPointersPerEntry decides how mark time scales, and the bake-off ranks
// on it, so it is counted from the structures rather than asserted. An engine
// that copied another engine's number would pass an equality check against its
// own constant and still be wrong.
func TestGCPointersPerEntryMatchesTheLayout(t *testing.T) {
	// One reference in the bucket's slot, plus whatever the entry itself holds.
	const slotReference = 1
	got := slotReference + pointerWords(goutil.TypeFor[entry]())

	if float64(got) != (&Table{}).Traits().GCPointersPerEntry {
		t.Errorf("the layout traces %d pointers per entry, but Traits reports %v",
			got, (&Table{}).Traits().GCPointersPerEntry)
	}
	if got != gcPointersPerEntry {
		t.Errorf("the layout traces %d pointers per entry, but the constant says %d", got, gcPointersPerEntry)
	}
	// Named so that a reader of a failure knows which two words are meant: the
	// key's and the value's.
	if pointerWords(goutil.TypeFor[engine.Record]()) != 1 {
		t.Error("a record no longer holds exactly one pointer, so the per-entry count above is stale")
	}
}

// The index's own pointer words are the part the per-entry count deliberately
// excludes, so their number is pinned here rather than left as a claim in prose.
// Seven per bucket is what the package documentation amortises over the entries
// a bucket holds.
func TestTheIndexIsSevenPointerWordsPerBucket(t *testing.T) {
	if got := pointerWords(goutil.TypeFor[bucket]()); got != slotsPerBucket+1 {
		t.Errorf("a bucket holds %d pointer words, want %d: the documentation's index cost is wrong",
			got, slotsPerBucket+1)
	}
}

// pointerWords counts the words a garbage collector would treat as pointers in
// one value of type typ. It is the structure being counted, which is the point:
// nothing here reads a constant the code under test also reads.
func pointerWords(typ reflect.Type) int {
	switch typ.Kind() {
	case reflect.String, reflect.Pointer, reflect.UnsafePointer, reflect.Slice, reflect.Map, reflect.Chan, reflect.Func:
		return 1
	case reflect.Interface:
		return 2
	case reflect.Struct:
		total := 0
		{
			fieldType := typ

			for fieldIndex, fieldCount := 0, fieldType.NumField(); fieldIndex < fieldCount; fieldIndex++ {
				f := fieldType.Field(fieldIndex)

				total += pointerWords(f.Type)

			}

		}
		return total
	case reflect.Array:
		return typ.Len() * pointerWords(typ.Elem())
	default:
		return 0
	}
}
