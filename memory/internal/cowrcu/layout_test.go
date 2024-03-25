package cowrcu

import (
	"reflect"
	"testing"
	"unsafe"

	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// ShardTypeForTest exposes the shard's layout to the package's external test,
// which is where the rest of the cache-line assertions live.
func ShardTypeForTest() reflect.Type { return reflect.TypeFor[shard]() }

// A shard is written by one writer and read by every core at once, so its
// layout decides how much coherence traffic a read costs. This pins the
// numbers, because a field added to the writer's block would silently push it
// into the line the readers are loading and the cost would show up as an
// unexplained regression in the bake-off rather than as a failing test.
//
// The shard is four lines rather than three because the byte total became two,
// bytes of keys and bytes of values, which is what the front end reports; see
// [engine.Engine.Bytes]. The eight words the writer's line holds were already
// spoken for, so the fourth line carries the one field an ordinary write never
// touches, the count of generations this shard has allocated, and the write
// still invalidates one line. The alternative was a ninth word in the writer's
// line, which would have cost every write a second invalidation to record a
// number that moves three times in a shard's life.
func TestShardLayout(t *testing.T) {
	const cacheLine = 64

	typ := reflect.TypeFor[shard]()
	if got, want := typ.Size(), uintptr(256); got != want {
		t.Errorf("a shard is %d bytes, want %d; the padding no longer matches the fields", got, want)
	}
	if typ.Size()%cacheLine != 0 {
		t.Errorf("a shard is %d bytes, which is not a multiple of %d: two shards will share a cache line",
			typ.Size(), cacheLine)
	}

	offsets := map[string]uintptr{"ring": 64, "mu": 128}
	for name, want := range offsets {
		f, ok := typ.FieldByName(name)
		if !ok {
			t.Fatalf("the shard has no field named %s; update this test with the layout", name)
		}
		if f.Offset != want {
			t.Errorf("%s is at offset %d, want %d", name, f.Offset, want)
		}
		if f.Offset%cacheLine != 0 {
			t.Errorf("%s is at offset %d, which does not start a cache line", name, f.Offset)
		}
	}

	// The fields an ordinary write touches have to fit in the one line they
	// were given. A ninth word among them would spill into the next line, which
	// costs a second invalidation per write and, worse, would eventually reach
	// back towards the ring pointer as the struct grew. What is past that line
	// is the allocation count, which a write does not touch.
	allocations, ok := typ.FieldByName("allocations")
	if !ok {
		t.Fatal("the shard has no field named allocations; update this test with the layout")
	}
	if written := allocations.Offset - offsets["mu"]; written != cacheLine {
		t.Errorf("the fields a write touches occupy %d bytes, want %d", written, cacheLine)
	}
	if allocations.Offset%cacheLine != 0 {
		t.Errorf("allocations is at offset %d, which is in the line a write invalidates",
			allocations.Offset)
	}
}

// A generation is one pointer and one counter. It is pinned because the ring
// stores it behind a pointer of its own: a generation that grew a field would
// be paid for three times per shard, and the counter exists only for the tests,
// so its cost has to stay this small to be worth keeping.
func TestGenerationIsTwoWords(t *testing.T) {
	if got, want := unsafe.Sizeof(generation{}), uintptr(16); got != want {
		t.Errorf("a generation is %d bytes, want %d", got, want)
	}
	if got := unsafe.Offsetof(generation{}.seq); got != 8 {
		t.Errorf("seq is at offset %d, want 8", got)
	}
}

// countPointers returns how many pointer-shaped words the collector traces for
// a value of typ. It exists so that the per-entry figure this engine reports is
// counted from the types the map actually holds rather than restated from
// RM-B's comment beside a different layout.
func countPointers(typ reflect.Type) int {
	switch typ.Kind() {
	case reflect.String, reflect.Map, reflect.Chan, reflect.Func, reflect.Pointer, reflect.UnsafePointer:
		// A string and a map are a header with exactly one pointer in it; the
		// rest of the header is length and capacity, which the collector does
		// not follow.
		return 1
	case reflect.Slice:
		// A slice header is a pointer, a length and a capacity.
		return 1
	case reflect.Interface:
		// Both words of an interface value are pointers the collector follows,
		// the type descriptor and the data.
		return 2
	case reflect.Struct:
		n := 0
		{
			fieldType := typ

			for fieldIndex, fieldCount := 0, fieldType.NumField(); fieldIndex < fieldCount; fieldIndex++ {
				f := fieldType.Field(fieldIndex)

				n += countPointers(f.Type)

			}

		}
		return n
	case reflect.Array:
		return typ.Len() * countPointers(typ.Elem())
	default:
		return 0
	}
}

// The per-entry pointer count has to be counted from the layout, because it is
// the column criterion 9 is settled on and a number nobody counts is a
// number that drifts. This is the per-generation half of it: what one live
// entry costs the collector in one generation. The other half, how many
// generations the table is holding, is not a constant at all and is measured at
// run time by TestTheCollectorCountFollowsTheGenerationsTheTableHolds.
func TestPointersPerEntryPerGenerationAreCountedFromTheLayout(t *testing.T) {
	inKey := countPointers(reflect.TypeFor[string]())
	inRecord := countPointers(reflect.TypeFor[engine.Record]())
	if counted := inKey + inRecord; counted != pointersPerEntryPerGeneration {
		t.Errorf("a map entry holds %d pointers, %d in the key and %d in the record, "+
			"and this engine prices a generation at %d per entry",
			counted, inKey, inRecord, pointersPerEntryPerGeneration)
	}
}
