package swisslock

import (
	"reflect"
	"testing"
	"unsafe"

	"github.com/iqhive/iqkvs/internal/goutil"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/swiss"
)

// Sharding exists to keep goroutines working on unrelated keys out of each
// other's way, and it fails at that if two shards share a cache line: the line
// bounces between cores exactly as if the two shards shared a lock. This is the
// assertion that keeps the padding right when somebody adds a counter.
func TestShardFitsWholeCacheLines(t *testing.T) {
	if size := unsafe.Sizeof(shard{}); size%cacheLine != 0 {
		t.Errorf("a shard is %d bytes, which is not a multiple of %d: two shards will share a cache line",
			size, cacheLine)
	}
}

// A read takes the read lock and then dereferences one or both table pointers,
// so those three fields are what every read touches. Keeping them in the first
// line means a read that finds its key pays for one line of shard state rather
// than two, and it is worth pinning because the second table pointer is the
// field this engine has that B-A does not.
func TestTheReadPathTouchesOneCacheLineOfShardState(t *testing.T) {
	var s shard

	last := unsafe.Offsetof(s.old) + unsafe.Sizeof(s.old)
	if last > cacheLine {
		t.Errorf("the mutex and the two table pointers span %d bytes, which is more than one %d-byte line",
			last, cacheLine)
	}
	if unsafe.Offsetof(s.old) != unsafe.Offsetof(s.cur)+unsafe.Sizeof(s.cur) {
		t.Error("the two table pointers are not adjacent, so a read during a migration may touch two lines")
	}
}

// pointerWords counts the words the garbage collector traces for a value of
// this type.
//
// It is a count of the structure rather than a restatement of a constant, which
// is the point: Traits.GCPointersPerEntry decides how mark time scales with the
// number of entries, and a candidate that reported a flattering number would be
// believed until somebody counted.
func pointerWords(t reflect.Type) int {
	switch t.Kind() {
	case reflect.String, reflect.Slice, reflect.Pointer, reflect.UnsafePointer,
		reflect.Map, reflect.Chan, reflect.Func:
		return 1
	case reflect.Interface:
		return 2
	case reflect.Struct:
		n := 0
		{
			fieldType := t

			for fieldIndex, fieldCount := 0, fieldType.NumField(); fieldIndex < fieldCount; fieldIndex++ {
				f := fieldType.Field(fieldIndex)

				n += pointerWords(f.Type)

			}

		}
		return n
	case reflect.Array:
		return t.Len() * pointerWords(t.Elem())
	default:
		return 0
	}
}

// The trait is checked against the table this engine actually stores its
// entries in, field by field, rather than against the number another engine
// happens to report.
//
// The table keeps two slices: the entries, one element per key, and the control
// groups, one element per eight slots. What the collector traces per entry is
// the first slice's element; the second contributes only if a group holds a
// pointer, and the whole reason this index is cheap for the collector is that
// it does not. A Go map's overflow buckets are pointers it must follow, so this
// is the one place the structure is cheaper to mark than the map it replaces.
func TestGCPointersPerEntryMatchesTheLayout(t *testing.T) {
	tableType := goutil.TypeFor[swiss.Table[engine.Record]]()

	var (
		perEntry  = -1
		perGroup  = -1
		entryName string
		groupName string
	)
	fieldType2 := tableType

	for fieldIndex2, fieldCount2 := 0, fieldType2.NumField(); fieldIndex2 < fieldCount2;

	// The entry element is the one holding the key, which is the only
	// string in either type. Identifying it by what it holds rather than by
	// what it is called keeps this case working when a field is renamed.
	fieldIndex2++ {
		f := fieldType2.Field(fieldIndex2)

		if f.Type.Kind() != reflect.Slice {
			continue
		}
		elem := f.Type.Elem()

		if hasStringField(elem) {
			perEntry, entryName = pointerWords(elem), elem.String()
		} else {
			perGroup, groupName = pointerWords(elem), elem.String()
		}

	}

	if perEntry < 0 || perGroup < 0 {
		t.Fatalf("the table no longer has one entry slice and one group slice: %s", tableType)
	}
	if perGroup != 0 {
		t.Errorf("the index element %s holds %d pointer(s), so the collector now traces the index too "+
			"and the reported figure needs a term for it", groupName, perGroup)
	}
	if got := New(Config{Shards: 1}).Traits().GCPointersPerEntry; got != float64(perEntry) {
		t.Errorf("Traits reports %v pointers per entry, but %s holds %d", got, entryName, perEntry)
	}
}

func hasStringField(t reflect.Type) bool {
	if t.Kind() != reflect.Struct {
		return false
	}
	fieldType3 := t

	for fieldIndex3, fieldCount3 := 0, fieldType3.NumField(); fieldIndex3 < fieldCount3;

	// The stored record is half of that count, and it is the half that would change
	// if somebody added a field to it. Counting it separately says which half.
	fieldIndex3++ {
		f := fieldType3.Field(fieldIndex3)

		if f.Type.Kind() == reflect.String {
			return true
		}

	}

	return false
}

func TestTheStoredRecordHoldsOnePointer(t *testing.T) {
	if got := pointerWords(goutil.TypeFor[engine.Record]()); got != 1 {
		t.Errorf("engine.Record holds %d pointer words, want 1: the value string's data pointer", got)
	}
}
