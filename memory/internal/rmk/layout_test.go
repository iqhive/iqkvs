package rmk

import (
	"reflect"
	"testing"

	"github.com/iqhive/iqkvs/internal/goutil"
	"github.com/iqhive/iqkvs/memory/internal/pages"
)

// The garbage collector is the whole reason this design exists, so the claim
// that an entry costs it nothing is the one claim that must be proved rather
// than asserted. Everything that scales with the number of entries is here:
// the index slot a key occupies and the payload entry it names. One pointer
// field in either, however small, turns a table of ten million entries into
// ten million traces on every mark phase, and the cost shows up as a pause
// nobody can attribute to anything the program is doing.
//
// The traits number is checked against the same walk, so the descriptor the
// bake-off reads cannot drift from the layout it describes.
func TestEntriesHoldNoPointers(t *testing.T) {
	for _, c := range []struct {
		name string
		typ  reflect.Type
	}{
		{"index slot", goutil.TypeFor[slot]()},
		{"payload entry", goutil.TypeFor[pages.Entry]()},
	} {
		if path, found := pointerField(c.typ, c.name); found {
			t.Errorf("%s holds a pointer; the collector would trace it once per entry", path)
		}
	}

	// The stored entry holds no pointers, which the walk above proves. What
	// the collector still traces is one pointer per payload page in the
	// vector's spine, and the trait reports that amortised over the page.
	//
	// Asserting a flat zero here was an assertion about a constant rather than
	// about the layout: it reported the same number for all four page sizes,
	// so the one dial this design offers was invisible in the descriptor, and
	// it would have kept passing if the layout gained a per-page cost.
	for _, pageSize := range []int{64, 128, 256, 512} {
		tbl := New(Config{Shards: 1, PageSize: pageSize})
		want := 1 / float64(tbl.pageSize)
		if got := tbl.Traits().GCPointersPerEntry; got != want {
			t.Errorf("at page size %d Traits reports %v pointers an entry, want %v",
				tbl.pageSize, got, want)
		}
	}
}

// pointerField reports the first field the collector would have to trace,
// naming it so that a failure says which field to fix.
func pointerField(t reflect.Type, path string) (string, bool) {
	switch t.Kind() {
	case reflect.Pointer, reflect.UnsafePointer, reflect.Chan, reflect.Map,
		reflect.Func, reflect.Slice, reflect.String, reflect.Interface:
		return path + " (" + t.Kind().String() + ")", true
	case reflect.Array:
		return pointerField(t.Elem(), path+"[]")
	case reflect.Struct:
		{
			fieldType := t

			for fieldIndex, fieldCount := 0, fieldType.NumField(); fieldIndex < fieldCount; fieldIndex++ {
				f := fieldType.Field(fieldIndex)

				if p, found := pointerField(f.Type, path+"."+f.Name); found {
					return p, true
				}

			}

		}
		return "", false
	default:
		return "", false
	}
}

// A slot is two 32-bit words so that eight of them share a cache line, which is
// what makes a linear probe walk memory the prefetcher has already fetched. A
// field widened to 64 bits would double the index and halve the number of
// candidates a probe tests per miss.
func TestIndexSlotIsEightBytes(t *testing.T) {
	const cacheLine = 64

	typ := goutil.TypeFor[slot]()
	if got := typ.Size(); got != slotBytes {
		t.Errorf("a slot is %d bytes, want %d; the reported index size would be wrong", got, slotBytes)
	}
	for _, f := range []struct {
		name string
		want uintptr
	}{{"tag", 0}, {"id", 4}} {
		field, ok := typ.FieldByName(f.name)
		if !ok {
			t.Fatalf("the slot has no field named %s; update this test with the layout", f.name)
		}
		if field.Offset != f.want {
			t.Errorf("offsetof(slot.%s) = %d, want %d", f.name, field.Offset, f.want)
		}
	}
	if cacheLine%slotBytes != 0 {
		t.Errorf("%d byte slots do not divide a %d byte cache line", slotBytes, cacheLine)
	}
}

// A shard must occupy whole cache lines, or two goroutines writing unrelated
// keys in neighbouring shards contend for a line as surely as if they shared a
// lock.
func TestShardFitsWholeCacheLines(t *testing.T) {
	if size := goutil.TypeFor[shard]().Size(); size%cacheLine != 0 {
		t.Errorf("a shard is %d bytes, which is not a multiple of %d: two shards will share a cache line",
			size, cacheLine)
	}
}

// The pointer readers load constantly must not share a cache line with the
// fields writers change. If it did, every write would invalidate that line on
// every reading core, and the read path's freedom from shared writes would be
// lost to a neighbouring field.
func TestPublishedPointerIsAloneOnItsLine(t *testing.T) {
	typ := goutil.TypeFor[shard]()
	gen, ok := typ.FieldByName("gen")
	if !ok {
		t.Fatal("the shard has no field named gen; update this test with the layout")
	}
	mu, ok := typ.FieldByName("mu")
	if !ok {
		t.Fatal("the shard has no field named mu")
	}

	if gen.Offset < cacheLine {
		t.Errorf("the published pointer is at offset %d, inside the first cache line", gen.Offset)
	}
	if mu.Offset-gen.Offset < cacheLine {
		t.Errorf("the mutex is %d bytes after the published pointer; they share a cache line",
			mu.Offset-gen.Offset)
	}
}
