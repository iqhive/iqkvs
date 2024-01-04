package seqlock

import (
	"reflect"
	"testing"

	"github.com/iqhive/iqkvs/internal/goutil"
)

// gcPointers counts the words the garbage collector has to trace in a value of
// type t.
//
// It walks the structure rather than trusting a number written down beside it.
// Two engines in an earlier round reported a pointer count that flattered them,
// and both were caught by counting instead of asserting, which is why this
// walks fields it could have skipped.
func gcPointers(t reflect.Type) float64 {
	switch t.Kind() {
	case reflect.String, reflect.Pointer, reflect.UnsafePointer,
		reflect.Map, reflect.Chan, reflect.Func, reflect.Slice:
		// One traced word each. A string and a slice carry lengths as well, but
		// a length is not a pointer and the collector does not follow it.
		return 1
	case reflect.Interface:
		// Both words are pointers: one to the type descriptor and one to the
		// value.
		return 2
	case reflect.Array:
		return float64(t.Len()) * gcPointers(t.Elem())
	case reflect.Struct:
		var n float64
		{
			fieldType := t

			for fieldIndex, fieldCount := 0, fieldType.NumField(); fieldIndex < fieldCount;

			// The collector's mark time scales with the pointers it must trace per entry,
			// so the number a table reports decides how a store behaves as it grows rather
			// than how fast one operation is. Reporting someone else's number is how a
			// table wins a comparison it should have lost.
			fieldIndex++ {
				f := fieldType.Field(fieldIndex)

				n += gcPointers(f.Type)

			}

		}
		return n
	default:
		return 0
	}
}

func TestGCPointersPerEntry(t *testing.T) {
	inSlot := gcPointers(goutil.TypeFor[slot]())
	if inSlot != 2 {
		t.Errorf("a slot holds %v traced pointers, expected the key and the value pointer", inSlot)
	}
	// The value pointer leads to a string, which the collector traces as well.
	// Counting the slot alone would understate the cost by a third.
	behindTheValuePointer := gcPointers(goutil.TypeFor[string]())

	got := inSlot + behindTheValuePointer
	if want := New(Config{Shards: 1}).Traits().GCPointersPerEntry; got != want {
		t.Errorf("the layout traces %v pointers per entry and Traits reports %v", got, want)
	}
}

// Stats reports index memory in bytes, and production code may not ask a struct
// for its own size, so the size is a constant. A constant nobody checks is a
// number that drifts the first time a field is added.
func TestSlotIsTheSizeTheStatsClaim(t *testing.T) {
	if got := goutil.TypeFor[slot]().Size(); got != slotBytes {
		t.Errorf("a slot is %d bytes and slotBytes says %d, so Stats reports the wrong index size", got, slotBytes)
	}
}

// Sharding exists so that goroutines working on unrelated keys do not contend.
// If two shards share a cache line they contend anyway, through the hardware
// rather than through the lock, and no amount of shard tuning fixes it.
func TestShardFitsWholeCacheLines(t *testing.T) {
	size := goutil.TypeFor[shard]().Size()
	if size%cacheLine != 0 {
		t.Errorf("a shard is %d bytes, which is not a multiple of %d: two shards will share a cache line",
			size, cacheLine)
	}
	if size > 4*cacheLine {
		t.Errorf("a shard is %d bytes; that much padding per shard is worth questioning", size)
	}
}

// A successful read touches the sequence counter and the table pointer and
// nothing else. If a field a writer stores to shares their cache line, then
// every write invalidates the line every reader is loading, and the design has
// reintroduced by accident exactly the sharing it removed on purpose.
func TestTheReadPathSharesNoCacheLineWithAWrite(t *testing.T) {
	st := goutil.TypeFor[shard]()
	read := map[string]bool{"seq": true, "tab": true}

	var readLimit uintptr
	fieldType2 := st

	for fieldIndex2, fieldCount2 := 0, fieldType2.NumField(); fieldIndex2 < fieldCount2; fieldIndex2++ {
		f := fieldType2.Field(fieldIndex2)

		if read[f.Name] {
			if end := f.Offset + f.Type.Size(); end > readLimit {
				readLimit = end
			}
		}

	}

	if readLimit == 0 {
		t.Fatal("neither field the read path touches was found, so this test is checking nothing")
	}
	fieldType3 := st

	for fieldIndex3, fieldCount3 := 0, fieldType3.NumField(); fieldIndex3 < fieldCount3; fieldIndex3++ {
		f := fieldType3.Field(fieldIndex3)

		if read[f.Name] || f.Name == "_" {
			continue
		}
		if f.Offset < cacheLine {
			t.Errorf("%s is at offset %d, inside the first cache line, which the read path loads on every Get",
				f.Name, f.Offset)
		}

	}

	if readLimit > cacheLine {
		t.Errorf("the read path spans %d bytes, which is more than one cache line", readLimit)
	}
}
