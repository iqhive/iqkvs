package arena

import (
	"reflect"
	"strconv"
	"testing"
	"unsafe"

	"github.com/iqhive/iqkvs/internal/goutil"
)

const cacheLine = 64

// A reference must be eight bytes. The layout exists so that an entry can name
// a value without a slice header, and a reference that grew to two words would
// give back the twenty-four bytes per entry the packing was there to save,
// silently, at the next field somebody added.
func TestRefIsOneWord(t *testing.T) {
	// The packing this pins is a property of the 64-bit builds these engines are
	// tuned for. On a 32-bit target a uint64 aligns to four bytes and a pointer
	// is four bytes wide, so the sizes, offsets and alignments differ by
	// construction, and asserting the 64-bit numbers there would be testing the
	// compiler rather than this code. The library must still build and pass on
	// those targets, which is what the cross-build job checks.
	if strconv.IntSize != 64 {
		t.Skip("the layout is pinned for 64-bit builds")
	}

	if got := unsafe.Sizeof(Ref(0)); got != 8 {
		t.Errorf("a Ref is %d bytes, want 8", got)
	}
	if got := unsafe.Alignof(Ref(0)); got != 8 {
		t.Errorf("a Ref aligns to %d bytes, want 8", got)
	}
}

// The entry's size and its field offsets are pinned, because two entries per
// cache line is the reason a probe that touches one entry does not pay for a
// second cache miss to read its neighbour. A field added or reordered here
// would show up as a slower benchmark months later rather than as a failure
// now.
func TestEntryLayout(t *testing.T) {
	// The packing this pins is a property of the 64-bit builds these engines are
	// tuned for. On a 32-bit target a uint64 aligns to four bytes and a pointer
	// is four bytes wide, so the sizes, offsets and alignments differ by
	// construction, and asserting the 64-bit numbers there would be testing the
	// compiler rather than this code. The library must still build and pass on
	// those targets, which is what the cross-build job checks.
	if strconv.IntSize != 64 {
		t.Skip("the layout is pinned for 64-bit builds")
	}

	var e Entry
	if got := unsafe.Sizeof(e); got != 32 {
		t.Errorf("an Entry is %d bytes, want 32", got)
	}
	if cacheLine%unsafe.Sizeof(e) != 0 {
		t.Errorf("an Entry is %d bytes, which does not divide the %d-byte cache line: entries would straddle lines",
			unsafe.Sizeof(e), cacheLine)
	}
	for _, f := range []struct {
		name string
		got  uintptr
		want uintptr
	}{
		{"Key", unsafe.Offsetof(e.Key), 0},
		{"Val", unsafe.Offsetof(e.Val), 8},
		{"Ver", unsafe.Offsetof(e.Ver), 16},
		{"Exp", unsafe.Offsetof(e.Exp), 24},
	} {
		if f.got != f.want {
			t.Errorf("Entry.%s is at offset %d, want %d", f.name, f.got, f.want)
		}
	}
	if got := unsafe.Alignof(e); got != 8 {
		t.Errorf("an Entry aligns to %d bytes, want 8", got)
	}
}

// This is the property the whole package exists for: an entry holds no pointer,
// so a table of ten million entries costs the garbage collector's mark phase
// nothing at all. A single string, slice, map or pointer field added to Entry
// would restore one pointer per entry and with it the mark time the arena was
// built to remove, and nothing else in the package would fail.
func TestEntryHoldsNoPointers(t *testing.T) {
	if path, ok := findPointer(goutil.TypeFor[Entry](), "Entry"); ok {
		t.Errorf("%s holds a pointer; a table of these is no longer invisible to the collector", path)
	}
	if path, ok := findPointer(goutil.TypeFor[Ref](), "Ref"); ok {
		t.Errorf("%s holds a pointer", path)
	}
}

// findPointer walks a type and reports the first field the garbage collector
// would have to follow, naming the path to it so that a failure says which
// field was added rather than that something, somewhere, is wrong.
func findPointer(t reflect.Type, path string) (string, bool) {
	switch t.Kind() {
	case reflect.Pointer, reflect.UnsafePointer, reflect.String, reflect.Slice,
		reflect.Map, reflect.Chan, reflect.Func, reflect.Interface:
		return path + " (" + t.Kind().String() + ")", true
	case reflect.Array:
		return findPointer(t.Elem(), path+"[]")
	case reflect.Struct:
		{
			fieldType := t

			for fieldIndex, fieldCount := 0, fieldType.NumField(); fieldIndex < fieldCount; fieldIndex++ {
				f := fieldType.Field(fieldIndex)

				if p, ok := findPointer(f.Type, path+"."+f.Name); ok {
					return p, true
				}

			}

		}
		return "", false
	default:
		return "", false
	}
}

// The header's size is part of the format: it is documented as sixty-four
// bytes, images written by earlier builds have their payload at that offset,
// and it is what puts a mapped arena's first byte on a cache-line boundary.
func TestHeaderSizeIsPartOfTheFormat(t *testing.T) {
	if HeaderSize != 64 {
		t.Errorf("HeaderSize is %d, want 64: existing images put the arena at byte 64", HeaderSize)
	}
	if HeaderSize%cacheLine != 0 {
		t.Errorf("a header of %d bytes does not put the arena on a cache-line boundary", HeaderSize)
	}
	h := Header{Version: formatVersion, PayloadLen: 1}
	buf, err := h.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	if len(buf) != HeaderSize {
		t.Errorf("a marshalled header is %d bytes, want %d", len(buf), HeaderSize)
	}
	if offReserved+16 != HeaderSize {
		t.Errorf("the reserved region runs from %d to %d, not to the end of the header", offReserved, HeaderSize)
	}
}
