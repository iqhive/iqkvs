package pages_test

import (
	"reflect"
	"testing"
	"unsafe"

	"github.com/iqhive/iqkvs/internal/goutil"
	"github.com/iqhive/iqkvs/memory/internal/pages"
)

// An entry is 32 bytes so that two of them share a cache line and a page is a
// whole number of lines. A field reordered into padding grows it to 40, which
// puts an entry across a line boundary and costs a second miss on the read
// path. That is a benchmark regression months later unless it is a test now.
func TestEntryLayoutIsPinned(t *testing.T) {
	const (
		cacheLine = 64
		want      = 32
	)

	if got := unsafe.Sizeof(pages.Entry{}); got != want {
		t.Errorf("sizeof(Entry) = %d, want %d", got, want)
	}
	// The alignment itself is not a constant across targets: a uint64 aligns
	// to eight bytes on a 64-bit target and to four on a 32-bit one, and this
	// repository builds for both. What the layout needs is that the entry is
	// aligned exactly as its widest field is, so the compiler inserted no
	// padding to widen it, and that its size is a whole number of alignments,
	// so consecutive entries in a page sit end to end with no gap between.
	if got, want := unsafe.Alignof(pages.Entry{}), unsafe.Alignof(uint64(0)); got != want {
		t.Errorf("alignof(Entry) = %d, want %d, the alignment of its widest field", got, want)
	}
	if got := unsafe.Sizeof(pages.Entry{}) % unsafe.Alignof(pages.Entry{}); got != 0 {
		t.Errorf("an entry is %d bytes past a multiple of its %d byte alignment, so a page pads between entries",
			got, unsafe.Alignof(pages.Entry{}))
	}
	if cacheLine%want != 0 {
		t.Errorf("%d entries do not divide a %d byte cache line", want, cacheLine)
	}

	var e pages.Entry
	for _, f := range []struct {
		name string
		got  uintptr
		want uintptr
	}{
		{"Off", unsafe.Offsetof(e.Off), 0},
		{"Ver", unsafe.Offsetof(e.Ver), 8},
		{"Exp", unsafe.Offsetof(e.Exp), 16},
		{"KeyLen", unsafe.Offsetof(e.KeyLen), 24},
		{"ValLen", unsafe.Offsetof(e.ValLen), 28},
	} {
		if f.got != f.want {
			t.Errorf("offsetof(Entry.%s) = %d, want %d", f.name, f.got, f.want)
		}
	}
}

// The point of a pointer-free entry is that the garbage collector never enters
// a page. One pointer field anywhere in the entry, however small, turns every
// page into memory the mark phase has to walk, and the cost is proportional to
// the number of entries the store holds rather than to the work it is doing.
func TestEntryContainsNoPointers(t *testing.T) {
	if path, found := pointerField(goutil.TypeFor[pages.Entry](), "Entry"); found {
		t.Errorf("%s holds a pointer; a page must be invisible to the garbage collector", path)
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

// A page is the unit a write copies, and its size in bytes is what the page
// size dial actually costs. Stating the four sizes here keeps the trade-off in
// the documentation honest and fails if the entry ever changes size.
func TestPagesAreWholeCacheLines(t *testing.T) {
	const cacheLine = 64

	for size, wantBytes := range map[int]uintptr{64: 2048, 128: 4096, 256: 8192, 512: 16384} {
		bytes := uintptr(size) * unsafe.Sizeof(pages.Entry{})
		if bytes != wantBytes {
			t.Errorf("a page of %d entries is %d bytes, want %d", size, bytes, wantBytes)
		}
		if bytes%cacheLine != 0 {
			t.Errorf("a page of %d entries is %d bytes, which is not a multiple of %d", size, bytes, cacheLine)
		}
	}
}
