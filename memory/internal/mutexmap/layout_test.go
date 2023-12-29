package mutexmap

import (
	"reflect"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/iqhive/iqkvs/internal/goutil"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// Sharding exists so that goroutines working on unrelated keys do not contend.
// If two shards share a cache line they contend anyway, through the hardware
// rather than through the lock, and no amount of shard tuning fixes it.
//
// This test also holds the package documentation to its arithmetic. The doc
// claims that swapping the lock type brings a shard from two cache lines to
// one, and that claim is the only structural advantage this candidate has over
// B-A, so it is measured here rather than asserted in prose. The mirror struct
// is B-A's shard rebuilt field for field with its own lock, because the real
// one is unexported in another package and copying its number would be exactly
// the flattery the bake-off is trying to avoid.
func TestShardIsOneCacheLine(t *testing.T) {
	size := goutil.TypeFor[shard]().Size()
	if size%cacheLine != 0 {
		t.Errorf("a shard is %d bytes, which is not a multiple of %d: two shards will share a cache line",
			size, cacheLine)
	}
	if size > 4*cacheLine {
		t.Errorf("a shard is %d bytes; that much padding per shard is worth questioning", size)
	}

	// B-A's shard, rebuilt with the lock it actually uses. The fields are
	// blank because only their sizes and order matter here, and a named field
	// nothing reads is a lint failure rather than documentation.
	type readWriteShard struct {
		_ sync.RWMutex             // mu
		_ map[string]engine.Record // entries
		_ [3]uint64                // rev, bytes and minExp
		_ atomic.Uint64            // contentions

		_ [cacheLine - (24+8+8+8+8+8)%cacheLine]byte
	}

	if got := uintptr(cacheLine); size != got {
		t.Errorf("a shard is %d bytes, not %d: the package doc claims one cache line per shard", size, got)
	}
	// Two lines against one, and worth being precise about why. B-A's six
	// fields come to exactly 64 bytes, at which point its padding expression
	// adds a whole spare line rather than nothing; the same six fields with a
	// plain mutex come to 48 and round up to one line. Half the saving is the
	// smaller lock and half is that rounding, and the doc says so.
	if rw, want := goutil.TypeFor[readWriteShard]().Size(), uintptr(2*cacheLine); rw != want {
		t.Errorf("a read-write shard is %d bytes, not %d: the doc compares one padded line against two",
			rw, want)
	}
}

// GCPointersPerEntry decides how mark time scales with the number of entries,
// and the bake-off ranks candidates on it, so a table that guesses the number
// or copies a neighbour's flatters itself. Counting the pointer-shaped words in
// the types actually stored is the only way the constant can be wrong and be
// noticed.
func TestGCPointersPerEntryMatchesTheLayout(t *testing.T) {
	// The map stores one string key and one engine.Record per entry, both
	// inline in the map's slots, so the traced words are whatever those two
	// types contain.
	counted := float64(pointerWords(goutil.TypeFor[string]()) +
		pointerWords(goutil.TypeFor[engine.Record]()))

	if claimed := (&Table{}).Traits().GCPointersPerEntry; claimed != counted {
		t.Errorf("Traits claims %v garbage-collector pointers per entry, and the layout has %v",
			claimed, counted)
	}
}

// pointerWords counts the words the collector must trace in a value of type ty.
//
// It exists so that the test above counts the structure rather than restating
// the constant it is checking: a field added to engine.Record, or a key type
// that grew a pointer, changes this number without anybody having to remember
// to change it.
func pointerWords(ty reflect.Type) int {
	switch ty.Kind() {
	case reflect.Pointer, reflect.UnsafePointer, reflect.String, reflect.Slice,
		reflect.Map, reflect.Chan, reflect.Func:
		return 1
	case reflect.Interface:
		return 2
	case reflect.Struct:
		n := 0
		{
			fieldType := ty

			for fieldIndex, fieldCount := 0, fieldType.NumField(); fieldIndex < fieldCount; fieldIndex++ {
				f := fieldType.Field(fieldIndex)

				n += pointerWords(f.Type)

			}

		}
		return n
	case reflect.Array:
		return ty.Len() * pointerWords(ty.Elem())
	default:
		return 0
	}
}
