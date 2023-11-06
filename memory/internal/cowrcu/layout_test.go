package cowrcu

import (
	"reflect"
	"testing"
	"unsafe"

	"github.com/iqhive/iqkvs/internal/goutil"
)

// ShardTypeForTest exposes the shard's layout to the package's external test,
// which is where the rest of the cache-line assertions live.
func ShardTypeForTest() reflect.Type { return goutil.TypeFor[shard]() }

// A shard is written by one writer and read by every core at once, so its
// layout decides how much coherence traffic a read costs. This pins the
// numbers, because a field added to the writer's block would silently push it
// into the line the readers are loading and the cost would show up as an
// unexplained regression in the bake-off rather than as a failing test.
func TestShardLayout(t *testing.T) {
	const cacheLine = 64

	typ := goutil.TypeFor[shard]()
	if got, want := typ.Size(), uintptr(192); got != want {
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

	// The writer's fields have to fit in the one line they were given. A ninth
	// word would spill into the next line, which costs a second invalidation
	// per write and, worse, would eventually reach back towards the ring
	// pointer as the struct grew.
	writer := typ.Size() - offsets["mu"]
	if writer != cacheLine {
		t.Errorf("the writer's block is %d bytes, want %d", writer, cacheLine)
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
