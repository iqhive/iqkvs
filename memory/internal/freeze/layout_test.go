package freeze

import (
	"testing"

	"github.com/iqhive/iqkvs/internal/goutil"
)

// Sharding exists so that goroutines working on unrelated keys do not contend.
// If two shards share a cache line they contend anyway, through the hardware
// rather than through the lock, and no amount of shard tuning fixes it. The
// exact size is pinned as well as its divisibility, so that adding a field to
// the writer's half is a decision somebody takes rather than a regression
// nobody sees.
func TestShardFitsWholeCacheLines(t *testing.T) {
	size := goutil.TypeFor[shard]().Size()
	if size%cacheLine != 0 {
		t.Errorf("a shard is %d bytes, which is not a multiple of %d: two shards will share a cache line",
			size, cacheLine)
	}
	if want := uintptr(3 * cacheLine); size != want {
		t.Errorf("a shard is %d bytes, want %d: a field was added or removed, so the padding needs revisiting",
			size, want)
	}
}

// The read path loads both published pointers, so they belong on one cache
// line: two lines would be two misses per miss in the overlay, and the second
// one buys nothing because neither pointer is ever written by a reader.
func TestBothPublishedPointersShareOneCacheLine(t *testing.T) {
	overlay := fieldOffset(t, "overlay")
	frozen := fieldOffset(t, "frozen")

	if overlay/cacheLine != frozen/cacheLine {
		t.Errorf("the overlay pointer is at offset %d and the frozen pointer at %d: a read touches two cache lines",
			overlay, frozen)
	}
	if overlay < cacheLine {
		t.Errorf("the published pointers start at offset %d, inside the first cache line, where the previous shard's fields can reach them",
			overlay)
	}
}

// Writers store the overlay pointer on every write and take the mutex around
// it. If the mutex shared the readers' line, every attempt to take it would
// invalidate that line on every core that was reading, and the read path's
// freedom from shared writes would be lost to a neighbouring field rather than
// to anything in the design.
func TestTheWritersFieldsAreACacheLineAwayFromThePublishedPointers(t *testing.T) {
	overlay := fieldOffset(t, "overlay")
	mu := fieldOffset(t, "mu")

	if mu-overlay < cacheLine {
		t.Errorf("the mutex is %d bytes after the published pointers; they share a cache line", mu-overlay)
	}
}

// An overlay slot is a record plus its tombstone flag. Pinning the size states
// what a tombstone costs, which the documentation claims is eight bytes after
// padding for the entries in the overlay and nothing at all for the rest.
func TestOverlaySlotLayout(t *testing.T) {
	slotType := goutil.TypeFor[slot]()
	recType := goutil.TypeFor[slot]().Field(0).Type

	if want := recType.Size() + 8; slotType.Size() != want {
		t.Errorf("a slot is %d bytes and a record is %d: the tombstone flag costs %d bytes, not the 8 the documentation claims",
			slotType.Size(), recType.Size(), slotType.Size()-recType.Size())
	}
}

func fieldOffset(t *testing.T, name string) uintptr {
	t.Helper()
	f, ok := goutil.TypeFor[shard]().FieldByName(name)
	if !ok {
		t.Fatalf("the shard has no field named %q; update this test with the layout", name)
	}
	return f.Offset
}
