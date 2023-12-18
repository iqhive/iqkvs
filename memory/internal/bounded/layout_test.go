package bounded

import (
	"testing"
	"unsafe"

	"github.com/iqhive/iqkvs/internal/goutil"
)

// A shard carries a lock, a table, an identifier map and a whole eviction
// policy, which is more state than the striped baseline's shard holds. Sharding
// exists so that goroutines working on unrelated keys do not contend, and if two
// shards share a cache line they contend anyway, through the hardware rather
// than through the lock. This pins the arithmetic so that a field added to the
// shard fails here, where the cost is visible, rather than as an unexplained
// regression in the bake-off.
func TestShardFitsWholeCacheLines(t *testing.T) {
	size := goutil.TypeFor[shard]().Size()
	if size%cacheLine != 0 {
		t.Errorf("a shard is %d bytes, which is not a multiple of %d: two shards will share a cache line",
			size, cacheLine)
	}
	if got, want := size, uintptr(128); got != want {
		t.Errorf("a shard is %d bytes, want %d; the padding no longer matches the fields", got, want)
	}
}

// The entry is what every stored key costs on top of its key and its value, and
// the identifier is the whole of the integration with the eviction policy. If it
// grew past one word the policy would be cheaper to drive externally, which is
// the comparison this package exists to lose or win.
func TestEntryIsARecordAndOneWord(t *testing.T) {
	var e entry
	if got, want := unsafe.Sizeof(e), unsafe.Sizeof(e.rec)+8; got != want {
		t.Errorf("an entry is %d bytes, want %d: the identifier is no longer one word of padding-free overhead",
			got, want)
	}
	if unsafe.Offsetof(e.id) != unsafe.Sizeof(e.rec) {
		t.Errorf("the identifier is at offset %d, after a %d-byte record: the entry has grown a hole",
			unsafe.Offsetof(e.id), unsafe.Sizeof(e.rec))
	}
}
