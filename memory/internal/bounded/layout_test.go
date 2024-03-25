package bounded

import (
	"reflect"
	"testing"
	"unsafe"
)

// A shard carries a lock, a table, an identifier map and a whole eviction
// policy, which is more state than the striped baseline's shard holds. Sharding
// exists so that goroutines working on unrelated keys do not contend, and if two
// shards share a cache line they contend anyway, through the hardware rather
// than through the lock. This pins the arithmetic so that a field added to the
// shard fails here, where the cost is visible, rather than as an unexplained
// regression in the bake-off.
func TestShardFitsWholeCacheLines(t *testing.T) {
	size := reflect.TypeFor[shard]().Size()
	if size%cacheLine != 0 {
		t.Errorf("a shard is %d bytes, which is not a multiple of %d: two shards will share a cache line",
			size, cacheLine)
	}
	// Three lines rather than two, because the byte total became two numbers,
	// bytes of keys and bytes of values, which is what the front end reports;
	// see [engine.Engine.Bytes]. The second of them took the word that used to
	// end the second line, and what moved to the third line is the three
	// counters an ordinary write never touches, so the write still touches the
	// two lines it did.
	if got, want := size, uintptr(192); got != want {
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

// An admission slot carries a refusal counter that is written on the write path
// of a full shard, so two shards whose slots shared a cache line would contend
// through the hardware exactly as two shards on one line do. This pins the
// arithmetic so that a field added here fails the test rather than showing up
// as an unexplained regression in the bake-off.
func TestAnAdmissionSlotFitsAWholeCacheLine(t *testing.T) {
	size := reflect.TypeFor[admission]().Size()
	if size%cacheLine != 0 {
		t.Errorf("an admission slot is %d bytes, which is not a multiple of %d: two shards' "+
			"filters will share a cache line", size, cacheLine)
	}
	if got, want := size, uintptr(cacheLine); got != want {
		t.Errorf("an admission slot is %d bytes, want %d; the padding no longer matches the fields",
			got, want)
	}
}

// The number the admission filter's sampling varies on is written by every read
// of a filtered store, so where it sits decides whether such a read fetches one
// of the shard's cache lines or both. Beside the lock it is the line the read
// has already taken to look the key up; at the far end of the shard, which is
// where it was, it is a second line on every read. The claim is structural, so
// it is pinned here rather than argued in a comment.
func TestTheSamplingNumberSharesTheLocksCacheLine(t *testing.T) {
	var s shard
	if got := unsafe.Offsetof(s.mu); got != 0 {
		t.Fatalf("the lock is at offset %d, so this test is measuring the wrong line", got)
	}
	if end := unsafe.Offsetof(s.sampling) + unsafe.Sizeof(s.sampling); end > cacheLine {
		t.Errorf("the sampling number ends at byte %d of the shard, past the lock's %d-byte line: "+
			"a read of a filtered store now touches a second line", end, cacheLine)
	}
}
