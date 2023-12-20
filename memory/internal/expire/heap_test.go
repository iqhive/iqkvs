package expire_test

import (
	"strconv"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/memory/internal/expire"
)

// heapCompactFloorForTest mirrors the unexported floor below which the heap
// stops bothering to compact. It is repeated here rather than exported, because
// exporting it would invite a caller to depend on a number that exists purely
// to stop the rule firing on a heap too small for it to matter.
const heapCompactFloorForTest = 32

// Lazy deletion is only affordable if the tombstones it leaves are swept up
// eventually. Without the compaction rule, a table that sets and clears TTLs
// for years grows an array of dead entries that nothing ever pops, which is a
// leak that no test of reclamation would ever notice: every live key still
// expires exactly on time while the memory behind the dead ones is never
// returned.
func TestHeapCompactsAwayTombstones(t *testing.T) {
	t.Parallel()

	h := expire.NewHeap()

	count := 200
	for i := 0; i < count; i++ {

		h.Record("k"+strconv.Itoa(i), baseNanos+int64(i+1)*msNanos)

	}

	if got := h.Tombstones(); got != 0 {
		t.Errorf("a heap of live entries reports %d tombstones", got)
	}

	count2 := 200
	for i := 0; i < count2; i++ {

		h.Forget("k" + strconv.Itoa(i))

	}

	if got := h.Tombstones(); got > heapCompactFloorForTest {
		t.Errorf("forgetting every key left %d tombstones; the compaction rule did not fire", got)
	}

	count3 :=

		// Rewriting one key is the other way to make tombstones, and the way a real
		// workload makes them by the million: every Set with a TTL supersedes the
		// entry the last one pushed.
		500
	for i := 0; i < count3; i++ {

		h.Record("hot", baseNanos+int64(i+1)*msNanos)

	}

	if got := h.Tombstones(); got > heapCompactFloorForTest {
		t.Errorf("five hundred rewrites of one key left %d tombstones", got)
	}

	// The survivor still expires on time, which is the thing compaction must
	// not disturb.
	reclaimed, _ := h.Step(baseNanos+600*msNanos, 8, func(key string) bool {
		if key != "hot" {
			t.Errorf("the heap offered %q, which was forgotten", key)
			return false
		}
		return true
	})
	if reclaimed != 1 {
		t.Errorf("the heap reclaimed %d keys; only the surviving one was due", reclaimed)
	}
	if got := h.Tombstones(); got != 0 {
		t.Errorf("an empty heap reports %d tombstones", got)
	}
}

// Superseding a key leaves the old entry in the array as a tombstone, and a
// tombstone that ends up on the root would be answering the next question on
// behalf of a key that no longer has that deadline. Both directions of that are
// wrong for a caller that sleeps on the answer.
//
// Earlier than every live deadline, it wakes the caller for nothing: the caller
// arms a timer, the step it takes reclaims nothing, and only then is it told
// the real deadline. Waking once per expiry rather than once per tick is the
// heap's entire advantage over the wheel, and a strategy that spends a wake-up
// per superseded key has given it away.
func TestHeapDoesNotWakeTheCallerForASupersededDeadline(t *testing.T) {
	t.Parallel()

	h := expire.NewHeap()
	soon := baseNanos + 100*msNanos
	later := baseNanos + int64(time.Hour)
	h.Record("a", soon)
	// The rewrite pushes the key's deadline out. The entry holding the old one
	// is now dead, and it sorts ahead of every live entry in the array.
	h.Record("a", later)

	_, next := h.Step(baseNanos, 8, func(key string) bool {
		t.Errorf("the heap offered %q at %d, before its deadline of %d", key, baseNanos, later)
		return false
	})
	if next != later {
		t.Errorf("the heap names %d as its next deadline; the only deadline it holds is %d, and the difference is a wake-up spent on a key that no longer expires then",
			next, later)
	}
}

// The other direction of the same defect. Once the last live entry has been
// reclaimed the heap holds no deadline at all, and it has to say so: a caller
// reads zero as "no timer needed", so a tombstone's deadline answering here
// arms a timer for a key that does not exist, and the heap keeps that dead
// key's string in memory until the timer fires. Below the compaction floor
// nothing else would ever clear it.
func TestHeapNamesNoDeadlineOnceItHoldsNone(t *testing.T) {
	t.Parallel()

	h := expire.NewHeap()
	due := baseNanos + 100*msNanos
	// Pulling the deadline in leaves a tombstone that sorts behind the live
	// entry, so it is still there once the live one has been popped.
	h.Record("a", baseNanos+int64(time.Hour))
	h.Record("a", due)

	reclaimed, next := h.Step(due, 8, func(string) bool { return true })
	if reclaimed != 1 {
		t.Fatalf("the heap reclaimed %d keys at %d; the one key it held was due", reclaimed, due)
	}
	if next != 0 {
		t.Errorf("the heap names %d as its next deadline while holding nothing, so a caller arms a timer for a key that is gone", next)
	}
	if got := h.Tombstones(); got != 0 {
		t.Errorf("the heap kept %d dead entries, and with them the keys they name, below the size at which compaction would clear them", got)
	}
}
