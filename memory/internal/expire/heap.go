package expire

// heapEntry is one deadline in the heap.
//
// The sequence number is what makes lazy deletion work without a search. An
// entry is live only while the index still maps its key to this exact sequence
// number, so superseding a key is a map write and a push, and no one has to
// find the old entry to take it out.
type heapEntry struct {
	key      string
	deadline int64
	seq      uint64
}

// heapCompactFloor is the size below which tombstones are not worth compacting.
//
// Rebuilding a heap of a dozen entries costs more in branches than the
// tombstones cost in memory, and a small heap of stale entries is drained by
// ordinary stepping soon enough.
const heapCompactFloor = 32

// Heap is a binary min-heap of deadlines with lazy deletion.
//
// It is the only strategy here that always knows the exact next deadline: once
// the dead entries have been lifted off the root, the root is it, so a caller
// can sleep precisely and wake once per expiry rather than once per tick. That
// is the case for it. The case against is that every write sifts an entry
// through log n levels, and a workload that rewrites keys far more often than
// they expire pays that on every write for a reclamation it never needs.
//
// Deletion is lazy. Forget removes the key from the index and leaves the entry
// in the array as a tombstone, because sifting an entry out of the middle of a
// heap means knowing where it is, and maintaining a position per key doubles
// the map traffic on the write path for the benefit of a case that stepping
// handles for free.
//
// Tombstones are compacted when they outnumber the live entries, and only above
// heapCompactFloor entries. Compaction filters the array and reheapifies in
// O(n), and each compaction is paid for by at least n/2 removals that were
// O(1), so the amortised cost of a removal stays constant. The rule is checked
// after any operation that can create or clear a tombstone, so a table that is
// written to but never stepped cannot grow an unbounded array of dead entries.
type Heap struct {
	entries []heapEntry
	// index maps a key to the sequence number of its live entry. A key absent
	// from the index has no live entry at all, which is how a tombstone is
	// recognised without touching the heap.
	index map[string]uint64
	seq   uint64
}

// NewHeap returns an empty heap sweeper.
func NewHeap() *Heap {
	return &Heap{index: make(map[string]uint64)}
}

// Name identifies the strategy.
func (h *Heap) Name() string { return "heap" }

// Record notes that a key gained or changed a deadline.
func (h *Heap) Record(key string, deadline int64) {
	if !hasDeadline(deadline) {
		h.Forget(key)
		return
	}
	// Sequence numbers start at one so that the zero value a missing key yields
	// from the map can never be mistaken for a live entry.
	h.seq++
	h.index[key] = h.seq
	h.push(heapEntry{key: key, deadline: deadline, seq: h.seq})
	h.maybeCompact()
}

// Forget notes that a key was removed or made persistent.
func (h *Heap) Forget(key string) {
	if _, ok := h.index[key]; !ok {
		return
	}
	delete(h.index, key)
	h.maybeCompact()
}

// live reports whether an entry is still the one the index points at.
func (h *Heap) live(e heapEntry) bool {
	s, ok := h.index[e.key]
	return ok && s == e.seq
}

// Step pops deadlines that have passed, up to budget of them.
func (h *Heap) Step(now int64, budget int, expire func(key string) bool) (int, int64) {
	reclaimed, calls := 0, 0
	for len(h.entries) > 0 && calls < budget {
		top := h.entries[0]
		if top.deadline > now {
			break
		}
		h.pop()
		if !h.live(top) {
			// A tombstone costs a pop and nothing else. It is deliberately not
			// charged against the budget, which exists to bound how much of the
			// caller's table one step disturbs; discarding a dead entry
			// disturbs nothing and is bounded overall by the number of removals
			// that created them.
			continue
		}
		delete(h.index, top.key)
		calls++
		if expire(top.key) {
			reclaimed++
		}
	}
	// A tombstone left on the root would answer the next question on behalf of a
	// key that no longer has that deadline: earlier than every live entry, it
	// wakes the caller for nothing, which is the once-per-tick behaviour this
	// strategy exists to avoid; later than every live entry, with the last live
	// entry just reclaimed, it hands a caller holding nothing a deadline to arm
	// a timer for, and holds the dead key's string until that timer fires.
	// Lifting the dead roots off here is what makes next exactly the earliest
	// live deadline, and zero exactly when no live deadline is held. Each pop is
	// paid for by the removal that created the tombstone, so a removal stays
	// O(1) amortised.
	for len(h.entries) > 0 && !h.live(h.entries[0]) {
		h.pop()
	}
	h.maybeCompact()

	var next int64
	if len(h.entries) > 0 {
		next = h.entries[0].deadline
	}
	return reclaimed, next
}

// Reset returns the sweeper to its empty state.
func (h *Heap) Reset() {
	clear(h.entries)
	h.entries = h.entries[:0]
	clear(h.index)
	h.seq = 0
}

// Tombstones reports how many entries in the heap are dead, for the bake-off's
// memory column and for the test that the compaction rule actually fires.
func (h *Heap) Tombstones() int { return len(h.entries) - len(h.index) }

// maybeCompact rebuilds the heap once the dead outnumber the living.
func (h *Heap) maybeCompact() {
	dead := len(h.entries) - len(h.index)
	if len(h.entries) < heapCompactFloor || dead*2 <= len(h.entries) {
		return
	}
	live := h.entries[:0]
	for _, e := range h.entries {
		if h.live(e) {
			live = append(live, e)
		}
	}
	// Filtering in place only ever writes behind the read position, so the
	// entries still to be read are untouched. The tail is cleared rather than
	// left alone because it holds the only reference to those keys' strings.
	clear(h.entries[len(live):])
	h.entries = live
	h.heapify()
}

// before orders two entries. The sequence number breaks ties so that the heap
// has one shape for one sequence of operations, which is what lets a fuzz
// failure be replayed.
func before(a, b heapEntry) bool {
	if a.deadline != b.deadline {
		return a.deadline < b.deadline
	}
	return a.seq < b.seq
}

func (h *Heap) push(e heapEntry) {
	h.entries = append(h.entries, e)
	h.up(len(h.entries) - 1)
}

// pop removes the root.
//
// It returns nothing because both callers have already read the root they are
// about to remove: the drain loop needs the entry to decide whether it is live,
// and the loop that lifts dead entries off the root needs only to know that it
// is not.
func (h *Heap) pop() {
	last := len(h.entries) - 1
	h.entries[0] = h.entries[last]
	h.entries[last] = heapEntry{}
	h.entries = h.entries[:last]
	if last > 0 {
		h.down(0)
	}
}

func (h *Heap) heapify() {
	for i := len(h.entries)/2 - 1; i >= 0; i-- {
		h.down(i)
	}
}

func (h *Heap) up(i int) {
	for i > 0 {
		parent := (i - 1) / 2
		if !before(h.entries[i], h.entries[parent]) {
			return
		}
		h.entries[i], h.entries[parent] = h.entries[parent], h.entries[i]
		i = parent
	}
}

func (h *Heap) down(i int) {
	n := len(h.entries)
	for {
		left := 2*i + 1
		if left >= n {
			return
		}
		smallest := left
		if right := left + 1; right < n && before(h.entries[right], h.entries[left]) {
			smallest = right
		}
		if !before(h.entries[smallest], h.entries[i]) {
			return
		}
		h.entries[i], h.entries[smallest] = h.entries[smallest], h.entries[i]
		i = smallest
	}
}
