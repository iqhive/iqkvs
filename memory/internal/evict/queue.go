package evict

// The slice-backed policies keep their ordering in an append-only queue and
// leave an entry's place behind when it is removed or promoted, because
// deleting from the middle of a slice is what a linked list is for and a linked
// list is what those policies exist to be cheaper than. The cost of that choice
// is that the queue is not the same length as the set of entries the policy is
// tracking, and something has to reclaim the difference. These helpers are that
// something, shared so that the two policies cannot reclaim by different rules.

// queueSlack is how many identifiers a queue may hold beyond twice the number
// of entries its policy is tracking before the queue is rebuilt.
//
// The slack keeps a nearly empty policy from rebuilding on every removal, and
// the factor of two is what makes rebuilding affordable: a queue that has just
// been rebuilt is as long as the entries it holds, so it has to take at least
// that many further insertions before it is rebuilt again, and the copying
// therefore costs a constant per insertion however long the store runs.
const queueSlack = 16

// crowded reports whether a queue of the given length is carrying enough dead
// identifiers to be worth rebuilding for a policy tracking live of them.
func crowded(length, live int) bool {
	return length > 2*live+queueSlack
}

// queuedID is the identifier of an element in a queue that holds bare
// identifiers, for the policies whose queue elements carry nothing else.
func queuedID(id uint64) uint64 { return id }

// compact drops the first head elements of q when they are at least half of it.
func compact[T any](q []T, head int) ([]T, int) {
	if head == 0 || head*2 < len(q) {
		return q, head
	}
	rest := copy(q, q[head:])
	return q[:rest], 0
}

// squeeze rebuilds q from the elements at or after head, keeping the first copy
// of every identifier that live still reports as present.
//
// Eviction consumes a queue from the front, so a store that keeps filling to
// its bound reclaims its dead identifiers through [compact] and never needs
// this. A store whose entries leave by deletion or by expiry instead never
// consumes the queue at all: its dead identifiers sit in the middle, where
// nothing reaches them, and the queue grows for as long as the store runs while
// Len and Cost report that the policy holds nothing. This is the only thing
// that reclaims those, and it is why the growth is bounded rather than merely
// slow.
//
// tracked is how many entries the policy holds in this queue, and it is what
// keeps the common case off a map. Every entry the policy holds has at least
// one slot at or after head, because a queue only ever gives up a slot by
// dropping the entry that owns it, so the survivors of the first pass can
// never number fewer than tracked. If they number exactly tracked then each
// entry survived once, there is no second copy of anything, and the pass that
// hunts for one would find nothing. That is the ordinary case: a duplicate
// slot exists only for an identifier that was removed and written again before
// its old slot was reclaimed, and this rebuild is the thing that reclaims it.
func squeeze[T any](q []T, head, tracked int, id func(T) uint64, live func(uint64) bool) ([]T, int) {
	kept := 0
	for i := head; i < len(q); i++ {
		if !live(id(q[i])) {
			continue
		}
		q[kept] = q[i]
		kept++
	}
	if kept > tracked {
		kept = dedup(q[:kept], id)
	}
	return q[:kept], 0
}

// dedup drops every copy of an identifier after the first and reports how many
// elements remain.
//
// A queue can hold an identifier more than once, because an entry that is
// removed and written again is appended a second time. Eviction only ever
// reaches the first copy, so every later one is as dead as a removed entry and
// is dropped here for the same reason: keeping it would leave the queue barely
// under the length that made it rebuild, so it would rebuild again within a few
// writes and go on doing so. Keeping a later copy instead of the first would
// change which entry eviction chooses, because eviction reaches the first.
//
// This is the only part of a rebuild that needs a map, and it runs only once
// [squeeze] has established that a duplicate exists. Nothing cheaper is exact:
// the identifiers are the store's to allocate and are opaque here, so they are
// neither dense enough for a bitmap nor ordered in a way a scan could exploit.
// Keeping the map out of the case that has no duplicates is worth roughly forty
// per cent of the write path of a store that deletes and expires around a
// resident set, measured by BenchmarkFIFOChurnAround1000 and its S3-FIFO
// counterpart against the version that built the map every time.
func dedup[T any](q []T, id func(T) uint64) int {
	seen := make(map[uint64]struct{}, len(q))
	kept := 0
	for i := range q {
		v := id(q[i])
		if _, dup := seen[v]; dup {
			continue
		}
		seen[v] = struct{}{}
		q[kept] = q[i]
		kept++
	}
	return kept
}
