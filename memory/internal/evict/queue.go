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
func squeeze[T any](q []T, head int, id func(T) uint64, live func(uint64) bool) ([]T, int) {
	seen := make(map[uint64]struct{}, len(q)-head)
	kept := 0
	for i := head; i < len(q); i++ {
		v := id(q[i])
		if !live(v) {
			continue
		}
		if _, dup := seen[v]; dup {
			// A queue can hold an identifier more than once, because an entry
			// that is removed and written again is appended a second time.
			// Eviction only ever reaches the first copy, so every later one is
			// as dead as a removed entry and is dropped here for the same
			// reason: keeping it would change which entry eviction chooses.
			continue
		}
		seen[v] = struct{}{}
		q[kept] = q[i]
		kept++
	}
	return q[:kept], 0
}
