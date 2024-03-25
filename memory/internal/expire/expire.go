// Package expire holds expiry reclamation strategies for storage tables.
//
// Reclamation is a memory question, not a correctness one. An entry whose
// deadline has passed is invisible from the instant it passes, because every
// read filters against the clock; a sweeper only decides how long the memory
// behind it is kept. That is why four strategies can coexist behind one
// interface and why the differential test asserts that they agree on which keys
// are live while saying nothing about when each frees them.
//
// The strategies differ in where they put the cost:
//
//   - [Incremental] pays a little on every pass and nothing on a write. It never
//     knows the exact next deadline without walking, so it wakes early.
//   - [Wheel] pays O(1) to file a write and O(1) amortised per level an entry
//     falls through, then a sift logarithmic in the entries already pending on
//     its last hop, at the cost of memory proportional to the wheel whether or
//     not any key expires. The sift is what makes the moment it reports a
//     moment it will act on; without it a caller sleeping until that moment
//     made no progress.
//   - [Heap] knows the exact next deadline at all times, and pays for it with a
//     sift on every write and an occasional compaction.
//   - [Lazy] pays nothing and reclaims nothing. It is the floor the others have
//     to beat.
//
// A sweeper holds keys and deadlines, never values, so nothing here can leak a
// stored value into a log or an error.
//
// Implementations are not safe for concurrent use. The caller serialises access,
// which in the memory package means one sweeper per shard, touched under that
// shard's lock. Putting a mutex inside each strategy would make the bake-off a
// comparison of locking schemes rather than of the structures themselves.
package expire

// Sweeper decides which keys have expired and when to look again.
//
// A deadline is nanoseconds since the Unix epoch, matching engine.Record.Exp.
// Zero means no deadline, as it does there, and zero is the only value that
// means it. Everything else is an instant and is compared as a signed one, so a
// deadline before the epoch is an ordinary deadline: a store's clock is a
// public option that takes any instant, and one set to 1900 writes nothing
// else. See [hasDeadline] for what reading the sign as the sentinel cost.
type Sweeper interface {
	// Record notes that a key gained or changed a deadline.
	//
	// Recording a key that is already known replaces its deadline. A deadline
	// of zero means the key no longer expires, and is therefore exactly
	// [Sweeper.Forget]: the caller should not have to special-case the entry
	// that had its TTL taken away. A negative deadline means the opposite of
	// that and is filed like any other.
	Record(key string, deadline int64)

	// Forget notes that a key was removed or made persistent.
	//
	// Forgetting a key the sweeper does not hold is not an error, because the
	// caller deletes keys without first checking whether they had a deadline.
	Forget(key string)

	// Step reclaims up to budget expired keys and reports the earliest deadline
	// it still holds.
	//
	// The expire callback removes the key from the caller's table and reports
	// whether it really did. It returns false when the key was rewritten or
	// deleted between the sweeper deciding and the table acting, and a sweeper
	// that counted it anyway would report reclamation that never happened.
	//
	// A budget of zero or less does no reclamation at all and only reports
	// next, which is how a caller asks "when should I next wake?" without
	// disturbing anything.
	//
	// next is the earliest deadline the sweeper knows of, or zero when it knows
	// of none, so that a caller can sleep instead of poll. It is never later
	// than a deadline the sweeper holds, since a caller sleeping until next
	// would otherwise sleep through it. It may be earlier, and for two of the
	// strategies routinely is: waking early costs a wasted pass, waking late
	// costs unbounded reclamation lag.
	//
	// It is also a moment the sweeper will act on. A sweeper that named a
	// moment and then deferred the expiry to a later one of its own, a tick
	// boundary say, would leave the caller with nothing to sleep on: the step
	// reclaims nothing, the identical moment comes back, and the loop turns
	// into a spin on the lock the step is taken under.
	Step(now int64, budget int, expire func(key string) bool) (reclaimed int, next int64)

	// Reset returns the sweeper to its empty state, for a table that was
	// cleared.
	Reset()

	// Name identifies the strategy in a descriptor or a benchmark row.
	Name() string
}

// NewAll returns one fresh sweeper of each strategy, in a fixed order.
//
// It is a function rather than a package-level table because a table of
// sweepers would be shared mutable state, and because every caller wants its
// own instances: the bake-off harness and the differential test both run the
// strategies side by side over the same program.
func NewAll() []Sweeper {
	return []Sweeper{
		NewIncremental(),
		NewWheel(WheelConfig{}),
		NewHeap(),
		NewLazy(),
	}
}

// hasDeadline reports whether a value from engine.Record.Exp is a deadline at
// all, rather than the sentinel that means the entry does not expire.
//
// It is one comparison, and it is a function for the reason earlierDeadline is:
// every strategy that reclaims opens Record with this test, and the version of
// it written by hand at each of those sites tests the sign instead. That reads
// the whole of the range before 1970 as "no deadline", which costs nothing on a
// store whose clock reads the present day and everything on one whose clock is
// set before the epoch, where it is the only kind of deadline there is. All
// three strategies that reclaim had it, so on such a store each of them dropped
// every deadline it was ever filed, and a dropped deadline is not a late
// reclamation: it is an entry no pass will ever name.
func hasDeadline(deadline int64) bool { return deadline != 0 }

// earlierDeadline returns the earlier of two deadlines, treating zero as "no
// deadline" rather than as the earliest possible one.
//
// Every strategy needs this and every strategy would otherwise write the same
// three-line if statement in five places, which is where the bug that treats
// zero as earliest eventually gets written.
func earlierDeadline(a, b int64) int64 {
	switch {
	case a == 0:
		return b
	case b == 0:
		return a
	default:
		return min(a, b)
	}
}
