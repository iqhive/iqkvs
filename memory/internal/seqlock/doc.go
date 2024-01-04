// Package seqlock implements the sequence-lock table: B-E in the
// design's register, and the one candidate whose reads take no lock.
//
// Each shard is an open-addressed slot array with a sequence counter beside it.
// A writer takes the shard's mutex, makes the counter odd, changes the data and
// makes the counter even again. A reader reads the counter, reads the data,
// reads the counter again, and keeps what it read only if the counter was even
// the first time and unchanged the second. The bet is that a read becomes a
// handful of plain loads and a comparison rather than a read-modify-write on a
// shared cache line, so that readers stop interfering with one another as the
// core count rises.
//
// # What a reader may do with what it has read
//
// The tearing rule is the whole difficulty. An unconfirmed read may have
// observed one field from before a write and another from after it, so nothing
// it produced may be acted on until the second counter read agrees. This
// implementation obeys that by construction: [Table.Get] copies a pointer and
// two integers into locals, compares the counter, and only then dereferences
// the pointer and builds the record it returns. No branch between the two
// counter reads depends on the data other than the key comparison, which is
// safe for the reason the next section gives, and nothing is returned, cached
// or counted before the comparison succeeds.
//
// Go softens one part of the classical rule. In C a reader may observe a
// half-written pointer and following it is undefined, which is why the textbook
// version forbids dereferencing anything before confirmation. Here every field
// a reader touches is loaded with sync/atomic, so no individual field is ever
// torn: a value pointer is either the old one or the new one, and both lead to
// a string that no one will ever modify. What can still be wrong is the
// combination, for example a value from one write paired with the revision of
// the next, and that is exactly what the counter exists to reject. The stricter
// discipline is kept anyway, because a later edit that adds a field would
// otherwise turn a safe habit into a bug.
//
// # Why the data has to be atomic, and what that costs
//
// A sequence lock assumes the data may be read while it is being written and
// that the counter sorts out the mess afterwards. Go's memory model gives that
// assumption no meaning. A plain load racing a plain store is a data race, a
// program containing one has no defined behaviour at all, and the race detector
// reports it however carefully the result is discarded. The only loads Go
// defines in the presence of a concurrent store are the sync/atomic ones.
//
// So the data must sit behind atomics, and the widest atomic Go offers is one
// word. A record is a string, a revision and an expiry, which is four words,
// and the key is two more. That forces the layout this package uses: the key is
// written once before the slot is published and never changed, the revision and
// the expiry are inline atomic words, and the value is an atomic pointer to an
// immutable string. Three atomic stores replace one map assignment, and every
// value stored costs one sixteen-byte allocation for the string header the
// pointer leads to.
//
// This is worth stating plainly, because it bounds what the design can win. The
// same layout with the whole record behind a single atomic pointer would need
// no counter at all: one word cannot tear, so there would be nothing for a
// reader to reject, and a write would be one store rather than three. The
// sequence counter earns its place here only because the record is kept in
// pieces, and it is kept in pieces so that a change to a revision or an expiry
// does not allocate and so that a reader can reject an expired entry without
// touching the value's memory at all. If the bake-off finds that the counter's
// two extra loads on the read path cost more than those two savings return,
// then the honest conclusion is that Go has no room for a sequence lock in this
// role, and this package is how that conclusion gets measured rather than
// argued.
//
// # Which operations carry the ordering
//
// Go names no acquire or release fence, so all of the ordering comes from
// sync/atomic, whose operations behave as sequentially consistent atomics that
// participate in the happens-before relation. Four places rely on it.
//
// The counter itself: a writer's two increments bracket its data stores, and a
// reader's two loads bracket its data loads. Because all six are sequentially
// consistent, neither the compiler nor the processor may move a data store out
// of the window or a data load out of the bracket, so a reader whose two loads
// return the same even value cannot have observed a store from inside any
// window.
//
// Slot publication: a slot's key is a plain string, written before the slot's
// hash is atomically stored and never written again while that array is live.
// A reader reads the key only after loading a non-zero hash, so the atomic pair
// supplies the happens-before edge and there is no race even on the attempts
// that are later thrown away. This is what lets the key stay a plain field and
// keeps a whole word of state per slot out of the layout.
//
// Array replacement: a rebuild fills a new array that no reader can see, then
// stores it into the shard's atomic table pointer, and never writes to the old
// array again. A reader that loaded the old pointer therefore reads memory that
// is frozen, and it will fail its counter check and retry in any case.
//
// The counters: entry and byte totals are atomic integers rather than data
// guarded by the sequence counter, because [Table.Len] and [Table.Bytes] are
// summaries rather than reads of an entry, and holding them inside the window
// would make every read of a total retry.
//
// # What this design gives up
//
// A read is not wait-free. A reader that meets an open window or a completed
// write retries, and after four attempts it stops spinning and takes the
// shard's read lock instead, which guarantees progress but puts back the shared
// write the design exists to avoid. That fallback is a read lock rather than
// the writer's mutex on purpose, so that a shard under a writer heavy enough to
// defeat the counter degrades to exactly what the striped table does on every
// read rather than to something worse. How often it happens is counted rather
// than assumed: see [Table.Retries] and [Table.Fallbacks].
//
// A write costs more. Three atomic stores and two counter increments replace
// one map assignment, and each stored value allocates exactly one object, the
// sixteen-byte string header the slot's value pointer leads to.
// TestAWriteAllocatesOneObject holds that number, and TestAReadAllocatesNothing
// holds the other half of the bargain. This table expects to lose the
// write-heavy comparison and to win only where reads dominate.
//
// The collector traces three pointers per entry against the striped map's two,
// because the value's atomic pointer is an indirection the map does not have.
// The number is counted from the structure by TestGCPointersPerEntry rather
// than asserted.
//
// Deletion leaves a tombstone that keeps its key string alive, because the
// probe runs passing through the slot need the key to stay where it is. Only a
// rebuild drops one, so how long a dead key stays resident is decided entirely
// by what can reach a rebuild, and growth alone cannot: growth is reached only
// by a write that needs a slot the shard does not already have, so a shard that
// fills, expires and then stops taking new keys would hold every key string it
// ever had for the life of the process while reporting a length of zero. A
// deletion and a sweep therefore rebuild a shard as well, once its dead slots
// have caught up with its live entries and there are more than a handful of
// them. The bound is a proportion rather than a period: a shard holds at most
// as many dead keys as live ones, or eight of them, whichever is the larger. A
// sweep takes its entries together, so a shard whose entries have all expired
// is rebuilt down to the smallest array and gives every key string back; a
// shard emptied one deletion at a time stops at the floor of eight and keeps
// the last few of them until it is used again. The reported byte total still
// understates what is resident, by exactly those tombstones' keys, and that
// understatement is bounded by the same rule.
//
// What this costs is on the write path rather than the read path. A deletion is
// amortised rather than constant: it occasionally pays for a rebuild of its
// shard, and a shard falling from full to empty pays for several, each on an
// array half the size of the one before. That sums to a constant number of
// slots copied per deletion, and it is the price of the bound.
//
// Range walks under the shard's read lock rather than optimistically,
// because an optimistic walk would have to start again whenever any key in the
// shard changed, and the probability of that grows with the size of the shard.
// It is therefore no more consistent than the striped map's: one shard at a
// time, and not one instant. There is no snapshot, and keys come out unordered.
package seqlock
