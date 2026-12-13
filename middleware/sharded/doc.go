// Package sharded spreads keys over several independent backends by consistent
// hashing.
//
// It is not a cluster. The members do not know about each other, nothing is
// replicated, and a member that stops answering takes its share of the key
// space with it. That is the whole of what section 25 promises, and every
// consequence below follows from it rather than from an implementation detail.
//
// # Keys partition, which is why most of the contract survives
//
// A key belongs to exactly one member, so every single-key operation runs
// entirely on that member at that member's own strength. Conditional writes,
// versions, compare-and-swap, counters and swap are all forwarded intact, where
// the failover wrapper has to drop every one of them: there, a call can reach
// either of two stores, and here a key has one home.
//
// The ring is fixed at construction. There is no method that adds or removes a
// member, because changing the count moves keys, and a router that moved keys
// while it was running would lose the ones that were already written. A caller
// who needs a different count builds a second store and migrates through the
// mirror wrapper, which is the shape that exists for exactly that.
//
// The ring is this package's own and not the caller's, for the same reason: a
// ring a caller supplies is a ring a caller changes. The placement function is
// named in the descriptor's notes so that two stores built by different
// versions of this package can be compared without reading the source.
//
// # An indivisible batch is refused rather than split
//
// [iqkvs.CapAtomicBatch] survives, and only within a shard, as it survives only
// within a hash slot on a Redis cluster. [Store.AtomicSetMany] and
// [Store.AtomicDeleteMany] group their keys and refuse with a [CrossShardError]
// when the grouping comes to more than one member.
//
// Two batches that are each indivisible are not one batch that is. The grouping
// code for [Store.SetMany], which has no such rule, sits a few lines above the
// refusal in the same file, and the temptation to reuse it is the reason this
// paragraph exists. A caller who meant the batch to be indivisible places the
// keys on one member; a caller who did not means SetMany.
//
// The descriptor says [iqkvs.MultiKeyScoped] with the shard as the scope, which
// is the field's purpose.
//
// # What is dropped, and what is merely weakened
//
// Dropped outright, in [Dropped]:
//
//   - Transactions. [iqkvs.Txn] lets fn discover keys as it runs, so a router
//     cannot know the key set when the transaction begins and cannot refuse a
//     cross-shard one there. Forwarding it would advertise an indivisibility
//     this shape has no way to deliver.
//   - Consistent and ordered enumeration, and snapshots. N snapshots taken at N
//     moments are not one snapshot, and N cursors are not one cursor, so
//     [iqkvs.CapConsistentScan], [iqkvs.CapOrderedScan] and
//     [iqkvs.CapSnapshot] go, along with ScanDescriptor.Snapshot and
//     ScanDescriptor.Resumable. An enumeration therefore refuses a range and
//     a reverse walk, which need an order across the members, a consistent
//     walk, and a cursor, which belongs to the store that produced it and is
//     not a position in N members. Each is refused with
//     [iqkvs.ErrUnsupported] before any member sees it, through Scan, Keys
//     and NewIterator alike. Ahead of the refusal the router reports a
//     closed router as [iqkvs.ErrClosed], as it does for every operation it
//     offers, then a nil context as [iqkvs.ErrInvalidArgument] and a
//     cancelled one as the context's own error, which is the order in which
//     the memory engines at their default report the two contexts, and then
//     malformed options as [iqkvs.ErrInvalidArgument].
//   - Images. [iqkvs.CapImage] goes: an image of one member restored into a
//     different member count places every key somewhere else.
//   - Exact counts. [iqkvs.CapExactLen] and [iqkvs.CapExactBytes] go, because
//     the sum is over N moments. A caller who wanted to sum lengths but not
//     bytes cannot say so in this model, since one field carries both.
//
// Kept and weakened to [iqkvs.EmulatedWeak]: enumeration, watching, counting,
// clearing, flushing and prefix deletion. Each is a fan-out, so each is several
// answers from several moments. [Store.Len] and [Store.Bytes] sum; a member
// that cannot answer makes the whole call fail rather than return a total that
// is wrong by an unknown amount. [Store.Clear] and [Store.Flush] report a
// partial failure as an [iqkvs.BatchError] naming the members that refused.
// [Store.Watch] merges the members' feeds and refuses a resume from a version,
// because a version belongs to the member that minted it. Ahead of that
// refusal, and of the merge, it reports a nil context as
// [iqkvs.ErrInvalidArgument] and then a context that has already ended as the
// context's own error.
//
// [Store.SetMany] and [Store.DeleteMany] send each member its part of the
// batch, and report a failure as an [iqkvs.BatchError] whose Indexes are
// positions in the batch the caller gave. It is Partial if any item was
// applied, on any member, and ambiguous if any member's failure was.
//
// # Ordering
//
// The descriptor says [iqkvs.Unordered] even where every member is
// [iqkvs.Bytewise], because a merge of ordered sequences is not ordered unless
// something merges them, and merging them means holding one entry from every
// member. This package enumerates the members in turn instead, which costs
// nothing and is honest about the result.
//
// # Ownership
//
// [New] borrows: the members are the caller's, and [Store.Close] leaves every
// one of them open. [Open] owns: it builds each member from a connection string
// and [Store.Close] closes all of them, joining what they refused so that
// [errors.Is] reaches each failure rather than only the first.
//
// Which constructor ran decides it, and no option can. That is section 2 item
// 7, which gives ownership to Open and borrowing to New and prohibits an
// OwnClient flag in as many words.
//
// A member that fails to open is reported by its position in the caller's
// list, wrapping its own error, which [errors.Is] and [errors.As] reach. Given
// no member, a nil member or one store twice, [New] panics, as a constructor
// here does on a programming error, and [Open] returns the refusal as an error.
// Whatever Open fails on, it closes the members it built first.
//
// # Statistics
//
// [Store.Stats] reports this wrapper's own traffic, counted at its own seam,
// with [iqkvs.Stats.ReadAccounting] set. It is not a sum of the members'
// counters: those are the whole of each backend's traffic and those backends
// are not this store's alone. Entries stays at zero, which the field documents
// as unknown rather than none.
package sharded
