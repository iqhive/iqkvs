// Package cowrcu implements the recycling copy-on-write table: RM-H in the
// design's register, and the reason criterion 9 exists.
//
// It is RM-B with the garbage collector taken out of the publication loop. The
// structure is the same: a fixed set of shards, each holding an immutable map
// that a write rebuilds to one side and publishes atomically. The difference is
// what happens to the map the publication displaced. RM-B drops it and lets the
// collector deal with it, so every write leaves a whole shard's worth of buckets
// behind. Here each shard owns a reclamation ring of three generations from
// internal/rcu, a write rebuilds the oldest generation the ring can prove no
// reader can still reach, and the superseded generation goes back to the ring
// rather than to the heap. Once a shard has published three times it allocates
// nothing per publication at all, which TestAPublicationAllocatesNothing
// measures directly rather than asserting.
//
// # What it gives up
//
// Writers can now wait for readers, which under RM-B they never do. A shard has
// three generations: one published, and two that a reader may still be walking.
// A writer that finds all three spoken for yields a bounded number of times,
// and it does so holding the shard's writer lock, so a stalled reader stalls
// every writer of that shard rather than only itself. One pinned generation is
// always absorbed: the writer alternates between the two slots it still owns
// and never waits. It takes two generations pinned at once, by two readers that
// started at different times, to stall anybody.
//
// A writer that is still refused after those yields allocates a generation and
// carries on, so the wait is bounded and nothing here deadlocks. That is a fix
// rather than a property of the original design. This engine used to wait for a
// free slot indefinitely, and two goroutines each writing from inside a Range
// callback pinned two generations, took the third, and then waited on each
// other for ever: one blocked on the shard lock, the other spinning for a guard
// its own blocked partner was holding, which the runtime's deadlock detector
// cannot see. The price of the fix is that a shard whose readers hold
// generations for a long time ends up with more than three of them, permanently
// and per shard, and that is memory RM-B would have given back to the
// collector. [Table.GenerationsAllocated] is where it is reported.
//
// The rebuild is a clear and a copy where RM-B's is a runtime map clone, so the
// write path does one insertion per live entry rather than a bulk copy of the
// table. Recycling makes the write path allocate nothing; it does not make it
// cheaper in instructions, and it is very likely dearer.
//
// A snapshot is no longer free. Under RM-B a snapshot is a collected set of
// pointers to generations the collector will keep alive for exactly as long as
// they are needed. Here a generation is kept alive by a ring slot that a writer
// wants back, so a snapshot that pinned slots would stop that shard's writers
// for as long as the caller held it, which is unbounded. [Table.Snapshot]
// therefore copies each shard's map out of the ring, and costs one allocation
// and one insertion per live entry. This is the sharpest trade in the design: it
// moves the copy from the write path, where RM-B pays it, onto the snapshot,
// and a workload that snapshots often will hate it.
//
// Recycled maps never shrink, because Go's clear retains a map's tables and
// releases none of them. A shard that once held a million entries keeps three
// maps sized for a million entries for the life of the table, and four or more
// if its readers ever starved its ring, where RM-B's generations would have
// been collected. Recycling trades peak memory for garbage, which is the same
// trade every pool makes.
//
// # What a reader is promised
//
// A record read out of this table stays valid for as long as the caller keeps
// it, exactly as under RM-B. The ring recycles the storage of the map, and
// nothing else: the key and value strings a record holds are immutable and were
// allocated by whoever wrote them, so clearing and refilling the map that once
// referenced them cannot touch them. The guard therefore covers only the
// lookup, and Get releases it before it returns.
//
// A write is visible to every read that starts after it, because publication is
// an atomic store of the ring's token and acquisition is an atomic load of that
// same token. Range holds a guard across one shard at a time, so it walks a
// generation that cannot change underneath it, and it cannot miss a key that
// was present throughout, for the same reason RM-B's cannot. It walks shard by
// shard, so like RM-B it is not one instant across shards, and it reports that
// through RangeIsConsistent. A caller that blocks inside the Range callback
// holds a generation pinned while it blocks, which is the writer coupling
// described above seen from the caller's side. A caller that writes from inside
// the callback is holding a generation while asking for one, and it gets one:
// what that may cost is a generation's worth of storage, never progress.
//
// # An optimisation deliberately not taken
//
// The generation a writer reserves is usually the one published two writes ago,
// and it therefore differs from the current one by exactly the changes those
// two writes made. A table that logged its recent changes could turn the
// rebuild from a copy of every live entry into a replay of two of them, which
// would make the write path O(1) rather than O(shard). It is left out on
// purpose. criterion 9 asks what recycling costs and saves, and an engine
// that also replaced the rebuild would differ from RM-B in two ways at once, so
// no column in the bake-off could be attributed to either. It is a candidate of
// its own, not a detail of this one.
//
// # Why a reader never sees a generation being rebuilt
//
// The argument is internal/rcu's, and this package only has to not undermine
// it. A writer mutates a payload only between reserving its slot and publishing
// it. A slot can be reserved only from a state word of zero, which means it has
// been retired and no guard holds it, and a reader announces itself before it
// touches a payload and rechecks the published token afterwards, so a reader
// that reaches a payload held a guard on it throughout. Every field of a
// generation is written before the publishing store and read after the
// acquiring load of the same atomic word, so the race detector sees the edge as
// well.
//
// The ring's known accounting weakness costs this table nothing but the
// occasional stall. A reader that is descheduled between reading the published
// token and announcing itself can have its guard counted against a slot the
// writer has since re-reserved, so a reservation can be refused when in truth
// nothing is held. The reader then fails its recheck and touches no payload.
// Safety does not depend on the count being tight; only the writer's chance of
// finding a free slot on the first attempt does.
package cowrcu
