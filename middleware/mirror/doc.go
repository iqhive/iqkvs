// Package mirror writes to two stores and reads from one.
//
// It is the shape a migration has. The primary is the store being migrated to
// and the one reads are served from; the secondary is the store being migrated
// from and the one a read falls back to. Every write goes to both, so the
// primary fills as the application runs, and [Store.Fallbacks] falls to zero as
// it does.
//
// # A mirror can offer no operation whose result depends on the state it is
// # writing over
//
// That one sentence is the whole of [Dropped]. A create is conditional on a
// key's absence, which is a different fact in each store, and one that succeeds
// on the primary while failing on the secondary leaves a pair no retry repairs.
// A version minted by one member is not one the other will accept, and a mirror
// cannot mint one of its own. An increment applied twice is not an increment
// applied once, and a mirror applies every write twice.
//
// So [iqkvs.CapConditional], [iqkvs.CapVersion], [iqkvs.CapValueCAS],
// [iqkvs.CapCounter] and [iqkvs.CapSwap] go, and so do
// [iqkvs.CapAtomicBatch] and [iqkvs.CapTxn]: two indivisible batches are not
// one indivisible batch, and a transaction run against two stores is two
// transactions of which one can commit while the other does not.
//
// [iqkvs.CapExactLen] and [iqkvs.CapExactBytes] go because the two members can
// differ by exactly the writes that failed on one of them, and
// [iqkvs.CapSnapshot] and [iqkvs.CapImage] go because a view of one member is a
// view of neither pair.
//
// What survives is what does not depend on the state being written over: plain
// reads and writes, expiry, the batch that is not indivisible, enumeration,
// watching, counting, clearing and prefix deletion.
//
// # The half-completed write, which is the normal case
//
// A write that succeeds on one member and fails on the other is this shape's
// normal case rather than its exception, and [Store] classifies it rather than
// merely reporting it. The error a caller gets carries the failing member's own
// kind, retry advice and ambiguity, so [iqkvs.IsAmbiguous] reports true
// wherever the failing write may have committed and [iqkvs.IsRetryable] reports
// false for it. Where both fail, the error holds both failures and is ambiguous
// if either of them is.
//
// # Which member is acknowledged
//
// [Acknowledgement] is a named type with named values because it is this
// shape's design decision rather than a detail of it.
//
//   - [AckBoth], the default, returns only once both members have accepted the
//     write. The durability is the weaker member's and the availability is the
//     less available member's.
//   - [AckPrimary] returns once the primary has accepted it. The secondary is
//     still written, in the same call, and its failures are counted by
//     [Store.SecondaryFailures] rather than returned. The durability is the
//     primary's and the secondary lags by exactly those writes.
//
// [Store.Ping] reports either member's failure under both policies, because a
// member that does not answer is one the pair is not writing to, and
// [Store.SecondaryFailures] does not count it.
//
// The descriptor states which one is in force, so a reader of a descriptor does
// not have to infer it from behaviour.
//
// # Consistency is at most eventual
//
// The two writes are not simultaneous, and a read served by the secondary may
// precede the primary's write, so nothing stronger than [iqkvs.Eventual] is
// true of the pair even when both members are linearizable.
//
// The cap lowers and never raises. If either member declares no consistency,
// and a store that publishes no descriptor declares none, the pair publishes
// [iqkvs.ConsistencyUnknown], because nothing was promised to cap.
//
// # What the whole-store operations mean
//
// Enumerating, counting and watching are the primary's alone. The members hold
// the same keys once the migration is done, so a sum would report a store twice
// the size of the one a caller can see, and a merged watch would report every
// change twice. A change made to the secondary by something other than this
// store is not enumerated and not reported, which is what it means for the
// secondary to be a destination for writes rather than a second source of
// contents.
//
// Four things an enumeration may ask for are judged by the pair's descriptor
// before the primary sees them, even where the primary alone would answer
// them: a range and a reverse walk are answered only where both members
// enumerate in order and publish the same ordering, a consistent scan only
// where both offer one, and a cursor only where both resume enumerations;
// otherwise each is refused with [iqkvs.ErrUnsupported]. So the pair never
// answers one of the four where its descriptor says it does not offer it. The
// descriptor is the two members' intersection, and over two members that each
// have an order, and not the same one, the intersection keeps no ordered scan,
// so the pair publishes none. Whether two that both publish [iqkvs.CustomOrder]
// share one is [iqkvs.IntersectDescriptors]'s judgement, which the pair keeps:
// a descriptor cannot say which custom order it means. A cursor the pair does
// take goes to the primary, whose enumeration the pair's is, so it must be one
// the primary produced; the pair hands out none of its own.
//
// A refusal reaches no member, so the pair answers in the primary's place,
// and reports ahead of it what the primary might have said first: a closed
// pair as [iqkvs.ErrClosed], as it is for every operation the pair offers,
// then a nil context as [iqkvs.ErrInvalidArgument] and a cancelled one as the
// context's own error, which is the order in which the memory engines at
// their default report the two contexts. Only then are malformed options
// reported as [iqkvs.ErrInvalidArgument], and the walk refused as
// [iqkvs.ErrUnsupported]. An enumeration the pair passes on is answered by
// the primary, which says for itself whether its context is nil or done.
//
// Clearing, flushing and prefix deletion go to both, because each of them is a
// write.
//
// # Ownership
//
// [New] borrows both members and [Store.Close] leaves both open. [Open] builds
// both from connection strings, owns them, and closes both, joining what they
// refused. Which constructor ran decides it and no option can, which is section
// 2 item 7.
//
// Given no primary, no secondary or one store as both, [New] panics, as a
// constructor here does on a programming error, and [Open] returns the
// refusal as an error. Whatever Open fails on, it closes what it built first.
package mirror
