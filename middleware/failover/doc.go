// Package failover sends calls to a second store when the first stops
// answering.
//
// A primary and a secondary, health-driven switch-over and recovery by ping.
// Reads fall back. Writes fail over only where the error model permits, which
// is the part this package exists to get right.
//
// # It is a switch, not a replica
//
// Nothing here writes to both stores. A write goes to whichever store is
// current, so the two diverge from the moment the first switch-over happens,
// and a value written to the primary is simply not in the secondary. That is
// the shape section 25 describes, and every consequence below follows from
// it rather than from an implementation detail.
//
// A caller who wants both stores written is looking for the mirror wrapper. A
// caller who wants the two to be one store is looking at a backend that
// replicates, not at a wrapper.
//
// # A write that may have been applied is never reissued
//
// the error and retry model is accepted, and this is the same rule seen from a different
// destination. A write which may have been applied to the primary and is then
// reissued against the secondary has been applied twice in the only sense a
// caller cares about, and the record forbids that as firmly as it forbids the
// retry.
//
// So: a write that failed in a way which says it certainly did not reach the
// backend is reissued against the other store. A write whose failure is
// ambiguous is returned to the caller, unreissued, and the store still switches
// over, because the failure was still evidence that the backend is unwell.
//
// An error returned by the function given to [Store.View] is about the value it
// was shown, so it comes back as it was returned and moves the pair nowhere.
//
// # What the descriptor says, and why it is not the intersection
//
// [iqkvs.IntersectDescriptors] computes the floor, and it is necessary and not
// sufficient. That function answers what is true of both stores. What weakens a
// failover is not a difference between the backends but the fact that the
// caller can be moved between them without being told: two identical Redis
// instances intersect to the consistency of one Redis instance, and a failover
// between them is not that, because a value written to the primary and read
// from the secondary after a switch is not there at all.
//
// So this wrapper weakens further on its own account:
//
//   - Consistency is no stronger than [iqkvs.Eventual]. A read may observe a
//     value older than the last write, or no value where there was one.
//   - Retention is [iqkvs.MayEvict], in the sense that matters to a caller:
//     data can leave their view with nothing having evicted it.
//   - Durability is the weaker store's, which the intersection already gives.
//   - Order is published only where both stores publish the same ordering,
//     which the intersection already gives: two stores that each have an order,
//     and not the same one, have none as a pair, and the intersection keeps no
//     ordered scan from them. Whether two that both publish [iqkvs.CustomOrder]
//     share one is [iqkvs.IntersectDescriptors]'s judgement, which the pair
//     keeps: a descriptor cannot say which custom order it means.
//   - A resumable enumeration is never published, even where both stores
//     offer one: a cursor belongs to the store that produced it, and the
//     caller can be moved to the other store between the two halves of an
//     enumeration.
//
// # What is dropped, and why refusing beats guessing
//
// Some operations have no meaning across a switch, and this wrapper refuses
// them rather than answering for whichever store happens to be current. The
// precedent is section 25's rule that the namespace wrapper never flushes a
// shared backend.
//
//   - Watching. A subscription established against one store and continued
//     against the other has a gap in it the caller cannot see, so
//     [iqkvs.CapWatch] and its companions go.
//   - Versions and conditional writes. A version token is documented as
//     belonging to one instance of a driver, so a compare-and-swap whose
//     version came from the primary is invalid against the secondary by the
//     model's own definition. A create is conditional on a key's absence, which
//     is a different fact in each store. [iqkvs.CapVersion],
//     [iqkvs.CapValueCAS] and [iqkvs.CapConditional] go.
//   - Counting and clearing the whole store, and flushing it. Each is one
//     store's question asked of two. [iqkvs.CapLen], [iqkvs.CapBytes], their
//     exactness companions, [iqkvs.CapPrefixLen], [iqkvs.CapClear] and
//     [iqkvs.CapFlush] go.
//   - Transactions and images, for the same reason at a larger scale: a
//     transaction that fails over halfway is not a transaction, and an image of
//     one store restored into a pair is an image of neither.
//
// What is kept is what survives a switch with its meaning intact: reads,
// ordinary writes, expiry, counters, batches, enumeration and prefix deletion.
// Each of them may see a different store than the call before it, which is what
// the consistency and the retention say.
//
// Four things an enumeration may ask for are judged by the pair's descriptor,
// and not by whichever store is current, before either store sees them: a
// range, a reverse walk, a consistent scan and a cursor. A range and a reverse
// walk are answered only where both stores enumerate in order and publish the
// same ordering, and a consistent scan only where both offer one; otherwise
// each is refused with [iqkvs.ErrUnsupported]. Over an ordered primary and an
// unordered secondary the descriptor publishes no order, and a range passed to
// the current store would be answered in the primary's order while the primary
// is current and refused, or answered in no order, after a switch-over; over
// two stores ordered differently it would be answered in the other order after
// one.
//
// A cursor is refused with [iqkvs.ErrUnsupported] whatever the two stores are,
// and the descriptor publishes no resumable enumeration. A cursor belongs to
// the store that produced it, and the pair produces none: no portable call
// hands one out, so a cursor a caller holds came from elsewhere, at best from
// one of the two stores directly, and the pair cannot tell which. Passed to
// whichever store is current, a cursor taken from the primary would reach the
// secondary after a switch-over, one between the two halves of the interrupted
// enumeration included, and the secondary would refuse it or, where it can
// resume, read it as a position in its own keys.
//
// A refusal reaches neither store, so the pair answers in the stores' place,
// and reports ahead of it what a store might have said first, in the order in
// which the memory engines at their default say it: a nil context as
// [iqkvs.ErrInvalidArgument], then a closed pair as [iqkvs.ErrClosed], then a
// cancelled context as the context's own error. Only then are malformed
// options reported as [iqkvs.ErrInvalidArgument], and the walk refused as
// [iqkvs.ErrUnsupported]. After Close the pair answers every enumeration that
// way, one it would otherwise pass on included. An enumeration the pair passes
// on is answered by the current store, which says for itself whether its
// context is nil or done.
//
// # Ownership
//
// [Store.Close] closes the pair and leaves both stores open: the caller opened
// them, and may still be using them. After it, every call the pair offers
// answers [iqkvs.ErrClosed].
//
// # It runs nothing
//
// Recovery is decided on a call rather than on a timer. While the secondary is
// current, the first call after [WithRecoveryInterval] has elapsed pings the
// primary, and switches back if it answers. A call made with a nil context, or
// with one that has already ended, does not ping, and leaves the ping to the
// next call. A store that is never called starts nothing and probes nothing.
package failover
