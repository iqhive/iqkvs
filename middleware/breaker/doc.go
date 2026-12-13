// Package breaker stops calling a backend that is failing.
//
// A store wrapped in a breaker is in one of three states. Closed is ordinary:
// calls go through and failures are counted. Open refuses, for a cooldown and
// without making it, every call that would reach the store underneath, except
// [Store.Close] and [Store.Stats], which go through in every state. Half-open
// lets one call through as a probe, to find out whether the backend has
// recovered, refuses the calls Open refuses while the probe is in flight, and
// closes or reopens on the probe's answer. [Store.Scan], [Store.Keys],
// [Store.Watch], [Store.NewIterator] and a batch with nothing in it, called
// while no probe is in flight, go through too, and are never the probe. Many
// stores create an iterator, or answer an empty batch, without asking the
// backend anything, so their answer to either says nothing about whether the
// backend has recovered. A probe that fails with a nil context, or with one
// that had ended, is no answer: the breaker stays half-open, and another call
// is let through as the probe in its place.
//
// Scan, Keys and Watch are refused or let through when they are called, not
// when the sequence they return is ranged: a sequence returned before the
// breaker opened, or before a probe was let through, is not refused when it is
// ranged, and one that was refused stays refused. The iterator NewIterator
// returns is the store underneath's: advancing it is neither refused nor
// counted, whatever the breaker's state by then.
//
// A call the breaker refuses, while it is open or while a probe is in flight,
// is answered with [iqkvs.ErrUnavailable], worth retrying after a backoff,
// unless it was made with a nil context, after [Store.Close], or with a
// context that had ended. Those are reported ahead of the refusal, in that
// order, as [iqkvs.ErrInvalidArgument], [iqkvs.ErrClosed] and the context's own
// error, which is the order the memory engines report them in at their
// default. Only the breaker's own Close is seen: a store underneath closed some
// other way is not.
//
// # What counts as a failure
//
// This is the part with the trap in it, and the obvious input is the wrong one.
//
// [iqkvs.IsRetryable] answers a different question and answers false for every
// error that is not an [iqkvs.OpError]. A breaker built on it would count none
// of the unclassified failures, none of the ambiguous ones and none of the
// plain errors a driver did not recognise, so it would never open against
// precisely the backend that is failing in a way nobody anticipated.
//
// So a breaker counts by [iqkvs.ErrorKind], and it decides rather than
// inherits:
//
//   - An error carrying no classification is read through its sentinel instead,
//     because a validation failure arrives as [iqkvs.ErrInvalidArgument] with
//     no OpError around it. A breaker that read only the OpError would count a
//     caller's own invalid expiry as evidence about the backend, and did:
//     running the conformance suite over this wrapper opened it, because the
//     suite makes a handful of deliberately invalid calls and five of them were
//     enough.
//   - What is left after both is [iqkvs.KindUnknown], and unknown counts. A
//     failure nothing in this library recognised is the failure a breaker is
//     for.
//   - [iqkvs.KindNotAvailable], [iqkvs.KindTimeout], [iqkvs.KindCapacity] and
//     [iqkvs.KindInternal] count. Each of them is the backend rather than the
//     request.
//   - [iqkvs.KindInvalid], [iqkvs.KindUnsupported], [iqkvs.KindConflict],
//     [iqkvs.KindCorrupt] and [iqkvs.KindClosed] do not. A rejected key is a
//     caller's mistake, a failed condition is an ordinary outcome, and a value
//     that failed an integrity check says nothing about whether the backend is
//     answering.
//   - A failed call whose own context had ended when it returned, or that was
//     made with a nil context, does not count, whatever error it returned. A
//     caller who cancels, or who set a deadline the backend was never going to
//     meet, has told this wrapper about their own program and not about the
//     backend. Nor does such a failure count for the backend: a half-open probe
//     that fails this way leaves the breaker half-open, and another call
//     probes. A probe that succeeds closes the breaker whatever its context
//     says, because the store underneath answered it.
//   - An error the caller's own function returned does not count. [Store.View]
//     and [Store.Txn] hand a function to the store, and what that function
//     returns is about the caller's program. View shows its function a value,
//     so the store answered and the call counts for the backend. A Txn
//     function's error counts as a failure only where an operation inside the
//     transaction had failed in a way that counts, because the function is then
//     most likely passing that on.
//
// Ambiguity changes none of that. A write that may have been applied and whose
// response never came back is evidence about the backend, and the kind the
// driver attached to it is what decides.
//
// # It runs nothing
//
// A breaker that reopened on a timer would be a goroutine the caller did not
// ask for. This one decides its state on the next call: an open breaker with an
// expired cooldown becomes half-open when somebody calls it, and not before.
// Nothing here starts a goroutine, and a store that is never called costs
// nothing at all.
//
// # What it does to the descriptor
//
// A note, and nothing else. An open breaker changes whether the store answers,
// not what the answer means when it comes, and that is already what the error
// says: [iqkvs.KindNotAvailable] with [iqkvs.RetryBackoff]. Retention,
// consistency and durability are untouched, because none of them is different
// while a breaker is open.
package breaker
