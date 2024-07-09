// Package retry attempts an operation again when the error says it is safe to.
//
// Safe is a narrow word here, and the narrowness is the package. Two questions
// are asked of every failure and both must answer yes.
//
// # Is the error retryable
//
// [iqkvs.IsRetryable] answers it, and it is true only for an [iqkvs.OpError]
// whose retry class is immediate or backoff and whose Ambiguous flag is clear.
// A write that reached the backend and whose response did not come back is
// ambiguous, and the error and retry model records the decision this package is held to: such a
// write is never retried automatically. Retrying it would turn a network hiccup
// into a second increment, a second append, a second charge.
//
// An error that carries no classification at all is not retryable either.
// Nothing above a driver can tell whether an unclassified failure reached the
// backend, and false is the direction that cannot corrupt anything.
//
// # Is the operation safe to repeat
//
// The error model cannot answer this one, because idempotency is a property of
// the operation rather than of the failure. the wrapper contract licenses a retry for
// idempotent operations only, so this package keeps a list:
//
//   - Reads repeat freely: Get, Exists, GetMany, Scan, Len, Bytes, Expiration
//     and Ping.
//   - Writes that reach the same state when repeated are retried: Set, Delete,
//     SetMany, DeleteMany, Touch and Persist. The caveat is real and cannot be
//     checked from here: they reach the same state provided nobody else wrote
//     to the same key in between. A program where two writers race on one key
//     and the later value matters should not use this wrapper for that key.
//   - Everything else is refused, and the failure is returned as it arrived:
//     Create, Replace, CompareAndSwap, CompareAndDelete, Increment, Swap,
//     GetAndTouch and Txn. Each of them either applies an effect twice or
//     reports a different answer the second time. Create is the clearest: on a
//     failure that certainly did not reach the backend a retry is harmless and
//     returns created true, but the same call whose reply was lost is ambiguous,
//     and a retry there returns created false for a key this caller did create,
//     which is a wrong answer rather than a duplicated effect.
//
// A caller who knows their own writes are idempotent in a stronger sense than
// this cannot widen the list. Doing so would mean this package deciding, on a
// caller's word, something the error and retry model decided for the repository.
//
// # What bounds it
//
// Three things, and a caller can tighten all of them. An attempt bound, so one
// call cannot retry for ever. A budget, so that a fleet of callers cannot turn
// an unwell backend into a retry storm: the budget is over the wrapper rather
// than over a call, and when it is spent the wrapper stops retrying until it
// refills. And the caller's context, which bounds every wait and every attempt,
// because a retry that outlives the caller's deadline is a retry nobody is
// waiting for.
//
// # Partial batches
//
// A batch that fails partway carries an [iqkvs.BatchError] naming the indexes
// that failed. Retrying the whole batch repeats the items that succeeded, and
// retrying only the failed ones needs a call this interface does not have. So a
// partial batch is handed back unretried, with the indexes intact, and the
// caller decides.
//
// # This is the only retry in the stack
//
// Native-client retries can multiply wrapper attempts. Callers must verify
// the underlying retry policy before wrapping a client, especially when that
// client was constructed elsewhere.
package retry
