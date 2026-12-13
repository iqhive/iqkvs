// Package loader fills a store from a function when a read misses.
//
// It is the cache-aside pattern with the four mechanisms section 25 names:
// single-flight, a negative cache, stale-while-revalidate and a probabilistic
// early refresh. A caller supplies a [Load] function, and a [Store.Get] that
// misses calls it, writes what it returns into the store underneath, and
// returns it.
//
// # What a Get means now
//
// This is the only thing the wrapper changes, and it changes it a great deal.
// A Get may call the caller's own code, may wait on a load somebody else
// started, may return a value the store no longer considers current, and may
// report a miss without asking the store at all. None of that is visible in a
// capability, because a loader adds none: it makes the store underneath do
// nothing new. The descriptor says so in its notes and its consistency, and
// they are the only places it can be said.
//
// # The context a shared load runs under
//
// A load started by one caller and joined by another runs under a context
// belonging to neither. If it ran under the first caller's, that caller's
// cancellation would kill the second caller's load and that caller's deadline
// would bound the second caller's wait: one cancelled request would cancel ten
// others, invisibly.
//
// So a load runs under a context of this wrapper's own, bounded by
// [WithTimeout] and cancelled by [Store.Close]. Each waiter is released by its
// own context without disturbing the load, and a waiter released that way gets
// its own context's error. Two things follow that a caller should know:
//
//   - The caller's context values do not reach [Load]. A load belongs to no
//     request, so attributing it to the request that happened to start it would
//     be attributing work to a caller who may already have gone.
//   - An error a waiter sees came from a context that was not theirs. A
//     deadline exceeded here is the load's deadline rather than the caller's.
//
// # Failures are not cached, by default
//
// Whether a failed load is remembered is a different question from whether a
// miss is, and the difference is the one that matters. A negative cache for
// misses spares the backend a key nobody has. A negative cache for errors turns
// one backend outage into a self-inflicted one lasting the cache's lifetime:
// the backend recovers and this wrapper goes on refusing.
//
// So a miss is cached for [WithNegativeCache]'s window and a failure is not,
// unless a caller asks for it with [WithFailureCache], having decided that a
// storm of retries costs them more than a delayed recovery. the shared-load context records
// the decision.
//
// # A cached miss is a store that lies
//
// A Get returning found false because a miss was remembered two seconds ago is
// not the answer the backend would give. the error-classification contract's rule that a miss is never
// an *OpError means the caller has nothing to inspect and no way to tell the
// two apart, which makes saying so here part of the work rather than a
// courtesy. A caller who cannot accept that leaves the negative cache off,
// which is the default.
//
// # A write made while a load runs
//
// A load reads its source at one moment and is stored at a later one, and a
// write made in between is the newer of the two. So a load's result is kept
// only if nothing wrote to its key through this wrapper while the load ran: a
// set, a delete, a batch, a transaction, a clear or a change to the key's
// expiry. The same goes for remembering a miss or a failure. The callers
// waiting on that load are still given what it returned, and the next read
// starts again.
//
// A write that arrives while a load's value is being stored waits for that to
// finish. It does not wait for the load function.
//
// The wrapper sees only what goes through it. A write made by another process,
// or to the store underneath directly, can still be replaced by a load that
// began before it, and is then served until the value expires. [WithFresh] is
// what bounds that. A read that joins a load begun before a write may also be
// given the value from before that write, once.
//
// # A load that panics
//
// A panic in the load function is raised in every caller waiting for that load,
// so each of them can recover it. Where nobody is waiting, as in a background
// refresh or a load whose callers have all given up, the panic ends the
// program, as a panic on any goroutine does.
//
// # What runs in the background
//
// A refresh, and nothing else. This is the one wrapper in this group that needs
// a goroutine: stale-while-revalidate returns the value it has and refreshes
// behind the caller, and the early refresh does the same before the value is
// stale. Both are bounded by [WithConcurrency], both carry the load timeout
// rather than borrowing a caller's, and [Store.Close] cancels them and waits,
// so a store that has been closed is running nothing.
package loader
