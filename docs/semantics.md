# The semantics contract

One contract, honoured by every store in this repository, with every divergence
surfaced through a descriptor rather than hidden. This page is that contract.

## Misses

A key that is not there is reported by a boolean, never by an error.

```go
store := memory.NewBalanced(memory.Config{})

value, found, err := store.Get(ctx, "absent")
// err is nil. found is false. value is nil.
```

When `err` is non-nil, `found` is false and `value` is nil. A miss is never an
`*OpError`, on any backend, and `kvtest`'s conformance suite fails a store that
makes one.

The same rule holds everywhere the question arises: `Touch` and `Persist` report
a missing key as `found == false`; `Delete` of a key that is not there is not an
error, because the caller's intention — that the key should not exist — is
satisfied either way.

## Expiry

A TTL is **strictly positive**. `SetTTL` with zero returns `ErrInvalidTTL`, not
"no expiry" and not "delete it now", because backends disagreed about which and
the disagreement was silent.

An expiry is **rounded up** to the store's declared resolution, never down, and
a key never disappears before the caller asked. The second is a promise of its
own rather than a result of the first: an expiry measured from a clock that lags
is early by the lag however it was rounded. It begins when the backend accepts
the write, not when the call was made.

`Set` **removes** an expiry the key had. A write that means "keep the existing
expiry" is a different operation and is spelled differently, which is what stops
a routine update from silently making a temporary key permanent.

`Increment`'s `ttl` applies **only when the call creates the key**. Refreshing an
expiry on every increment is `Touch`, which is a different intention.

## Ownership

**The bytes a read returns belong to the caller** and may be modified. The store
copies or fully consumes a value it is given, so modifying the slice afterwards
does not change what was stored.

Three reads do not copy, and each says so in its name: `Append` into a buffer
you supply, `GetString`, and `View`. Each comes with a retention hazard, because
a zero-copy result keeps the store's backing memory alive.
[Reads and ownership](ownership.md) is the page that matters before using one.

## Errors

Every failure is an `*OpError` naming the operation, the driver and the cause,
with:

- **`Kind`** — what sort of failure it was, from a small enumeration
  (`KindNotAvailable`, `KindTimeout`, `KindInvalid`, `KindClosed` and the rest).
- **`Retry`** — whether retrying could succeed.
- **`Ambiguous`** — whether the write may have taken effect despite the error.
- **`Err`** — the underlying error, so `errors.As` reaches the backend's own
  type and `errors.Is` reaches the sentinel.

`Ambiguous` is the field that matters most and is missing from most storage
libraries. A connection that fails after the request was sent but before the
response arrived leaves nobody able to say whether the write happened. **Nothing
in this repository retries such an operation automatically**, because doing so
turns a network hiccup into a duplicated effect.

An error never contains a key or a value. A batch failure names the **positions**
that failed, not the keys.

## Context

Every portable method takes a `context.Context`, and it means what it says:

- A context **already cancelled** returns without touching the backend.
- A deadline bounds the operation.
- A cancellation **in flight** stops the wait; whether the backend went on to
  apply a write is then unknown, which is exactly the ambiguous case above.

A wrapper over a foreign store that has no context — `legacy.Import` is the only
one here — publishes that limitation in its descriptor rather than pretending.

## Batches

`GetMany` returns results **aligned with the input**: position *i* of the result
is the answer for key *i*, including the misses. `SetMany` and `DeleteMany`
report a partial failure as a `*BatchError` naming the positions that failed and
whether any succeeded.

A batch is not atomic unless the store advertises `CapAtomicBatch` and you used
`AtomicSetMany`. A partially applied batch is the normal outcome of a failure,
not an exception, and `BatchError.Partial` says which you have.

## Iteration

`Scan` and `Keys` yield a sequence and take a `Limit`, which must be positive
unless `Unbounded` is set. `Unbounded` is a documented anti-pattern that exists
so that the choice is deliberate and greppable.

An enumeration's order is `Unordered` unless the descriptor says otherwise, and
a `Reverse` scan over an unordered store returns `ErrUnsupported` rather than
silently ignoring the request. Whether a scan is a snapshot, may yield a key
twice, or may miss a key that was present throughout is in the scan descriptor,
because backends differ on all three and every one of those differences has
caused a production surprise somewhere.

## Watches

A watch yields events, and the descriptor says what they guarantee: the
reliability tier, whether an event carries the new value, whether it carries the
previous one.

Two events are not about a key at all. `EventLagged` says changes were lost
before they reached this program, with how many. `EventResyncRequired` says the
feed cannot describe what happened and the reader must re-read what it needs. A
watch that silently dropped changes would be worse than one that says so.

## Versions and conditions

`CompareAndSwap` and `Create`/`Replace` are **indivisible with their
condition**. A store that cannot do that does not implement the interface,
because a read followed by a write is not the same thing and the difference only
shows up under concurrency. Nothing here emulates an atomic operation with a
process-local mutex over a remote store.

A false condition returns `(false, nil)`: the condition not holding is an
outcome, not a failure.

## Counters

`Increment` adds to an integer value and returns the result. A missing key
starts at zero. Overflow returns `ErrOverflow` and, where the backend can
guarantee it, leaves the stored value unchanged. A value that is not in the
store's declared counter encoding returns `ErrNotAnInteger` rather than being
silently reset — silently resetting destroys whatever was there.

The encoding is in the descriptor, because a decimal counter and a big-endian
one are not interchangeable and moving between them needs a conversion that
knows they are counters.

## Close

`Close` is idempotent, safe to call concurrently, never deadlocks, stops any
goroutines the store started, and closes **only clients the store owns**.
Operations after `Close` return `ErrClosed`.

Call it. The in-memory engines, `memory` and `memory/generic`, have a backstop
for a store nobody closes: their background goroutines (the expiry sweeper and
clock a store may start on its first expiry, and the drain goroutine of a
`memory.Writer` with a queue) do not hold the store, so a store that nothing
refers to any more is collected, and collecting it stops them. That happens
when the collector gets to it, not when the caller is finished. It does not
happen while anything can still reach the store: a `Watch` sequence of it that
is still reachable, ranged over or not, keeps it, and one pulled with
`iter.Pull` and abandoned without its stop function keeps it for ever, as does
a `Config.Clock` that refers back to the store. The backstop exists so that a
missed `Close` is not a leak for the life of the process, and it does not make
`Close` optional. A queued `Writer` that is collected first applies every write
it accepted. The collector's cleanups run outside any `testing/synctest`
bubble, so a store started inside a bubble has to be closed inside it, which
the bubble requires anyway.

A wrapper given stores it did not open closes none of them, because the caller
that opened them is the one that knows when they are finished with.

## What a descriptor adds to all of this

The contract above is what is the same everywhere. A descriptor is what is
different: retention, durability, consistency, atomicity, ordering, the
expiration model, the TTL resolution, the scan and watch guarantees, the limits,
the counter encoding and the transaction isolation, per store.

Nothing in this library papers over those differences, and `iqkvs.Require` is
how a program says which of them it depends on.
