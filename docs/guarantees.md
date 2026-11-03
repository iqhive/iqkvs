# TTL, consistency and durability

A backend is not defined by the operations it has. Two stores can both have
`SetTTL` and disagree about when the key goes away, both have `Set` and
disagree about whether the write survives a power cut, and both have `Get` and
disagree about whether it can return a value that is already stale.

Those three questions have answers in every store's descriptor, and
[the capability matrix](capabilities.md) has the answer for every store this
repository ships. This page is what the answers mean.

## Expiry

Three fields, and they are separate because they fail separately.

**`Expiration`** is how expiry is enforced:

| Value | What it means |
|---|---|
| `NativeExact` | the backend expires the key itself, to the precision it declares |
| `NativeCoarse` | the backend expires it itself, at a coarser granularity than you asked; rounding is always up |
| `LogicallyEnforced` | the store filters expired entries on read; they occupy space until something reclaims them, and may still appear in an enumeration that does not filter |
| `ApproximateExpiration` | near the requested time, without a guarantee, typically because expiries are pooled |
| `ExpirationUnsupported` | there is no expiry here |

**`TTL.Resolution`** is the granularity. A requested expiry is rounded **up** to
a multiple of it, never down, and a key never disappears before the caller
asked. The second is a promise of its own rather than a result of the first: an
expiry measured from a clock that lags is early by the lag however it was
rounded.
A backend whose resolution is a second cannot be asked for a millisecond, and
saying so is more useful than implying a precision that does not exist.

**`TTL.Min` and `TTL.Max`** are the shortest and longest expiry accepted.

Two rules hold everywhere, whatever the backend:

- A TTL is **strictly positive**. Zero is `ErrInvalidTTL`, not "no expiry" and
  not "delete it now". Backends disagreed about what zero meant and the
  disagreement was silent, so the interface refuses it. "Make this permanent" is
  `Persist` and "delete it" is `Delete`.
- `Set` **removes** an expiry the key had. A write that means "keep the existing
  expiry" is a different operation, and asking for it explicitly is what stops a
  routine update from silently making a temporary key permanent.

## Durability

What has happened by the time a write returns:

| Value | A write that returned has reached |
|---|---|
| `Volatile` | nothing that survives the process |
| `ProcessLocal` | memory in this process only |
| `OSBuffered` | the operating system, but perhaps not the device |
| `Fsynced` | the storage device |
| `Replicated` | more than one machine |

This is the field most often assumed rather than read. A memory store is
`ProcessLocal` and a restart loses everything; `driver/file` is `Fsynced` by
default and `OSBuffered` with `Sync` off, and the descriptor changes when you
change the setting; a Redis store is `OSBuffered`, because what its own
persistence does is a server setting this library did not choose.

```go
store := memory.NewBalanced(memory.Config{})

if err := iqkvs.Require(store, iqkvs.Requirements{
	MinDurability: iqkvs.Fsynced,
}); err != nil {
	// This store cannot promise a write survives a power cut. Say so here,
	// at startup, rather than finding out from an incident.
	log.Print(err)
}
```

## Consistency

What a read may observe, weakest first:

| Value | What a read may observe |
|---|---|
| `Eventual` | a stale value |
| `Sequential` | a consistent order of operations, which may not match real time |
| `ProcessLinearizable` | this process's own operations, instantaneously and in real-time order; nothing about other processes |
| `Linearizable` | every client's operations, instantaneously and in real-time order |

`ProcessLinearizable` is the strongest thing an in-process store can honestly
offer, and it is what both memory engines and `driver/file` report. A remote
store can be `Linearizable` because there is a server ordering everybody.

A wrapper can only weaken this. A tiered cache reports no stronger than
`Eventual`, because a read may be served from a cache the backend has moved on
from; a loader reports the same, for the same reason.

## Retention

Whether the store may discard data you did not ask it to:

| Value | What it means |
|---|---|
| `NoEviction` | nothing goes except by expiry or by request |
| `MayEvict` | entries may be discarded to stay within a limit |
| `RetentionBackendConfigured` | it depends on server settings this store did not read |

`RetentionBackendConfigured` is the honest answer for Redis: whether it evicts
is `maxmemory-policy`, which is the operator's and not this library's. A program
that must not lose a write asks for `NoEviction: true` and is refused, which is
the right outcome, because the alternative is a store that is a cache pretending
to be a database.

## Atomicity and ordering

`Atomicity` says how many keys change indivisibly: `SingleKey` almost
everywhere, `MultiKey` where the backend has a transaction. `Ordering` says
whether an enumeration follows a key order — `Bytewise` on etcd, `Unordered` on
every other store here, including `driver/file`, whose filenames are digests.

A `Reverse` scan needs `CapOrderedScan` and returns `ErrUnsupported` without it,
rather than silently ignoring the request and producing results that look right.

## Reading them all at once

`iqkvsctl describe` prints the whole descriptor for a connection string,
including the probe status and the support level per capability, so an operator
can check what a deployment actually supports without writing Go. See
[the operator tool](iqkvsctl.md).
