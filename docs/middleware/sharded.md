# The sharded wrapper

`middleware/sharded` spreads keys over several independent backends by
consistent hashing:

```go
import "github.com/iqhive/iqkvs/middleware/sharded"
```

Throughout this page the shards are memory stores so that the examples run. In
a deployment each one is a separate backend, which is the whole point:

<!-- preamble -->

```go
shardA := memory.NewBalanced(memory.Config{})
shardB := memory.NewBalanced(memory.Config{})
shardC := memory.NewBalanced(memory.Config{})
```

```go
store := sharded.New([]iqkvs.Store{shardA, shardB, shardC})
defer store.Close()
```

## It is not a cluster

The members do not know about each other, nothing is replicated, and a member
that stops answering takes its share of the key space with it. That is the whole
of what the design promises for this shape, and every consequence on this
page follows from it.

A caller who wants two copies of everything is looking for the mirror wrapper. A
caller who wants the members to behave as one store is looking at a backend that
clusters, not at a wrapper.

## Keys partition, which is why most of the contract survives

A key belongs to exactly one member, so every single-key operation runs entirely
on that member at that member's own strength. Conditional writes, versions,
compare-and-swap, counters and swap are all forwarded intact, where the failover
wrapper has to drop every one of them: there a call can reach either of two
stores, and here a key has one home.

A version token minted by a member stays valid, because the key stays on the
member that minted it.

## The member count is fixed

There is no method that adds or removes a member. Changing the count moves keys,
and a router that moved keys while it was running would lose the ones already
written.

A caller who needs a different count builds a second store and migrates through
the mirror wrapper, which is the shape that exists for exactly that. Consistent
hashing is why the migration is affordable: adding a fifth member to four moves
about a fifth of the keys, where placement by modulo would move about four
fifths.

The ring is the package's own and not the caller's, for the same reason: a ring
a caller supplies is a ring a caller changes. `WithReplicas` tunes how evenly
the key space is divided and is itself part of placement, so two stores over the
same members with different replica counts do not agree about where a key lives.
The placement function is named in the descriptor's notes, so two stores built
by different versions of this package can be compared without reading the
source.

## An indivisible batch is refused rather than split

`CapAtomicBatch` survives, and only within a shard, as it survives only within a
hash slot on a Redis cluster. `AtomicSetMany` and `AtomicDeleteMany` group their
keys and refuse with a `CrossShardError` when the grouping comes to more than
one member.

```go
store := sharded.New([]iqkvs.Store{shardA, shardB, shardC})
defer store.Close()

items := []iqkvs.SetItem{{Key: "a", Value: []byte("1")}, {Key: "b", Value: []byte("2")}}
err := store.AtomicSetMany(ctx, items)

var crossShard *sharded.CrossShardError
if errors.As(err, &crossShard) {
    // The keys are not on one member. SetMany has no such rule.
    err = store.SetMany(ctx, items)
}
```

Two batches that are each indivisible are not one batch that is. The descriptor
says `MultiKeyScoped` with the shard as the scope, which is what that field is
for. The refusal reaches `iqkvs.ErrInvalidArgument` and names neither a key nor
a value, because it reaches a log and those are the caller's data.

## What is dropped, and what is merely weakened

Dropped, and readable as `sharded.Dropped`:

| Capability | Why |
|---|---|
| `CapTxn` | `Txn` lets `fn` discover keys as it runs, so a router cannot know the key set when the transaction begins and cannot refuse a cross-shard one there. |
| `CapConsistentScan`, `CapOrderedScan`, `CapSnapshot` | N snapshots taken at N moments are not one snapshot, and N cursors are not one cursor. |
| `CapImage` | An image restored into a different member count places every key somewhere else. |
| `CapExactLen`, `CapExactBytes` | The sum is over N moments. |

Kept and weakened to `EmulatedWeak`: enumeration, watching, counting, clearing,
flushing and prefix deletion. Each is a fan-out, so each is several answers from
several moments.

An enumeration refuses what it cannot give across the members: a range
(`Start` or `End`) and a reverse walk, which need an order across them, a
`Consistent` walk, and a `Cursor`, which belongs to the store that produced it
and is not a position in N members. Each is refused with `ErrUnsupported` before
any member sees it, through `Scan`, `Keys` and `NewIterator` alike. Ahead of the
refusal the router reports a closed router as `ErrClosed`, as it does for every
operation it offers, then a nil context as `ErrInvalidArgument` and a cancelled
one as the context's own error, which is the order in which the memory engines
at their default report the two contexts, and then malformed options as
`ErrInvalidArgument`. An enumeration the router serves is passed to the members,
each of which says for itself whether its context is nil or done.

`Len` and `Bytes` sum, and a member that cannot answer fails the whole call
rather than returning a total wrong by an unknown amount. `Clear` and `Flush`
report a partial failure as an `iqkvs.BatchError` naming the members that
refused. `Watch` merges the members' feeds and refuses a resume from a version,
because a version belongs to the member that minted it. Ahead of that refusal,
and of the merge, it reports a nil context as `ErrInvalidArgument` and then a
context that has already ended as the context's own error.

`SetMany` and `DeleteMany` send each member its part of the batch, and report a
failure as an `iqkvs.BatchError` whose `Indexes` are positions in the batch the
caller gave. It is `Partial` if any item was applied, on any member, and
ambiguous if any member's failure was.

The descriptor says `Unordered` even where every member is `Bytewise`: a merge
of ordered sequences is not ordered unless something merges them, and merging
them means holding one entry from every member. This package enumerates the
members in turn instead, which costs nothing and is honest about the result.

## Ownership

`New` borrows: the members are the caller's, and `Close` leaves every one of
them open. `Open` owns: it builds each member from a connection string, and
`Close` closes all of them, joining what they refused.

Which constructor ran decides it, and no option can.

A member that fails to open is reported by its position in the list, wrapping
the member's own error, so `errors.Is` and `errors.As` reach it. Given no
member, a nil member or one store twice, `New` panics and `Open` returns the
refusal as an error, wrapping `ErrInvalidArgument`. Whatever `Open` fails on, it
closes the members it built first.

```go
store, err := sharded.Open(ctx, []string{
    "redis://cache-a:6379/0",
    "redis://cache-b:6379/0",
})
```

Closing the router closes the router whichever constructor ran. A call after
`Close` is refused with `ErrClosed`, because a borrowed composite closes no
member and nothing underneath it will refuse on its behalf.

## Statistics

`Stats` reports this wrapper's own traffic, counted at its own seam, with
`ReadAccounting` set. It is not a sum of the members' counters: those are the
whole of each backend's traffic and those backends are not this store's alone.
`Entries` stays at zero, which the field documents as unknown rather than none.

## The record

the composite publishing rules
settles what every composite publishes, what it counts and who closes its
members.
