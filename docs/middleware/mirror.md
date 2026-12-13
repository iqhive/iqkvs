# The mirror wrapper

`middleware/mirror` writes to two stores and reads from one:

```go
import "github.com/iqhive/iqkvs/middleware/mirror"
```

Throughout this page `newStore` is the store being migrated to and `oldStore`
the one being migrated from. Either can be any store; they are memory here so
that the examples run:

<!-- preamble -->

```go
newStore := memory.NewBalanced(memory.Config{})
oldStore := memory.NewBalanced(memory.Config{})
```

```go
store := mirror.New(newStore, oldStore)
defer store.Close()
```

## It is the shape a migration has

The primary is the store being migrated to and the one reads are served from;
the secondary is the store being migrated from and the one a read falls back to.
Every write goes to both, so the primary fills as the application runs, and
`Fallbacks` falls to zero as it does.

A caller who wants calls to go to one store or the other is looking for the
failover wrapper. A caller who wants keys divided between two stores is looking
for the sharded wrapper.

## A mirror can offer no operation whose result depends on the state it is writing over

That one sentence is the whole of `mirror.Dropped`.

A create is conditional on a key's absence, which is a different fact in each
store, and one that succeeds on the primary while failing on the secondary
leaves a pair no retry repairs. A version minted by one member is not one the
other will accept, and a mirror cannot mint one of its own. An increment applied
twice is not an increment applied once, and a mirror applies every write twice.

| Capability | Why |
|---|---|
| `CapConditional` | A key's absence is a different fact in each member. |
| `CapVersion`, `CapValueCAS` | A version or a value one member holds is not the other's. |
| `CapCounter`, `CapSwap` | Applied twice is not applied once. |
| `CapAtomicBatch`, `CapTxn` | Two indivisible operations are not one indivisible operation. |
| `CapExactLen`, `CapExactBytes` | The members differ by exactly the writes that failed on one of them. |
| `CapSnapshot`, `CapImage` | A view of one member is a view of neither pair. |

What survives is what does not depend on the state being written over: plain
reads and writes, expiry, the batch that is not indivisible, enumeration,
watching, counting, clearing and prefix deletion.

## The half-completed write, which is the normal case

A write that succeeds on one member and fails on the other is this shape's
normal case rather than its exception, and it is classified rather than merely
reported. The error carries the failing member's own kind, retry advice and
ambiguity:

```go
store := mirror.New(newStore, oldStore)
defer store.Close()

err := store.Set(ctx, "session/42", []byte("value"))
switch {
case err == nil:
    // Both members have it.
case iqkvs.IsAmbiguous(err):
    // One member may or may not have it. Nothing will reissue this
    // automatically, and neither should you without reconciling first.
default:
    // The failing member certainly did not take it. The other one did.
}
```

Where both members fail, the error holds both failures and is ambiguous if
either of them is.

Nothing here reissues anything. the error and retry model forbids retrying an
ambiguous write, and it binds every middleware rather than only the one the
record was written for.

## Which member is acknowledged

`Acknowledgement` is a named type with named values because it is this shape's
design decision rather than a detail of it.

| Policy | A write returns when | Durability | On a secondary failure |
|---|---|---|---|
| `AckBoth` (default) | both members have accepted it | the weaker member's | the call fails |
| `AckPrimary` | the primary has accepted it | the primary's | counted by `SecondaryFailures`, not returned |

```go
acked := mirror.New(newStore, oldStore,
    mirror.WithAcknowledgement(mirror.AckPrimary),
)
defer acked.Close()
```

The secondary is still written in the same call under either policy. Under
`AckPrimary` it lags by exactly the writes that failed on it, and a migration
that finishes with `SecondaryFailures` above zero has finished with two stores
that differ.

`Ping` reports either member's failure under both policies, because a member
that does not answer is one the pair is not writing to, and `SecondaryFailures`
does not count it.

The descriptor states which policy is in force, so a reader of a descriptor does
not have to infer it from behaviour.

## Consistency is at most eventual

The two writes are not simultaneous, and a read served by the secondary may
precede the primary's write, so nothing stronger than `Eventual` is true of the
pair even when both members are linearizable.

The cap lowers and never raises. If either member declares no consistency, and a
store that publishes no descriptor declares none, the pair publishes
`ConsistencyUnknown`, because nothing was promised to cap.

## What the whole-store operations mean

Enumerating, counting and watching are the primary's alone. The members hold the
same keys once the migration is done, so a sum would report a store twice the
size of the one a caller can see, and a merged watch would report every change
twice. A change made to the secondary by something other than this store is not
enumerated and not reported, which is what it means for the secondary to be a
destination for writes rather than a second source of contents.

Four things an enumeration may ask for are judged by the pair's descriptor
before the primary sees them, even where the primary alone would answer them: a
range (`Start` or `End`) and a reverse walk are answered only where both members
enumerate in order and publish the same ordering, a `Consistent` scan only where
both offer one, and a `Cursor` only where both resume enumerations; otherwise
each is refused with `ErrUnsupported`. So the pair never answers one of the four
where its descriptor says it does not offer it. The descriptor is the two
members' intersection, and over two members that each have an order, and not the
same one, the intersection keeps no ordered scan, so the pair publishes none.
Whether two that both publish `CustomOrder` share one is
`iqkvs.IntersectDescriptors`'s judgement, which the pair keeps: a descriptor
cannot say which custom order it means. A cursor the pair does take goes to the
primary, whose enumeration the pair's is, so it must be one the primary
produced; the pair hands out none of its own.

A refusal reaches no member, so the pair answers in the primary's place, and
reports ahead of it what the primary might have said first: a closed pair as
`ErrClosed`, as it is for every operation the pair offers, then a nil context as
`ErrInvalidArgument` and a cancelled one as the context's own error, which is the
order in which the memory engines at their default report the two contexts. Only
then are malformed options reported as `ErrInvalidArgument`, and the walk refused
as `ErrUnsupported`. An enumeration the pair passes on is answered by the
primary, which says for itself whether its context is nil or done.

Clearing, flushing and prefix deletion go to both, because each of them is a
write.

## Ownership

`New` borrows both members and `Close` leaves both open. `Open` builds both from
connection strings, owns them, and closes both, joining what they refused. Which
constructor ran decides it, and no option can. A call after `Close` is refused
with `ErrClosed`.

Given no primary, no secondary or one store as both, `New` panics and `Open`
returns the refusal as an error, wrapping `ErrInvalidArgument`. Whatever `Open`
fails on, it closes what it built first.

## The record

the composite publishing rules
settles what every composite publishes, what it counts and who closes its
members.
