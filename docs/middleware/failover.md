# The failover wrapper

`middleware/failover` sends calls to a second store when the first stops
answering:

```go
import "github.com/iqhive/iqkvs/middleware/failover"
```

Throughout this page `primary` is the store calls go to and `secondary` the one
they go to when it stops answering. Both are memory here so that the examples
run:

<!-- preamble -->

```go
primary := memory.NewBalanced(memory.Config{})
secondary := memory.NewBalanced(memory.Config{})
```

```go
import (
	"time"

	"github.com/iqhive/iqkvs/middleware/failover"
)

store := failover.Wrap(primary, secondary,
	failover.WithRecoveryInterval(10*time.Second),
)
defer store.Close() // leaves primary and secondary open
```

## It is a switch, not a replica

Nothing here writes to both stores. A write goes to whichever store is current,
so the two diverge from the moment the first switch-over happens, and a value
written to the primary is simply not in the secondary.

Every consequence on this page follows from that sentence. A caller who wants
both stores written is looking for the mirror wrapper; a caller who wants the
two to be one store is looking at a backend that replicates, not at a wrapper.

## A write that may have been applied is never reissued

`the error and retry model` is accepted, and this is the same rule seen from a different
destination. A write which may have been applied to the primary and is then
reissued against the secondary has been applied twice in the only sense a caller
cares about.

| The failure says | Reads | Writes |
| --- | --- | --- |
| The backend did not answer, and the request certainly did not reach it | fall back | fail over |
| The backend may have applied it, and the response was lost (`Ambiguous`) | fall back | **returned to the caller** |
| The request was refused: an invalid key, an unsupported operation, a failed condition | returned | returned |

An ambiguous write still switches the store over, because an ambiguous failure
is still evidence that the backend is unwell. What it does not do is send the
write somewhere else.

An error returned by the function given to `View` is about the value it was
shown, so it comes back as it was returned and moves the pair nowhere.

## The descriptor is not the intersection

`iqkvs.IntersectDescriptors` computes the floor, and it is necessary and not
sufficient. That function answers what is true of both stores. What weakens a
failover is not a difference between the backends but **the fact that the caller
can be moved between them without being told**: two identical Redis instances
intersect to the consistency of one Redis instance, and a failover between them
is not that, because a value written to the primary and read from the secondary
after a switch is not there at all.

So this wrapper weakens further on its own account:

- **Consistency** is no stronger than `Eventual`.
- **Retention** is `MayEvict`, in the sense that matters to a caller: data can
  leave their view with nothing having evicted it.
- **Durability** is the weaker store's, which the intersection already gives.
- **Order** is published only where both stores publish the same ordering, which
  the intersection already gives: two stores that each have an order, and not
  the same one, have none as a pair, and the intersection keeps no ordered scan
  from them. Whether two that both publish `CustomOrder` share one is
  `iqkvs.IntersectDescriptors`'s judgement, which the pair keeps: a descriptor
  cannot say which custom order it means.
- **A resumable enumeration** is never published, even where both stores offer
  one: a cursor belongs to the store that produced it, and the caller can be
  moved to the other store between the two halves of an enumeration.

## What is dropped, and why refusing beats guessing

Some operations have no meaning across a switch. This wrapper refuses them
rather than answering for whichever store happens to be current; the precedent
is the rule that the namespace wrapper never flushes a shared backend.

| Dropped | Why |
| --- | --- |
| `CapWatch` and its companions | A subscription continued against the other store has a gap in it the caller cannot see. |
| `CapVersion`, `CapValueCAS`, `CapConditional` | A version token belongs to one instance of a driver, and a key's absence is a different fact in each store. |
| `CapLen`, `CapBytes`, their exact forms, `CapPrefixLen` | One store's question asked of two. |
| `CapClear`, `CapFlush` | Clearing or flushing one store leaves the other as it was. |
| `CapTxn` | A transaction that failed over halfway is not a transaction. |
| `CapImage`, `CapSnapshot` | An image of one store is an image of neither pair. |

What is kept is what survives a switch with its meaning intact: reads, ordinary
writes, expiry, counters, batches, enumeration, prefix deletion. Each of them
may see a different store than the call before it, which is what the consistency
and the retention say.

Four things an enumeration may ask for are judged by the pair's descriptor, and
not by whichever store is current, before either store sees them: a range
(`Start` or `End`), a reverse walk, a `Consistent` scan and a `Cursor`. A range
and a reverse walk are answered only where both stores enumerate in order and
publish the same ordering, and a `Consistent` scan only where both offer one;
otherwise each is refused with `ErrUnsupported`. Over an ordered primary and an
unordered secondary the descriptor publishes no order, and a range passed to the
current store would be answered in the primary's order while the primary is
current and refused, or answered in no order, after a switch-over; over two
stores ordered differently it would be answered in the other order after one.

A `Cursor` is refused with `ErrUnsupported` whatever the two stores are, and the
descriptor publishes no resumable enumeration. A cursor belongs to the store that
produced it, and the pair produces none: no portable call hands one out, so a
cursor a caller holds came from elsewhere, at best from one of the two stores
directly, and the pair cannot tell which. Passed to whichever store is current, a
cursor taken from the primary would reach the secondary after a switch-over, one
between the two halves of the interrupted enumeration included, and the secondary
would refuse it or, where it can resume, read it as a position in its own keys.

A refusal reaches neither store, so the pair answers in the stores' place, and
reports ahead of it what a store might have said first, in the order in which the
memory engines at their default say it: a nil context as `ErrInvalidArgument`,
then a closed pair as `ErrClosed`, then a cancelled context as the context's own
error. Only then are malformed options reported as `ErrInvalidArgument`, and the
walk refused as `ErrUnsupported`. After `Close` the pair answers every
enumeration that way, one it would otherwise pass on included. An enumeration the
pair passes on is answered by the current store, which says for itself whether
its context is nil or done.

`Stats` answers from whichever store is current rather than summing the two,
because adding two backends' counters reports a store that does not exist.
`OnSecondary` says which one answered.

## Ownership

`Close` closes the pair and leaves both stores open: the caller opened them, and
may still be using them. After it, every call the pair offers answers
`ErrClosed`.

## Recovery

While the secondary is current, the first call after the recovery interval pings
the primary and switches back if it answers. One ping per interval, however many
callers arrive at once, and on the calling goroutine rather than on a timer: this
wrapper starts nothing. A call made with a nil context, or with one that has
already ended, does not ping, and leaves the ping to the next call: at a primary
that checks its context, the ping would fail for the caller's reason, and the
primary would wait another interval to be asked again.

A primary with no `Ping` is not probed with a speculative call, because a
speculative call is a write as often as a read and this wrapper does not send a
write to a store it believes is down.

## What a healthy primary costs

Nothing beyond a wrapper that only forwards: a mutex, a time comparison, and the
call. That is checked by an allocation test, and `middleware/failover` is
watched by the escape gate.
