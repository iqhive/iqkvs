# The circuit breaker

`middleware/breaker` stops calling a backend that is failing. It is a module of
its own, so a program that does not need one does not carry it:

```go
import "github.com/iqhive/iqkvs/middleware/breaker"
```

Throughout this page `inner` is the store being guarded, which in a deployment
is a remote one and is memory here so that the examples run:

<!-- preamble -->

```go
inner := memory.NewBalanced(memory.Config{})
```

```go
import (
	"time"

	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/middleware/breaker"
)

store := breaker.Wrap(
	memory.NewReadMostly(memory.Config{}),
	breaker.Failures(5),
	breaker.Window(10*time.Second),
	breaker.Cooldown(30*time.Second),
)
```

A wrapped store is in one of three states:

| State | What it does |
| --- | --- |
| Closed | Calls go through. Failures are counted. |
| Open | Every call that would reach the store underneath is refused without being made, for the cooldown, except `Close` and `Stats`, which go through in every state. |
| Half-open | One call is let through as the probe, and the calls Open refuses are refused while it is in flight. `Scan`, `Keys`, `Watch`, `NewIterator` and a batch with nothing in it, called while no probe is in flight, go through too, and are never the probe. The probe's answer closes or reopens. A probe that fails with a nil context, or with one that had ended, is no answer: another call is let through as the probe in its place. |

`Scan`, `Keys` and `Watch` are refused or let through when they are called, not
when the sequence they return is ranged: a sequence returned before the breaker
opened, or before a probe was let through, is not refused when it is ranged, and
one that was refused stays refused. `NewIterator` is decided when it is called
too, and is never the probe, because many stores create an iterator without
asking the backend anything: the memory engines, `namespace.Prefix` and the
redis, etcd and consul drivers among them return one over their `Scan`, and so
return no error while the backend is down. The iterator `NewIterator` returns
is the store underneath's: advancing it is neither refused nor counted,
whatever the breaker's state by then. A `GetMany`, `SetMany`, `DeleteMany`,
`AtomicSetMany` or `AtomicDeleteMany` with nothing in it is decided the same
way and is never the probe, for the same reason: the redis, goredis and etcd
drivers answer each of them without asking the backend, and so does the
memcached driver for `GetMany`, `SetMany` and `DeleteMany`, the batch methods
it has.

## What counts as a failure

This is the part with the trap in it, and the obvious input is the wrong one.

`iqkvs.IsRetryable` answers a different question. It is false for every error
that is not an `*OpError`, so a breaker built on it counts none of the
unclassified failures, none of the ambiguous ones and none of the plain errors a
driver did not recognise — and therefore never opens against precisely the
backend that is failing in a way nobody anticipated.

So this breaker counts by `ErrorKind`, and it decides rather than inherits:

| Kind | Counts | Why |
| --- | --- | --- |
| `KindUnknown` | yes | A failure nothing recognised is the failure a breaker is for. |
| `KindNotAvailable`, `KindTimeout` | yes | The backend did not answer. |
| `KindCapacity`, `KindInternal` | yes | The backend, not the request. |
| `KindInvalid` | no | A rejected key is the caller's mistake. |
| `KindUnsupported` | no | An operation this store does not perform. |
| `KindConflict` | no | A failed condition is an ordinary outcome. |
| `KindCorrupt` | no | A value that failed a check says nothing about whether the backend answers. |
| `KindClosed` | no | A closed store is a program's own state. |

Three refinements that are easy to get wrong, and all of them were:

- **An error carrying no classification is read through its sentinel.** Every
  argument this library refuses arrives as `ErrInvalidArgument` with no
  `*OpError` around it. A breaker that read only the `*OpError` classified all
  of them as unknown and counted them: running the conformance suite over this
  wrapper opened it, because the suite makes a handful of deliberately invalid
  calls and five of them were enough.
- **A failed call whose own context had ended does not count.** A caller who
  cancels, or who set a deadline the backend was never going to meet, has said
  something about their program rather than about the backend. Nor does a
  failed call made with a nil context. Nor does either failure count for the
  backend: a half-open probe that fails this way leaves the breaker half-open,
  and another call probes. A probe that succeeds closes the breaker whatever its
  context says, because the store underneath answered it.
- **An error the caller's own function returned does not count.** `View` and
  `Txn` hand a function to the store, and what that function returns is about
  the caller's program. `View` shows its function a value, so the store answered
  and the call counts for the backend. A `Txn` function's error counts as a
  failure only where an operation inside the transaction had failed in a way
  that counts, because the function is then most likely passing that on.

Ambiguity changes none of it. A write that may have been applied and whose
response never came back is evidence about the backend, and the kind the driver
attached to it is what decides.

A caller who wants a different answer supplies one:

```go
import (
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/middleware/breaker"
)

store := breaker.Wrap(inner, breaker.Counts(func(kind iqkvs.ErrorKind) bool {
	// Everything the default counts, except the ones nothing classified.
	return kind != iqkvs.KindUnknown && breaker.CountsByDefault(kind)
}))
```

## What it refuses with

An `*OpError` carrying `KindNotAvailable` and `RetryBackoff`, wrapping
`ErrUnavailable`. That is a caller's cue to back off and try later, which is
exactly what an open breaker means, and it is why the descriptor needs no other
change: an open breaker changes whether the store answers, not what the answer
means when it comes. Retention, consistency and durability are untouched.

A refused call made with a nil context, after `Close`, or with a context that
had ended is not answered that way, because backing off would not help it. The
breaker reports those ahead of its refusal, in that order, as
`ErrInvalidArgument`, `ErrClosed` and the context's own error, which is the
order the memory engines report them in at their default. It sees only its own
`Close`: a store underneath closed some other way is not seen.

The descriptor gains one note, naming the threshold, the window and the
cooldown.

## It runs nothing

A breaker that reopened on a timer would be a goroutine the caller did not ask
for. This one decides its state on the next call: an open breaker whose cooldown
has expired becomes half-open when somebody calls it, and not before. A store
that is never called costs nothing at all, and a goroutine count taken before it
was built and after it was closed agrees.

Time comes from `WithClock` where a caller has one, which is also how the tests
drive a thirty-second cooldown without waiting thirty seconds.

## What a closed breaker costs

Nothing. A call takes the mutex twice, reads a state and returns; it never
classifies an error, because there is none, and never reads the clock. That is
checked by an allocation test rather than claimed, and `middleware/breaker` is
watched by the escape gate.
