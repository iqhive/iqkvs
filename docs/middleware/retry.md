# The retry wrapper

`middleware/retry` attempts an operation again when the error says it is safe
to. It is a module of its own, so a program that does not retry does not carry
it:

```go
import "github.com/iqhive/iqkvs/middleware/retry"
```

Wrapping is one call, and what it returns is an `iqkvs.Store` like any other:

```go
import (
	"github.com/iqhive/iqkvs/middleware/retry"
	"github.com/iqhive/iqkvs/memory"
)

store := retry.Wrap(memory.NewReadMostly(memory.Config{}))
```

## Two questions, both of which must answer yes

**Is the error retryable?** `iqkvs.IsRetryable` answers it, and it is true only
for an error carrying a classification whose retry class is immediate or
backoff and whose ambiguous flag is clear.

A write that reached the backend and whose response did not come back is
ambiguous. It is never retried, by this wrapper or any other in this
repository, and that is a decision rather than an omission: `the error and retry model` is
accepted, and changing it needs a record that supersedes it. Retrying an
ambiguous write turns a network hiccup into a second increment, a second
append, a second charge.

An error carrying no classification at all is not retryable either. Nothing
above a driver can tell whether an unclassified failure reached the backend,
and not retrying is the only direction that cannot corrupt anything.

**Is the operation safe to repeat?** The error model cannot answer this one,
because idempotency is a property of the operation rather than of the failure.
So the wrapper keeps a list.

| Retried | Not retried |
| --- | --- |
| `Get`, `Exists`, `GetMany`, `Scan`, `Len`, `Bytes`, `Expiration`, `Ping` | `Create`, `Replace`, `CompareAndSwap`, `CompareAndDelete` |
| `Set`, `Delete`, `SetMany`, `DeleteMany`, `Touch`, `Persist` | `Increment`, `Swap`, `GetAndTouch`, `Txn` |

The reads repeat freely. The six writes in the lower left reach the same state
when repeated — **provided nobody else wrote to the same key in between**. That
caveat is real and this wrapper cannot check it: a program where two writers
race on one key and the later value matters should not retry that key's writes.

Everything on the right either applies an effect twice or reports a different
answer the second time. `Create` is the clearest case. A create that failed
without reaching the backend may be retried and reports created; the same call
whose reply was lost is ambiguous, and a retry reports *not* created for a key
this caller did create, which is a wrong answer rather than a duplicated
effect.

A few operations are retried in one form and not in another, and the line
between them is which keys the caller named:

- `DeletePrefix` is not retried although `Delete` is. A retried delete may
  remove a value somebody wrote to the one key the caller named. A retried
  prefix delete may remove values written under keys this caller has never
  heard of.
- `NewIterator` is retried and `Scan` is not. Opening an enumeration reports
  its failure before it has yielded anything; a sequence that has begun
  yielding cannot be started again without the caller seeing keys twice and
  having no way to tell.
- `Watch` is not retried. A subscription established again has a gap in it, and
  a caller who saw no event cannot tell that from nothing having happened.

## What bounds it

```go
import (
	"time"

	"github.com/iqhive/iqkvs/middleware/retry"
	"github.com/iqhive/iqkvs/memory"
)

store := retry.Wrap(
	memory.NewReadMostly(memory.Config{}),
	retry.MaxAttempts(3),
	retry.Backoff(10*time.Millisecond, time.Second),
	retry.Budget(100, time.Second),
)
```

**Attempts**, the first included, so one call cannot retry for ever. The default
is three.

**Backoff**, an interval that doubles from the first to the last and of which a
random half is taken. The randomness matters more than the numbers: callers who
back off in lockstep collide again on the same schedule, and a fleet of them
turns a backend's brief unavailability into a standing wave of retries arriving
together.

**A budget**, which is over the wrapper rather than over a call. One caller
retrying three times is nothing; a fleet doing it at once is the load that
keeps an unwell backend unwell. When the budget is spent the wrapper stops
retrying and returns an error a caller can classify, with kind `KindCapacity`,
until the budget refills. A negative count turns the budget off, which is worth
writing out rather than reaching by accident.

**The caller's context**, which bounds every wait and every attempt. A call
cancelled during a backoff returns the context's error and makes no further
attempt, because a retry that outlives the caller's deadline is a retry nobody
is waiting for.

## Partial batches are handed back

A batch that fails partway carries an `iqkvs.BatchError` naming the indexes
that failed. Retrying the whole batch repeats the items that succeeded, and
retrying only the failed ones needs a call this interface does not have. So a
partial batch is returned unretried, with its indexes intact, and the caller
decides. A batch that applied nothing is retried like any other write.

## Check that nothing underneath is retrying too

Two retry layers multiply each other's attempts, and the result is a schedule
nobody designed. Both Redis drivers turn their client's own retries off when
they open a connection, so a store this library opened retries once, here.

A borrowed client is the case to watch. `driver/goredis` publishes what the
client it was handed was configured with:

```go
import (
	"context"

	"github.com/iqhive/iqkvs/driver/goredis"
	"github.com/iqhive/iqkvs/middleware/retry"
	goredislib "github.com/redis/go-redis/v9"
)

client := goredislib.NewClient(&goredislib.Options{Addr: "cache:6379"})
store, err := goredis.New(context.Background(), client, goredis.Config{})
if err == nil {
	_ = store.RetryPolicy() // what the borrowed client does on its own
	_ = retry.Wrap(store)   // and what this adds on top of it
}
```

## What it costs when nothing fails

Nothing. The first attempt is made before the clock, the budget or the backoff
is consulted, so a call that succeeds touches none of them and allocates no
more than a wrapper that only forwards. That is checked by an allocation test
rather than claimed, and `middleware/retry` is watched by the escape gate.

This group of wrappers registers no benchmark identifier. The design
assigns none to any of them: its benchmark matrix is a matrix of engines, key
sets, value sizes, ratios and goroutine counts, and it names no wrapper at all.
A throughput cell here would produce a comparative that no decision
needs.
