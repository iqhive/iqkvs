# The loading wrapper

`middleware/loader` fills a store from a function when a read misses. It is the
cache-aside pattern with the four mechanisms the design names:
single-flight, a negative cache, stale-while-revalidate and a probabilistic
early refresh.

```go
import "github.com/iqhive/iqkvs/middleware/loader"
```

Throughout this page `lookUpInThe` stands for whatever the program reads
through when the cache misses -- a database, a service, a file -- and `load` is
that function in the shape the wrapper takes:

<!-- preamble -->

```go
lookUpInThe := func(ctx context.Context, key string) ([]byte, bool, error) {
	return []byte("a row"), true, nil
}
load := func(ctx context.Context, key string) ([]byte, bool, error) {
	return lookUpInThe(ctx, key)
}
```

A caller supplies the function, and a `Get` that misses calls it, writes what it
returns into the store underneath, and returns it:

```go
import (
	"context"

	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/middleware/loader"
)

store := loader.Wrap(
	memory.NewReadMostly(memory.Config{}),
	func(ctx context.Context, key string) ([]byte, bool, error) {
		row, ok, err := lookUpInThe(ctx, key)
		return row, ok, err
	},
)
defer store.Close()
```

The `found` result is the same distinction the store interface makes. A key that
has no value is `(nil, false, nil)`, which is what the negative cache remembers;
an error is a failure to find out, which is a different thing.

## What a Get means now

A `Get` through this wrapper may call the caller's own code, may wait on a load
somebody else started, may return a value the store no longer considers
current, and may report a miss without asking the store at all.

None of that is visible in a capability, because a loader adds none: it makes
the store underneath do nothing new. The descriptor is where it is said. Its
consistency is weakened to no stronger than `Eventual`, because a stale read may
observe a value older than the last write whatever the store promises, and its
notes name the freshness window, the negative-cache window and the fact that a
read may call a load function.

Only the single-key reads load: `Get`, `GetString`, `Append` and `View`. A
`GetMany` reports what the store has, so a key it misses is a key a `Get` would
have filled. `Exists` does not load either, because fetching a whole value to
answer a question about its existence is not what the caller asked for.

## The context a shared load runs under

This is the decision the package is built around, and both shapes compile.

A load started by one caller and joined by another runs under **a context
belonging to neither**. If it ran under the first caller's, that caller's
cancellation would kill the second caller's load and that caller's deadline
would bound the second caller's wait: one cancelled request would cancel ten
others, and nothing about it would be visible until production.

So a load runs under a context of the wrapper's own, bounded by `WithTimeout`
and cancelled by `Close`. Each waiter is released by its own context without
disturbing the load. Two things follow:

- **The caller's context values do not reach the load function.** A load belongs
  to no request, so attributing it to the request that happened to start it
  would be attributing work to a caller who may already have gone.
- **An error a waiter sees came from a context that was not theirs.** A deadline
  exceeded here is the load's deadline rather than the caller's.

A load also finishes after its last waiter has gone, because the result of a
load nobody is waiting for is still a value the caller after them will want.

## Failures are not cached, by default

Whether a failed load is remembered is a different question from whether a miss
is, and the difference is the one that matters:

- A negative cache **for misses** spares the backend a key nobody has.
- A negative cache **for errors** turns one backend outage into a self-inflicted
  one lasting the cache's lifetime. The backend recovers and this wrapper goes
  on refusing.

So `WithNegativeCache` remembers a miss, and `WithFailureCache` is a separate,
off-by-default option for a caller who has decided that a storm of retries costs
them more than a delayed recovery. `the shared-load context` records the decision.

### A cached miss is a store that lies

A `Get` returning `found == false` because a miss was remembered two seconds ago
is not the answer the backend would give. A miss is never an error in this
library, so the caller has nothing to inspect and no way to tell the two apart.
That is why the negative cache is off by default, and why the descriptor's notes
say so where a caller reading the store will find them.

## A write made while a load runs

A load reads its source at one moment and is stored at a later one, and a write
made in between is the newer of the two. So a load's result is kept only if
nothing wrote to its key through this wrapper while the load ran: a set, a
delete, a batch, a transaction, a clear or a change to the key's expiry. The
same goes for remembering a miss or a failure. The callers waiting on that load
are still given what it returned, and the next read starts again.

A write that arrives while a load's value is being stored waits for that to
finish. It does not wait for the load function.

The wrapper sees only what goes through it. A write made by another process, or
to the store underneath directly, can still be replaced by a load that began
before it, and is then served until the value expires. `WithFresh` is what
bounds that. A read that joins a load begun before a write may also be given the
value from before that write, once.

## A load that panics

A panic in the load function is raised in every caller waiting for that load, so
each of them can recover it as if it had called the function. Where nobody is
waiting, as in a background refresh or a load whose callers have all given up,
the panic ends the program, as a panic on any goroutine does. A load function
that may panic there has to recover it itself.

## Windows

```go
import (
	"time"

	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/middleware/loader"
)

store := loader.Wrap(memory.NewReadMostly(memory.Config{}), load,
	loader.WithFresh(30*time.Second),
	loader.WithStale(10*time.Second),
	loader.WithNegativeCache(2*time.Second),
	loader.WithEarlyRefresh(1),
	loader.WithConcurrency(8),
	loader.WithTimeout(5*time.Second),
)
```

**Fresh** is how long a loaded value is served before it is loaded again. It is
written as the value's expiry, so it needs a store that accepts one; `Wrap`
panics rather than accepting a window it could not enforce.

**Stale** is how long past that a value is still served while a refresh runs
behind the caller. The expiry written covers both windows, and what separates
fresh from stale is how much of it is left, which is why this one needs a store
that can report that.

**Early refresh** reloads a value before it is stale, with a probability that
rises as its freshness runs out, scaled by how long a load takes. It is what
stops a popular key from having every reader arrive at the moment it expires.

**Concurrency** bounds the background refreshes running at once, and a refresh
that cannot start is dropped rather than queued: the value it would have
refreshed is still being served, and a queue of refreshes against a backend that
is already slow is the failure the bound exists to prevent.

## What runs in the background, and when it stops

A refresh, and nothing else. This is the one wrapper in its group that needs a
goroutine, and `Close` cancels the wrapper's context and waits for the loads
already running before closing the store underneath. A goroutine count taken
before the store was built and after it was closed agrees, which is asserted
rather than claimed.

Nothing runs at all for a wrapper with neither window: with no stale window and
no early refresh, a read that hits consults nothing, reads no expiry, and
allocates no more than a wrapper that only forwards.
