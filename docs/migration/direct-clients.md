# Migrating from a client you call directly

`go-redis`, `rueidis`, `gomemcache`, `etcd/clientv3` — a program that calls one
of them from its own code, rather than through any abstraction. This is the
most common starting point and the one where the question "why bother" deserves
the clearest answer.

Unlike the libraries with a version pinned in the competitor lock's in-process
list, these are not competitors. They are other people's clients a caller
already runs, and four of them are the **raw arms** the drivers here are
measured against: rueidis and go-redis in the Redis suite, gomemcache in the
memcached suite, etcd's clientv3 in the etcd overhead cells. So the version that
matters for each of them is the one the corresponding driver is built against,
which each [driver page](../drivers/index.md) states as its supported window. See the
[benchmark guide](../benchmarks/index.md) to measure adapter overhead.

## The mapping

| Directly | Through this library |
|---|---|
| `client.Get(ctx, k).Bytes()` | `store.Get(ctx, k)` |
| `client.Set(ctx, k, v, 0)` | `store.Set(ctx, k, v)` |
| `client.Set(ctx, k, v, ttl)` | `store.SetTTL(ctx, k, v, ttl)` |
| `client.Del(ctx, k)` | `store.Delete(ctx, k)` |
| `client.Exists(ctx, k)` | `Exists(ctx, k)` |
| `client.MGet(ctx, keys...)` | `GetMany(ctx, keys, dst)` |
| `client.Incr(ctx, k)` | `Increment(ctx, k, 1, 0)` |
| `client.SetNX(ctx, k, v, ttl)` | `Create(ctx, k, v, iqkvs.WriteOptions{TTL: ttl})` |
| `client.Scan(ctx, cursor, match, count)` | `Keys(ctx, iqkvs.ScanOptions{Prefix: p, Limit: n})` |
| a Lua script for compare-and-swap | `CompareAndSwap`, where the backend has it |
| `client.Ping(ctx)` | `Ping(ctx)` |

You keep your client. `driver/goredis` and `driver/redis` both have a `New` that
takes a client you built and still own, so `Close` releases nothing and the
client works afterwards:

<!-- fragment: the borrowed-client constructor, whose client is the caller's own -->

```go
store, err := goredis.New(ctx, client, goredis.Config{})
```

That is the migration to make first: wrap the client you have, change the call
sites one at a time, and decide later whether to let the library open its own
connection.

## What you gain

**A miss stops being three things.** `redis.Nil` is an error you compare
against, a memcached miss is `ErrCacheMiss`, and every codebase that uses both
has a helper that gets it wrong somewhere. Here a miss is `found == false`, on
every backend.

**Ambiguous writes are classified.** A write whose response never arrived may or
may not have been applied. Clients report it as an error like any other, and
the common reflex — retry on error — duplicates the effect. Here it is
`iqkvs.IsAmbiguous(err)`, nothing retries it automatically, and
`kvtest.Faulty` can inject it so your handling is tested.

**Your test suite stops needing a server.** The same code runs over
`memory.NewBalanced`, over `kvtest.NewFake` with capabilities withheld, and
over `kvtest.NewFaulty` failing on purpose.

**Limits, retries and breakers are wrappers**, so you stop having a retry loop
in three places that disagree about which errors are retryable.

**The backend becomes a connection string.** `memory://readmostly` in a test,
`rediss://cache:6379/0` in production, and nothing in the program changes.

## What you give up

**The backend's whole surface.** This is a portable interface, and a portable
interface cannot expose sorted sets, streams, pub/sub channels, Lua, or etcd's
leases and elections. Every driver has an escape hatch — `Unwrap` or a typed
accessor — that hands back the client, so the answer is to use the portable
interface for key-value work and the client for the rest. A program that is
mostly Lua scripts is not a program this library helps.

**Per-call client options.** They become either a method that says what it does
or a wrapper. That is the trade the portability buys.

## What to check before switching

- **Whether anything underneath is already retrying.** Both Redis drivers turn
  the client's own retries off when they open a connection; a borrowed client
  keeps whatever it was built with, and `driver/goredis` publishes it through
  `RetryPolicy()` so that two layers do not silently multiply.
- **Every `KEYS` call**, which becomes a bounded `Keys` with a `Limit`, and
  every unbounded scan, which now has to say `Unbounded: true` out loud.
- **Every place a miss was tested**, which is where the bugs are.
- **Whether you need probing.** Over a borrowed client the diagnostic commands
  are off by default, because the credentials are yours and those commands are
  administrative. `WithProbe(true)` turns them on and fills in the descriptor
  fields only the server can answer.
