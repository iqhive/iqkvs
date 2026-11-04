# Migrating from go-cache

Written against `github.com/patrickmn/go-cache` v2.1.0+incompatible, whose last
release was 2017-07-22. It is pinned in this repository's competitor lock
because it is what the incumbent runs on, and therefore what most callers here
are actually migrating from.

## The API

| go-cache | iqkvs |
|---|---|
| `cache.New(defaultExpiration, cleanupInterval)` | `memory.NewBalanced(memory.Config{})`, or `NewReadMostly` |
| `c.Set(k, v, d)` | `store.SetTTL(ctx, k, v, d)`, or `Set` for no expiry |
| `c.SetDefault(k, v)` | there is no default expiry; pass the one you mean |
| `c.Add(k, v, d)` | `Create(ctx, k, v, iqkvs.WriteOptions{TTL: d})` |
| `c.Replace(k, v, d)` | `Replace(ctx, k, v, iqkvs.WriteOptions{TTL: d})` |
| `c.Get(k)` → `(interface{}, bool)` | `Get(ctx, k)` → `([]byte, bool, error)` |
| `c.GetWithExpiration(k)` | `Get` plus `Expiration(ctx, k)` |
| `c.Delete(k)` | `Delete(ctx, k)` |
| `c.Increment(k, n)` | `Increment(ctx, k, n, 0)` |
| `c.Items()` | `Keys(ctx, iqkvs.ScanOptions{Limit: n})`, streaming |
| `c.ItemCount()` | `Len(ctx)` |
| `c.Flush()` | `Clear(ctx)` |
| `c.OnEvicted(f)` | `Watch(ctx, iqkvs.WatchOptions{})` |
| `c.SaveFile(path)` / `LoadFile` | `SaveImage(ctx, w)` / `LoadImage(ctx, r)` |
| no `Close`: a finalizer stops the janitor | `store.Close()`, or `iqkvs.Close(store)` |

## What changes

**Values are `[]byte`, not `interface{}`.** go-cache stores any value and hands
it back to be type-asserted, which is a panic waiting for the one call site that
stored something else. Here a store holds bytes, and `iqkvs.Typed(store,
codec.JSON[T]())` gives you a typed store whose codec is chosen once instead of
an assertion at every read.

The cost this removes is not only safety: a value in an `interface{}` is boxed,
and a pointer per entry is a pointer the garbage collector traces on every
cycle.

**`Get` returns three values.** The error is the third, and a miss is still the
second. Code that wrote `v, found := c.Get(k)` becomes `v, found, err :=
store.Get(ctx, k)`, and the `err` is not decoration — it is how a store that is
not a map reports a failure.

**A zero duration is not "the default expiry".** go-cache's `Set` with
`DefaultExpiration` uses the cache's default and with `NoExpiration` never
expires, both spelled as durations. Here a TTL is strictly positive, `Set` has
no expiry at all, and `SetTTL(0)` is `ErrInvalidTTL`. Every call site that
relied on the default has to say what it meant.

**Iteration is streaming and bounded.** `Items()` copies the whole map. `Keys`
yields, takes a `Limit`, and makes `Unbounded` something you write down.

**Expiry is enforced rather than swept.** go-cache runs a janitor goroutine at
an interval you configure; an entry past its expiry is invisible to `Get` before
the janitor reaches it but still held. Here expiry is part of the read path, so
an entry is invisible from the instant it expires, and reclamation is the
engine's business.

**A store with expiry runs goroutines, and `Close` stops them.** A store starts
nothing until the first write that carries an expiry; a `Touch` counts, even on
a key that is not there. From then on it runs two goroutines until it is closed:
a sweeper that reclaims expired entries every `Expiration.SweepInterval`, one
second unless you set it, and a clock that refreshes the time the read path
compares against every `Expiration.ClockResolution`, one millisecond unless you
set it. The configuration can remove either: a clock resolution below zero
reads the time on every operation and has no clock goroutine, and the `lazy`
`Expiration.Sweeper` reclaims nothing in the background and has no sweeper. A
`Writer.QueueDepth` adds the writer's drain goroutine, whether or not anything
expires.

go-cache has no `Close`: a finalizer stops its janitor when the cache is
collected, so code migrating from it usually has nowhere that closes anything.
Give every store an owner that calls `Close` when it is finished with it; `Close`
stops the goroutines and waits for them. A store that is dropped without `Close`
is not leaked for ever. Once nothing refers to it, the garbage collector frees
it and stops what it started, as go-cache's finalizer does, but only at a moment
the collector chooses, and not while anything can still reach it: a `Watch`
sequence of the store that is still reachable keeps it, whether or not anything
is ranging over it. Treat that as the backstop for a missed `Close`, not as a
replacement for one.

## What to check before switching

**Anything that stored a non-`[]byte` value.** That is the whole of the work in
most migrations. A `Typed` store with a JSON or msgpack codec is usually the
answer; a value that was a pointer shared between goroutines needs thought,
because here it will be serialised.

**`OnEvicted` callbacks.** They ran synchronously inside the cache's lock.
`Watch` is a stream your own goroutine consumes, which is a better shape and a
different one: an eviction is observed rather than intercepted, and a watcher
that falls behind is told so rather than blocking the writer.

**The `SaveFile` format.** It is gob and it is not read here. Images are this
repository's own format; a migration that has to carry state across is a
one-time program that reads one and writes the other.

**Concurrency assumptions.** go-cache is one map behind one `sync.RWMutex`, so
a read takes a shared write on the mutex's own cache line. `memory.NewReadMostly`
has no lock and no shared write on the read path, which is a different
performance shape and not merely a faster one. [Choosing an
engine](../choosing-an-engine.md) has the crossover.
