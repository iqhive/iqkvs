# Migrating from otter

Written against `github.com/maypok86/otter/v2` v2.3.0, released 2025-12-22.

Of the libraries with a guide here, otter is the one whose design is closest to
the bounded engines in this repository: a concurrent table with a frequency
sketch and a striped read buffer beside it. The [benchmark guide](../benchmarks/index.md)
explains how to compare the adapters on your own workload.

## The API

| otter | iqkvs |
|---|---|
| `otter.Must[K, V](&otter.Options[K, V]{...})` | `memory.NewBalancedCache(memory.Config{MaxEntries: n})` |
| `c.Set(k, v)` | `store.Set(ctx, k, v)` |
| `c.SetExpiresAfter(k, v, d)` | `store.SetTTL(ctx, k, v, d)` |
| `c.GetIfPresent(k)` | `Get(ctx, k)` |
| `c.Get(ctx, k, loader)` | [`middleware/loader`](../middleware/loader.md) |
| `c.Invalidate(k)` | `Delete(ctx, k)` |
| `c.InvalidateAll()` | `Clear(ctx)` |
| `c.All()` | `Scan(ctx, iqkvs.ScanOptions{Limit: n})` |
| `c.EstimatedSize()` | `Len(ctx)` |
| `c.Stats()` | the [instrumentation wrappers](../observability.md) |

## What changes

**Generics become a codec.** otter is generic in the key and the value, which
is pleasant and is why its API needs no type assertions. Here a store holds
bytes and `iqkvs.Typed(store, codec.JSON[T]())` puts a typed surface on it. The
difference is where the serialisation happens: otter keeps your object, this
keeps its encoding. For an in-memory cache of objects that never leave the
process, otter's shape costs less; for anything that also has to work over
Redis, encoding at the boundary is the whole point.

**The loader is a wrapper.** otter's `Get(ctx, key, loader)` is a cache-aside
read with single-flight built in. Here that is
[`middleware/loader`](../middleware/loader.md), which does the same and adds a
negative cache, stale-while-revalidate and a probabilistic early refresh, on any
store rather than only an in-memory one.

**Eviction policy.** otter's admission is windowed TinyLFU, which is good at
keeping a hot working set through a scan. The bounded engines here evict by the
policy their configuration names; if TinyLFU's admission is what your workload
depends on, that is worth measuring rather than assuming.

**Expiry variants.** otter distinguishes expiry after write, after access and by
a per-entry calculator. Here `SetTTL` sets an expiry, `Touch` extends one, and
`GetAndTouch` reads and extends in one call. "Expire after access" is
`GetAndTouch`, and making it explicit is deliberate: a cache whose entries are
immortal because every read refreshed them is a common and silent failure.

## What you gain

The reason to move is not that the cache is faster. It is that the same code
runs over a remote backend: a program written against `iqkvs.Store` can be
handed a memory engine in a test, a Redis store in production and a null store
when caching is turned off, without a branch at any call site.

If a single in-process cache is all you will ever need, otter is a good library
and the migration buys you little.

## What to check before switching

- Every generic value type, and which codec it becomes.
- Any reliance on TinyLFU admission under a scanning workload.
- `Stats()` readers, which become whatever your instrumentation already uses.
