# Migrating from gocache

Written against `github.com/eko/gocache/lib/v4` v4.2.4. The competitor lock
pins the version and records no release date, because it records dates for the
libraries it weighs for maintenance and this one is excluded for its shape
rather than for neglect: it is an abstraction over other stores, so a benchmark
of it measures whichever store was underneath plus an interface call, and it
cannot be ranked beside a store.

That shape is also why this migration is the most natural one on the list. You
are already programming against an abstraction; this is a different one.

## The API

| gocache | iqkvs |
|---|---|
| `cache.New[T](store.NewRedis(client, nil))` | a driver, then `iqkvs.Typed(store, codec)` |
| `store.NewGoCache(...)`, `NewRistretto(...)`, `NewRedis(...)` | `memory`, `driver/redis`, `driver/memcached`, `driver/etcd`, `driver/file` |
| `cache.NewChain(...)` | [`middleware/tiered`](../middleware/tiered.md) |
| `cache.NewLoadable(loadFunc, c)` | [`middleware/loader`](../middleware/loader.md) |
| `cache.NewMetric(metrics, c)` | the [instrumentation wrappers](../observability.md) |
| `c.Get(ctx, key)` | `Get(ctx, key)` |
| `c.Set(ctx, key, value, store.WithExpiration(d))` | `SetTTL(ctx, key, value, d)` |
| `c.Delete(ctx, key)` | `Delete(ctx, key)` |
| `c.Invalidate(ctx, store.WithInvalidateTags(...))` | there are no tags; see below |
| `c.Clear(ctx)` | `Clear(ctx)` |

The structure carries over almost one for one: a store at the bottom, wrappers
above it, a typed surface on top.

## What changes

**A capability is not assumed.** gocache's interface is the same for every
store underneath, and a store that cannot do something finds out at the call.
Here every store publishes a descriptor and `iqkvs.Require` is how a program
says what it needs, at startup. That is the substantive difference between the
two abstractions, and it is the reason this one exists.

**A chain is a tiered cache with a stated staleness.** gocache's chain reads
through its stores in order and populates the ones above. `middleware/tiered`
does that and publishes what it costs: consistency no stronger than `Eventual`,
the invalidation mechanism in the descriptor's notes, and a tier with no
invalidation and no bound described as exactly that.

**There are no tags.** gocache can invalidate by tag, which is a feature this
library does not have and will not emulate: implemented over a backend without
sets it is a second index somebody has to keep consistent. The honest
replacements are a key prefix plus `PrefixDelete` where the backend has one, or
your own index in the same store.

**A miss is `(value, found, err)`**, not an error to compare against a sentinel.

**Marshalling is a codec you choose once.** gocache has a marshaler wrapper;
here `iqkvs.Typed(store, codec.JSON[T]())` or msgpack, CBOR or protobuf, and
the codec's effect on capabilities is published rather than silent — an
encrypting codec drops the comparisons that would compare ciphertext.

## What to check before switching

- Every tag-based invalidation, which is the only feature with no direct
  replacement.
- Which store was actually underneath each chain, and whether it can do what
  the code above it assumed.
- Any `store.Option` you passed per call, which becomes either a method that
  says so in its name or a wrapper.
