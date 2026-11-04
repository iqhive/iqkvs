# Migrating from `sync.Map` and `map` + `sync.RWMutex`

The standard library, so the version is the toolchain's and there is nothing to
pin. Both shapes appear in this repository's benchmark comparison as baselines
rather than as competitors: `map` behind an `RWMutex`, the same striped
sixty-four ways under plain mutexes, and the same striped under read-write
mutexes.

## The mapping

| Standard library | iqkvs |
|---|---|
| `var m sync.Map` | `store := memory.NewReadMostly(memory.Config{})` |
| `m.Store(k, v)` | `store.Set(ctx, k, v)` |
| `m.Load(k)` → `(any, bool)` | `Get(ctx, k)` → `([]byte, bool, error)` |
| `m.LoadOrStore(k, v)` | `Create(ctx, k, v, iqkvs.WriteOptions{})` then `Get` |
| `m.CompareAndSwap(k, old, new)` | `CompareAndSwapValue(ctx, k, old, new)` |
| `m.Delete(k)` | `Delete(ctx, k)` |
| `m.Range(f)` | `Scan(ctx, iqkvs.ScanOptions{Limit: n})` |
| a `time.AfterFunc` per entry | `SetTTL(ctx, k, v, d)` |
| `len()` behind the mutex | `Len(ctx)` |

## When not to migrate

**A small, hot, in-process map with no expiry does not need this.** A
`map[string]T` behind a mutex is a few nanoseconds and no dependency, and
wrapping it in a store interface makes it slower and no more correct. If the
map is a lookup table built at startup, leave it alone.

Three things make it worth moving:

1. **You added expiry.** An entry that has to go away after a while, implemented
   with a `time.AfterFunc` per entry or a sweeper goroutine, is the point at
   which the map became a cache and a cache is what this replaces.
2. **You added a bound.** Once there is an eviction policy in your own code,
   you are maintaining a cache implementation.
3. **It might not stay in-process.** The moment the same data has to be shared
   between instances, a store interface means changing the constructor rather
   than every call site.

## What changes

**Values become `[]byte`.** `sync.Map` holds `any`, which is convenient and
costs a boxed value and a pointer the collector traces per entry.
`iqkvs.Typed(store, codec.JSON[T]())` gives back the typed surface, at the cost
of encoding — which is the right cost when the value might one day be stored
somewhere else, and the wrong one when it never will.

**Reads take a context.** In-process, that costs nothing and buys the ability to
be cancelled once the store is not in-process.

**Ranging is bounded.** `Range` visits everything; `Scan` takes a `Limit` and
makes `Unbounded` explicit.

## The performance shape

`map` behind a `sync.RWMutex` takes a shared write on the mutex's own cache line
for every read, so reads on different cores contend even though none of them
writes anything. That is why the read-mostly engine here exists: its read path
has no lock and no shared write at all.

`sync.Map` avoids the contention differently, with a read-mostly copy and a
dirty map behind a mutex, and it pays for it on writes and on the promotion
between the two.

Where each one wins is a question about your read-to-write ratio and your core
count. Use the [benchmark guide](../benchmarks/index.md) to measure the crossover. [Choosing an engine](../choosing-an-engine.md) is
the page for picking between the two engines here.

## What to check before switching

- Whether the map is genuinely a cache or just a map. If it is just a map, keep
  it.
- Every `Range`, which becomes a bounded scan.
- Every value type, and which codec it becomes.
- `LoadOrStore` callers, which split into `Create` and a read, and whose
  atomicity is now the store's rather than the map's.
