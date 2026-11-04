# Migrating from ristretto

Written against `github.com/dgraph-io/ristretto/v2` v2.4.2, released 2026-07-07.

## The API

| ristretto | iqkvs |
|---|---|
| `ristretto.NewCache(&ristretto.Config{...})` | `memory.NewBalancedCache(memory.Config{MaxEntries: n})` |
| `c.Set(k, v, cost)` | `store.Set(ctx, k, v)` |
| `c.SetWithTTL(k, v, cost, ttl)` | `store.SetTTL(ctx, k, v, ttl)` |
| `c.Get(k)` → `(interface{}, bool)` | `Get(ctx, k)` → `([]byte, bool, error)` |
| `c.Del(k)` | `Delete(ctx, k)` |
| `c.Wait()` | nothing: a write here is visible when it returns |
| `c.Clear()` | `Clear(ctx)` |
| `c.Metrics` | the [instrumentation wrappers](../observability.md) |

## The difference that matters most

**ristretto's `Set` is asynchronous.** It buffers the write and a background
goroutine applies it, so a read that follows a write can miss a key the caller
believes is stored, and `Wait()` exists to close that gap. Every write in this
library is visible when it returns.

That is the reason ristretto is named in this repository's competitor lock and
not measured in the in-process table: a write cell over it would be timing a
channel send rather than an insertion, and the smallest test in the comparison
harness — write a key set, read it back — fails against it. The lock records
that reasoning rather than quietly leaving the library out.

For a migration, it means two things:

- Every `Wait()` disappears, and so does every bug that came from a missing one.
- Your write latency now includes the insertion. Whether that matters is a
  question about your workload, and the honest answer is to measure it.

## What else changes

**Cost is entries, not bytes.** ristretto admits and evicts by a cost you supply
per item, which is its central idea and is what makes it good at caching
variable-sized things under a memory budget. The bounded memory engines here
bound entries and evict by the policy you choose. If your cost function was
doing real work — genuinely different object sizes, a budget in megabytes — that
is a capability you are giving up, and you should say so in your own notes
rather than discover it under memory pressure.

**Admission is not TinyLFU here.** ristretto admits on a frequency sketch, so a
scan does not evict a hot working set. The bounded caches here use the eviction
policy their configuration names. If your workload is scan-heavy over a hot
subset, [otter](otter.md) is the library whose design is closest and
[choosing an engine](../choosing-an-engine.md) is the page to read.

**Values are `[]byte`.** As with every migration here: `iqkvs.Typed(store,
codec.JSON[T]())` for a typed store, and the type assertion at every call site
goes away.

**Metrics are a wrapper.** ristretto keeps counters inside the cache and you
read the struct. Here instrumentation is a wrapper you put on, so a program
that does not want it does not link it, and the numbers land in whatever the
rest of your program already uses.

## What to check before switching

- Every `Wait()` call, and every place there should have been one.
- Any cost function that was not a constant.
- Hit-rate expectations. A different admission policy has a different hit rate
  on the same workload, in either direction, and it is the one number worth
  measuring against your own traffic before and after.
