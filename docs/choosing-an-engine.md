# Choosing an engine

There are two in-memory engines, and a bounded variant of each. They are not a
fast one and a slow one; they are two different bets about how often you write.

| | `NewReadMostly` | `NewBalanced` |
|---|---|---|
| read path | no lock, no shared memory write | a shard lock |
| write path | rebuilds a table | writes into a shard |
| cost of a write | grows with the size of the store | flat |
| cost of a read | flat and very low | flat |
| bounded variant | `NewReadMostlyCache` | `NewBalancedCache` |

## The shape, before the numbers

`ReadMostly` is copy-on-write. A read touches nothing that any other core
writes to, which is what lets reads scale across cores without the readers
interfering with each other. A write rebuilds the table, so **the cost of a
write is proportional to the size of the store**.

`Balanced` divides the key space into shards and takes a lock on one of them.
Reads and writes both pay a little; neither pays a lot; and the cost of a write
does not grow with the store.

So the question is not "which is faster". It is **how many reads happen per
write**, and how big the store gets.

## Where the crossover is

No retained benchmark establishes a crossover ratio. Measure the engines
with your read/write mix, store size, key distribution and value sizes.
Copying a larger immutable store makes each write more expensive.

## How to choose

**Start with `NewBalanced`.** It is flat, it has no cliff, and its worst case
is mild. A configuration table, a cache with ordinary churn, anything you have
not measured: use this one.

**Reach for `NewReadMostly` when you can say why.** Good reasons: the contents
are written at startup and rarely afterwards; the store is a routing table, a
feature-flag set, a compiled configuration; reads come from many cores at once
and their scaling is what you care about.

**Bad reason:** "reads are more common than writes". That is true of almost
every cache and is not enough. The ratio has to be thousands to one, and the
store has to be small enough that rebuilding it is cheap.

**Measure it yourself if it matters.** The comparison harness in `dev/bench` can
be pointed at your own ratio and size, and [performance tuning](tuning.md) is
where the other choices are.

## Bounded variants

`NewReadMostlyCache` and `NewBalancedCache` take a `MaxEntries` and evict.
Everything above still applies; the eviction policy is a separate choice, and
its cost lands on writes in both engines.

An unbounded engine is the right default for a set of things you know the size
of. A bounded one is the right default for a cache of things you do not.

```go
config := memory.NewBalanced(memory.Config{ExpectedEntries: 10_000})
cache := memory.NewBalancedCache(memory.Config{MaxEntries: 100_000})
_, _ = config, cache
```

## Sizing

`ExpectedEntries` sizes the initial tables so that filling the store does not
repeatedly grow and rehash them. A store that ends up with ten million entries
and started sized for none paid for every doubling on the way.

`Shards` trades memory and scan cost for write concurrency in the balanced
engine: more shards mean cheaper concurrent writes and spread each scan over
more places. The default is chosen for the machine and is right until you have
measured that it is not.

## What neither engine is

Neither is durable. Both are `ProcessLocal`, and a restart loses everything. An
[image](images.md) makes a restart warm; it does not make the store durable, and
the descriptor does not claim it does. If a write has to survive a power cut,
the store you want is [`driver/file`](drivers/file.md) or a remote one.
