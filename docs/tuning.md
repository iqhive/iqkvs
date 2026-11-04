# Performance tuning

The first thing to say is the least helpful and the most important: measure
your own workload. Every number on this site was measured on a named machine
with a stated method, and none of them is a prediction about yours.

What follows is the list of choices that actually move the numbers, in roughly
the order they are worth making.

## 1. Choose the right engine

The two memory engines are built for different read-to-write ratios, and the
difference between them is larger than every other item on this page put
together. [Choosing an engine](choosing-an-engine.md) has the crossover and how
to find where yours is.

## 2. Stop copying values you do not need

A `Get` returns bytes the caller owns, which means a copy. Three methods do not,
and each says so in its name:

```go
store := memory.NewBalanced(memory.Config{})

if r, ok := iqkvs.FeaturesOf(store).AppendReader(); ok {
	buf := make([]byte, 0, 4096)
	buf, found, err := r.Append(ctx, "k", buf[:0])
	// buf is the caller's, reused across calls. No allocation per read.
	_, _ = found, err
}
```

`Append` with a pooled buffer costs nothing per operation. `GetString` and
`View` cost less still, and come with a retention hazard: the result can alias
the store's own memory, so holding it keeps that memory alive.
[Reads and ownership](ownership.md) is the page to read before using either.

## 3. Batch, where the backend really batches

`GetMany` over a remote store is one round trip instead of N, which on a network
is the difference that matters. Over a store that does not have a native batch,
it is N round trips wearing the name of one — see
[emulation](emulate.md) — so check the support level rather than the tick:

```go
store := memory.NewBalanced(memory.Config{})

if err := iqkvs.Require(store, iqkvs.Requirements{
	Capabilities: iqkvs.CapBatch,
	MinSupport:   iqkvs.Native,
}); err != nil {
	log.Print("batching here is composed, not native: ", err)
}
```

In the memory engines a batch is memory-level parallelism rather than a round
trip saved, and it still helps, because several independent lookups issued
together hide each other's cache misses.

## 4. Size the store once

`Config.ExpectedEntries` sizes the initial tables so that filling the store does
not repeatedly grow and rehash them. A store that ends up with ten million
entries and started sized for none paid for every doubling on the way.

`Shards` trades memory and scan cost for write concurrency. More shards mean
cheaper writes and less contention, and spread each scan over more places.

## 5. Bound your scans

`Scan` and `Keys` take a `Limit`, and `Unbounded` is a field you have to set
deliberately. That is not an inconvenience; a scan of the whole key space is the
single most common way a cache takes a production backend down, and on Redis the
naive version blocks the server for its duration.

## 6. Put the validating wrapper first

`middleware/validate` applies the store's declared limits before the request
leaves the process. An oversized key then fails in your own goroutine with a
message naming its length and the limit, rather than after a round trip, a
retry and a backoff.

## 7. Keep the instrumentation cheap

The three instrumentation wrappers add no allocation per operation on the
successful path. What is expensive is what you ask them to record: a key in a
metric label is one time series per key, and a sanitizer that returns something
unbounded is the same mistake with extra steps. Bucket, or record nothing.

## 8. Check what retries

Two retry layers multiply each other's attempts, and the result is a schedule
nobody designed. Both Redis drivers turn their client's own retries off when
they open a connection; a borrowed client keeps whatever it was built with, and
`RetryPolicy()` says what that is. See [the retry wrapper](middleware/retry.md).

## What not to do

**Do not tune from the benchmark tables here.** They compare implementations on
one machine to decide defaults. Your workload has a different key distribution,
a different value size and a different read-to-write ratio, and the crossover
moves with all three.

**Do not compare an allocation count across machines** and conclude anything;
and do not compare one measured under the race detector with one measured
without, because the detector charges the operation its own bookkeeping.

**Do not optimise the wrapper stack before measuring the backend.** In almost
every deployment the network is the number and everything on this page is
noise against it.

## Reproducing the numbers here

[Benchmarks](benchmarks/index.md) has the method, the reference machines and how
to run the suites yourself. Every figure in this documentation is generated into
a marked region or carries a label saying whether it was measured, inherited or
is a target — no number here was typed by hand.
