# Migrating from gokv

Written against `github.com/philippgille/gokv` v0.7.0. The competitor lock pins
the version and records no release date, for the same reason as
[gocache](gocache.md): it is an abstraction over other stores rather than a
store, so nothing in the in-process comparison runs it.

## The API

gokv's interface is four methods:

| gokv | iqkvs |
|---|---|
| `s.Set(k string, v any) error` | `Set(ctx, k, []byte)`, or `iqkvs.Typed` for a value type |
| `s.Get(k string, v any) (bool, error)` | `Get(ctx, k)` → `([]byte, bool, error)` |
| `s.Delete(k string) error` | `Delete(ctx, k)` |
| `s.Close() error` | `iqkvs.Close(store)` |
| `gokv.Codec` (`encoding.JSON`, `encoding.Gob`) | `codec.JSON[T]()`, `codec.Msgpack[T]()`, … |
| `redis.NewClient(redis.Options{...})` | `redis.Open(ctx, redis.Config{...})` |

The migration is mostly mechanical, and the shapes differ in three ways.

## What changes

**A context on every call.** gokv has none, so there is no cancellation and no
deadline anywhere in it. This is the largest part of the diff and the easiest:
thread a context from wherever you already have one.

**`Get` decodes into a pointer; here it returns bytes.** gokv's `Get(k, &v)`
takes the destination and decodes into it. Here `Get` returns the bytes, and a
typed store does the decoding:

```go
type session struct{ User string }

store := memory.NewBalanced(memory.Config{})
typed := iqkvs.Typed(store, codec.JSON[session]())

value, found, err := typed.Get(ctx, "session/42")
_, _, _ = value, found, err
```

**There is no TTL.** gokv's interface has no expiry at all; a caller that wanted
one either did not have it or reached past the abstraction to the store
underneath. Here `SetTTL` is part of the interface and the resolution each
backend supports is in its descriptor.

**Capabilities are published.** gokv presents the same four methods over every
backend, which is its simplicity and its limit. Here a store says what it can
do, `Require` checks it at startup, and a backend that cannot do something does
not have the method rather than failing at the call.

## What you gain beyond the mechanical

Batches, counters, scans, watches, conditional writes, compare-and-swap,
transactions where the backend has them — all of them as optional interfaces
that a store either has or does not, rather than as things outside the
abstraction. And the wrappers: retry, breaker, failover, tiering, sharding,
instrumentation, none of which had anywhere to live in a four-method interface.

## What to check before switching

- Every `Get(k, &v)` call, which changes shape.
- Anywhere the code reached past gokv to the backend for an expiry or anything
  else the four methods did not cover; that is now in the interface.
- `encoding.Gob`, which has no codec here. JSON, msgpack, CBOR and protobuf do;
  gob's self-describing stream is a poor fit for a cached value and a migration
  that has to read old gob values needs a one-time conversion.
