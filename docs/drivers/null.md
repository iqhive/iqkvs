# The null store

`null.New()` returns a store that keeps nothing. Writes succeed and reads always
miss.

```go
store := null.New()

_ = store.Set(ctx, "k", []byte("v"))
_, found, _ := store.Get(ctx, "k")
// found is false, and that is not a bug.
```

It is in the root module, has no configuration, and opens from the connection
string `null://`.

## What it is for

**Turning a cache off by configuration rather than by a branch.** A program
that reaches for its cache through `iqkvs.Store` can be handed this one and
behaves correctly, just without a cache. No `if cacheEnabled` at every call
site, and no risk that the branch and the cache disagree about what should
happen.

**Finding out whether your code really treats a miss as ordinary.** This is the
sharpest test there is. Code that works against this store works when a real
cache is cold, when it evicts, when it restarts, and when somebody flushes it by
hand. Code that breaks here was relying on a cache being a store.

**A baseline in a benchmark.** The cost of everything around the store, with the
store removed.

## What its descriptor says

It is honest rather than flattering. It advertises the operations it accepts —
a TTL, existence, batches and the rest — because it does accept them, and it
reports:

- `Retention: MayEvict`, because it evicts everything immediately;
- `Durability: Volatile`, because it keeps nothing;
- a profile of a cache, because that is what it behaves like.

So `iqkvs.Require(store, iqkvs.Requirements{NoEviction: true})` refuses it, and
a program that needs its writes back finds out at startup. A null store that
claimed durability would be the one bug this store could have.

## What it is not

It is not a mock. It has no expectations, records no calls and asserts nothing.
For a store that fails on purpose or one whose capabilities you choose, see
[testing against a store](../testing.md).
