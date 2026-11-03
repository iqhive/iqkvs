# iqkvs

**Fast by measurement. Portable without pretending every backend is identical.**

`iqkvs` is a key-value storage library for Go: one small interface over
in-process engines, Redis and Valkey, memcached, etcd, embedded stores and
cloud stores, with capability metadata that says exactly what each backend can
and cannot do.

!!! warning "Pre-v1"

    The API is `v0.x` and is frozen only after the bake-offs described in the
    design. Every default is provisional until its criterion
    benchmark has run and its decision is merged. Nothing here is
    stable yet.

## What makes it different

**The in-process engines are the point, not a fallback.** Two engines with
predictable, documented behaviour rather than one adaptive engine with surprise
pauses: one for read-dominated workloads, one for balanced ones.

**Backend differences are reported, not erased.** Every store publishes a
descriptor covering retention, durability, consistency, atomicity, expiration
model and precision, ordering, scan and watch behaviour, transaction isolation
and limits. An operation a backend cannot perform returns an explicit
unsupported error; it is never emulated behind your back, and never emulated
with a process-local lock over a remote store.

**Claims are measured.** No release without benchmarks, no performance claim
without raw reproducible dated evidence, and every number in this
documentation carries a label saying whether it is a goal or a result.

## Where to go next

- [Getting started](getting-started.md) builds a working store.
- [Semantics contract](semantics.md) is the part worth reading before you
  depend on anything.
- [Reads and ownership](ownership.md) explains who owns returned bytes, and the
  one hazard that zero-copy reads carry.
- The driver pages say what each remote backend can and cannot do, and where
  the evidence for each claim is: [Redis on rueidis](drivers/redis.md),
  [Redis on go-redis](drivers/goredis.md), [memcached](drivers/memcached.md)
  and [etcd](drivers/etcd.md).
