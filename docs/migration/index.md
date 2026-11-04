# Migration guides

One page per thing people arrive from. Each says what the API becomes, what
changes in behaviour, and what to check before switching.

| From | Guide | What it is |
|---|---|---|
| IQ Hive's earlier internal key-value package | [the incumbent](incumbent.md) | the interface this library replaces, with an adapter and a [quirk register](quirks.md) |
| `github.com/patrickmn/go-cache` | [go-cache](go-cache.md) | the in-memory cache the incumbent runs on |
| `github.com/dgraph-io/ristretto/v2` | [ristretto](ristretto.md) | a cost-based cache with an admission policy |
| `github.com/maypok86/otter/v2` | [otter](otter.md) | a windowed TinyLFU cache |
| `github.com/eko/gocache/lib/v4` | [gocache](gocache.md) | an abstraction over other stores |
| `github.com/philippgille/gokv` | [gokv](gokv.md) | an abstraction over other stores |
| a Redis or memcached client you call directly | [direct clients](direct-clients.md) | `go-redis`, `rueidis`, `gomemcache` and the rest |
| `sync.Map` and `map` + `sync.RWMutex` | [sync.Map](sync-map.md) | the standard library |

The incumbent's is the only one with an adapter behind it. The rest are prose:
the APIs are different enough that a mechanical shim would be a worse thing to
maintain than the rewrite.

## What every one of these has in common

Three changes turn up in all of them, and they are the ones to plan for:

**A context on every call.** None of the libraries above takes one. Every method
here does, and a context cancelled before the call never reaches the backend.
That is usually the largest diff in the migration and the one worth doing first,
because it is mechanical.

**A miss is `(value, found, err)`.** Not a nil value, not a sentinel error, not
a second boolean meaning something slightly different. Code that tested a miss
some other way is the code to look at hardest.

**Capabilities are asked for, not assumed.** `iqkvs.Require` at startup says
what your program needs, and a backend that cannot do it fails there rather
than at the first call.

## What the numbers say

The [benchmark guide](../benchmarks/index.md) explains how to run a comparison
and record the machine, versions and results.

The competitor lock pins a version for each library and, where one is published,
a release date, so a reader can see for themselves whether a library is still
maintained rather than take it on trust. Each guide names the version its
description was written against.
