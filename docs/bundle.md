# The standard bundle

`drivers/standard` opens a store from a connection string with every shipped
driver already registered:

```go
import "github.com/iqhive/iqkvs/drivers/standard"

store, err := standard.Open(ctx, os.Getenv("CACHE_URL"))
```

One import, and a program that does not want to know which drivers exist does
not have to.

## What it costs

Importing it links every client below it: rueidis, the memcached client, the
etcd client and their transitive dependencies. That is the trade, and it is
stated here rather than discovered by somebody looking at a binary.

| In the bundle | From |
|---|---|
| `redis`, `rediss`, `redis-sentinel`, `rediss-sentinel`, `redis-cluster`, `rediss-cluster` | `driver/redis`, on rueidis |
| `memcached`, `memcacheds` | `driver/memcached` |
| `etcd`, `etcds` | `driver/etcd` |
| `file` | `driver/file`, in the root module |
| `memory` | the two memory engines, in the root module |
| `null` | the null store, in the root module |

The last three cost the graph nothing, because they are in the root module. They
are also what lets a program built on this bundle be tested with no container
running.

A program that wants one backend imports that driver and calls its constructor.
Explicit constructors remain the primary mechanism and always will; this is the
convenience, and section 26 asks only that it be a considered choice rather
than a trap.

## It hands back a registry rather than filling the shared one

```go
registry := standard.Registry()
store, err := registry.Open(ctx, "redis://cache:6379/0")
```

`standard.Registry()` returns a **new** registry each call and touches
`dsn.Default()` not at all, so a program that imports this package and nothing
else still finds the shared registry empty. That is asserted by a test rather
than intended.

It is also the only shape available. `driver/redis` and `driver/goredis` claim
the same four schemes; a registry refuses a scheme already taken, because
otherwise which one answered would depend on initialisation order; and the two
`register` subpackages consequently panic against each other. A bundle that
filled the shared registry would be choosing one of them for every program in
the process, including the ones that had chosen the other.

For the same reason the bundle imports no `register` subpackage. Every one of
those registers into `dsn.Default()`, and reaching this bundle's schemes through
a package-level side effect is the thing it exists to avoid.

## Which Redis driver answers `redis://`

`driver/redis`, on rueidis.

the Redis client choice is the record and this page does
not re-argue it. The reason that does not depend on a benchmark machine is
feature completeness: the compare-and-swap strategies, the watch and the
client-side cache exist only there. That record is provisional and this choice
inherits the word.

`driver/goredis` is not deprecated, is held to the same conformance suite and
the same descriptor, and existing ownership of the go-redis client is a
permanent and valid reason to use it. A program that wants it builds its own
registry:

```go
registry := dsn.NewRegistry()
registry.MustRegisterGrammar(goredis.OpenDSN, goredis.DSNGrammar())
```

or gives it schemes of its own choosing, which is what a program running both
clients has to do anyway.

## The record

the module and registry layout covers the
multi-module layout and the four construction mechanisms. The bundle is the
fourth of the four, and until this phase it did not exist, so the decision
point's own criterion was unmet whatever the record said.
