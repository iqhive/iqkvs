# Wrappers

A wrapper is a store that holds another store. It implements the same
interfaces, so a caller cannot tell one from a driver by its type, and it
publishes a descriptor of its own, so a caller can tell exactly what it changed.

There are eleven in this repository, and they compose in any order that makes
sense:

| Wrapper | Where it lives | What it does |
|---|---|---|
| [`validate`](https://pkg.go.dev/github.com/iqhive/iqkvs/middleware/validate) | `middleware/validate` | refuses a request that breaks the store's declared limits before it leaves the process |
| [`retry`](retry.md) | `middleware/retry` | tries again, on the failures that may be tried again and no others |
| [`breaker`](breaker.md) | `middleware/breaker` | stops calling a backend that is failing, and finds out when it recovers |
| [`failover`](failover.md) | `middleware/failover` | sends calls to a second store when the first stops answering |
| [`loader`](loader.md) | `middleware/loader` | fills the store from a function when a read misses |
| [`sharded`](sharded.md) | `middleware/sharded` | spreads keys over several independent backends by consistent hashing |
| [`mirror`](mirror.md) | `middleware/mirror` | writes to two stores and reads from one |
| [`tiered`](tiered.md) | `middleware/tiered` | puts a cache in front of a store |
| [`slog`](slog.md) | `middleware/slog` | logs one record per operation |
| [`otel`](otel.md) | `middleware/otel` | traces and measures with OpenTelemetry |
| [`prometheus`](prometheus.md) | `middleware/prometheus` | publishes Prometheus metrics |

Three more wrappers live in the root module, because they need no dependency
and a program that uses one should not take a module for it: `iqkvs.Typed`,
`namespace.Prefix` and `emulate.Wrap`.

Each is its own module, so a program links the wrappers it uses and nothing
else. There is no plugin registry, no `init` that installs anything, and no
global state: a wrapper is a function that takes a store and returns a store.

## The rule every wrapper here follows

**A wrapper never forwards a capability it cannot serve, and never claims one
it invented.**

That is easy to say and easy to get wrong, and getting it wrong is silent. A
wrapper that embeds the store it wraps inherits every method of it, so it
satisfies every optional interface the inner store satisfies whether or not the
wrapper handles that method — and a caller who type-asserts gets the inner
store's behaviour with the wrapper bypassed. A namespaced store that forwards
`Scan` this way enumerates the whole backend; an encrypting store that forwards
`CompareAndSwap` this way compares ciphertext with plaintext.

So no wrapper in this repository embeds a store. Each one re-implements every
interface it forwards, through a feature set computed once at wrap time:

<!-- fragment: the line every wrapper writes, in its constructor -->

```go
s.features = iqkvs.FeatureSetOf(s).Without(^s.desc.Capabilities)
```

`iqkvs.FeaturesOf` then reports what the wrapper can actually do, and
`iqkvs.CheckDescriptorConsistency` reports a disagreement between the
descriptor and the methods. A gate in `dev/wrappers` runs both over every
wrapper constructor in the repository, and a rule in `kvtest` reads the source
to find a constructor nobody added to that table.

## What a wrapper does to a descriptor

Four things, and a wrapper does at most these:

- **Drop** a capability it cannot serve. A prefix wrapper drops nothing; an
  encrypting codec drops the comparisons that would compare ciphertext.
- **Downgrade** a support level. A composed batch is `EmulatedWeak` where the
  backend's own was `Native`.
- **Weaken** a guarantee. A tiered store's consistency is no stronger than
  `Eventual`, because a read may be served from a stale cache.
- **Narrow** a limit. A namespace shortens the longest key a caller may use by
  the length of the prefix.

Nothing strengthens. `iqkvs.ApplyRebuild` enforces that: a wrapper that tries to
publish a guarantee stronger than the store it wraps panics at construction
rather than misleading a caller for the life of the process.

## Ordering

Wrappers compose, and the order decides what each one sees:

```go
import (
	"github.com/iqhive/iqkvs/middleware/breaker"
	"github.com/iqhive/iqkvs/middleware/retry"
	"github.com/iqhive/iqkvs/middleware/validate"
)

inner := memory.NewBalanced(memory.Config{})
store := validate.Wrap(retry.Wrap(breaker.Wrap(inner)))
defer iqkvs.Close(store)
```

Read that outside in. `validate` refuses a bad request before anything else
sees it, which is the point of having it: a key that is too long fails in the
caller's own goroutine, not after a round trip and three retries. `retry` sits
above `breaker`, so a retry is refused once the breaker is open rather than
counting against it. `breaker` sits closest to the backend, so what it counts
is the backend's own failures.

Instrumentation goes where you want the numbers measured. Outside `retry`, a
span covers every attempt; inside it, one span per attempt. Neither is wrong
and the difference is invisible in a dashboard, so pick one and write it down.

## Closing

`iqkvs.Close(store)` closes a store if it owns anything and does nothing if it
does not, so a caller does not have to know which. A wrapper closes what it
opened and never what it was handed: a wrapper given two stores closes neither,
because the caller that opened them is the one that knows when they are
finished with. the composite publishing rules are where that was decided and what it
rejected.
