# Architecture

Four layers, and the whole design is about what each one is allowed to know
about the others.

```
            your code
                │
    ┌───────────┴───────────┐
    │  wrappers             │   retry, breaker, failover, loader, sharded,
    │  (middleware/*)       │   mirror, tiered, slog, otel, prometheus,
    └───────────┬───────────┘   validate — and Typed, Prefix, emulate
                │
    ┌───────────┴───────────┐
    │  the portable         │   Store: Get, Set, Delete
    │  interface (root)     │   + ~30 optional interfaces
    └───────────┬───────────┘   + a Descriptor per store
                │
    ┌───────────┴───────────┐
    │  drivers              │   memory (two engines), file, null,
    │                       │   redis, goredis, memcached, etcd
    └───────────┬───────────┘
                │
            the backend
```

## The portable interface is three methods

`Store` is `Get`, `Set` and `Delete`. That is deliberate: anything larger cannot
be implemented faithfully by every backend, and anything a backend cannot do
faithfully does not belong in the interface everything shares.

Everything else — batches, counters, scans, watches, conditional writes,
compare-and-swap, transactions, existence checks, sizes, images — is an
**optional interface**. A store implements exactly what it can honour, and a
store that has the method honours it.

So a capability a backend lacks is a method that is not there, which a caller
discovers with a type assertion at compile-time shape rather than an error at
run time:

```go
store := memory.NewBalanced(memory.Config{})

if scanner, ok := iqkvs.FeaturesOf(store).Scanner(); ok {
	for key, err := range scanner.Keys(ctx, iqkvs.ScanOptions{Limit: 100}) {
		if err != nil {
			log.Fatal(err)
		}
		_ = key
	}
}
```

## The descriptor is how differences stay visible

Every store answers `Descriptor()` with the full, honest description of itself:
which capabilities it has and at what support level, its retention, durability,
consistency, atomicity, ordering and expiration model, its TTL resolution, what
its scans and watches guarantee, and its limits.

It performs no I/O and does not change over a store's lifetime. Fields that
depend on live backend configuration are settled once, by a bounded read-only
probe at open time, and reported as `Unknown` when probing was disabled or
refused.

That object is what makes the rest of the design work:

- `iqkvs.Require` turns "this backend cannot do what my program needs" into an
  error at startup.
- `middleware/validate` enforces the store's own declared limits before a
  request leaves the process.
- The [capability matrix](capabilities.md) is generated from it rather than
  written.
- The conformance suite reads it and tests what it finds, so a capability
  claimed and not honoured is a failing test.

## Wrappers are stores

A wrapper takes a store and returns a store, so it composes with everything and
nothing knows it is there. What makes them trustworthy is one rule: **a wrapper
never forwards a capability it cannot serve, and never claims one it invented.**

No wrapper here embeds a store, because embedding promotes every method of the
embedded value and a caller's type assertion would then reach the inner store
with the wrapper bypassed. Each one re-implements what it forwards through a
feature set computed at wrap time, and a gate runs the conformance suite and a
descriptor-consistency check over every wrapper constructor in the repository.

A wrapper may drop a capability, downgrade a support level, weaken a guarantee
or narrow a limit. Nothing strengthens: an attempt to publish a guarantee
stronger than the store underneath panics at construction rather than misleading
a caller for the life of the process.

[Wrappers](middleware/index.md) has the list and the ordering advice.

## Modules, and why there are so many

The root module has **zero third-party dependencies**, tests included. Each
driver, each codec and each wrapper that needs a dependency is a module of its
own, so a program links what it uses:

| Module | Depends on |
|---|---|
| `github.com/iqhive/iqkvs` | nothing |
| `.../driver/redis` | rueidis |
| `.../driver/goredis` | go-redis |
| `.../driver/memcached` | gomemcache, for one of its four protocols |
| `.../driver/etcd` | etcd's client |
| `.../middleware/otel` | OpenTelemetry |
| `.../middleware/prometheus` | the Prometheus client |
| `.../codec/msgpack`, `/proto`, `/cbor` | their encoders |
| `.../legacy`, `.../middleware/{retry,breaker,…}` | nothing |

A synthetic consumer is built in CI to prove the first row: a program that uses
only the memory store has exactly two lines in its module graph.

Code two modules need lives in the root's `internal/`, which a nested module may
import because Go's internal rule is about import paths and every module here
shares the prefix. An exported helper would be a contract for ever; an internal
one is not.

## The memory engines

Two, because one shape cannot win at both ends of the read-to-write ratio.
`NewReadMostly` has a read path with no lock and no shared memory write, which
is what lets reads scale across cores; `NewBalanced` gives some of that up for
cheaper writes. Each has a bounded variant that evicts.

[Choosing an engine](choosing-an-engine.md) has the crossover and how to find
yours.

## Where the rules are enforced

Nothing above is a convention:

- `make verify` runs formatting, vet, lint, the unsafe-confinement check, the
  dependency allowlists, the tracked-binary check, the module tidy check, the
  dependency-free-root consumer check, race tests under every build tag, the
  allocation, inlining, layout and escape gates, the generator drift checks and
  a benchmark smoke run.
- `unsafe` appears in one package, `internal/unsafeutil`, and a checker fails
  the build anywhere else.
- Every performance number in every Markdown file either sits in a
  generator-owned region or carries a label saying whether it was measured,
  inherited or is a target.
- Every Go block in this documentation compiles and vets.
