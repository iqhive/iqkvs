# iqkvs

<p align="center">
  <img src="docs/hero.svg" width="836" alt="Animated iqkvs terminal: an uppercase IQKVS hexadecimal wordmark resolves, real store operations return a greeting and an explicit miss, and a ReadMostly snapshot retains its value as the live store changes. Ends with the project card and IQ Hive logo.">
</p>

**Portable storage with explicit backend guarantees.**

<!-- badges: filled in when the repository is public and CI is running -->
[![CI](https://github.com/iqhive/iqkvs/actions/workflows/ci.yml/badge.svg)](https://github.com/iqhive/iqkvs/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/iqhive/iqkvs.svg)](https://pkg.go.dev/github.com/iqhive/iqkvs)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

> **Status: v0.9.1, pre-v1.** The API is `v0.x` and may still change before
> v1.0, under the promise in [docs/versioning.md](docs/versioning.md#before-v1).
> Performance defaults remain provisional. No retained benchmark run currently
> qualifies a reference machine or establishes comparative performance.
>
> Shipping: the portable core, the conformance and fuzzing toolkit, the
> in-memory engines, eleven drivers, codecs, wrappers and middleware, the
> connection-string registry, `cmd/iqkvsctl` and the incumbent migration
> adapter. Tiered write-back is an experiment. The changelog's
> [known limitations](CHANGELOG.md#known-limitations) say what does not work
> yet, and the plan tracks the road to v1.0.

`iqkvs` is a key-value storage library for Go: one small interface over
in-process engines, Redis/Valkey, memcached, etcd, embedded stores and cloud
stores, with capability metadata that tells you exactly what each backend can
and cannot do. Think `database/sql` for key-value stores, whose in-memory
engines are themselves built to lead their category.

## Install

```sh
go get github.com/iqhive/iqkvs@latest
```

That is the API and the in-memory engines, which need nothing outside the
standard library. The drivers, the middleware and the codecs beyond the
built-in ones are modules of their own, so a program pulls in only the
clients it uses:

```sh
go get github.com/iqhive/iqkvs/driver/redis@latest
```

It needs Go 1.27 or later on a 64-bit platform; [Stability and Go
support](#stability-and-go-support) says why.

## Quick start

<!-- snippet:example_readme_test.go#quickstart -->
```go
	ctx := context.Background()

	store := memory.NewReadMostly(memory.Config{ExpectedEntries: 1 << 20})
	defer iqkvs.Close(store) //nolint:errcheck // closing an in-memory store cannot fail

	if err := store.Set(ctx, "greeting", []byte("hello")); err != nil {
		log.Print(err)
		return
	}

	value, found, err := store.Get(ctx, "greeting")
	if err != nil {
		log.Print(err)
		return
	}
	fmt.Println(found, string(value))
```

The full program, with imports, is `Example_quickStart` in
[example_readme_test.go](example_readme_test.go). This block is compared against
it in CI, so the documentation cannot drift from code that compiles.

## Why

- **No abstraction tax.** The in-memory engines are the point, not a fallback:
  zero-allocation immutable, append and `View` read paths, and no reader lock or
  shared-memory write on the ReadMostly read path.
- **Honest portability.** Backend differences are exposed through a descriptor
  (retention, durability, consistency, atomicity, expiration model, ordering,
  scan and watch behaviour, limits), never silently erased. An unsupported
  atomic operation is never emulated with a process-local mutex over a remote
  store.
- **Evidence, not adjectives.** No release without benchmarks; no performance
  claim without raw, reproducible, dated data.

## The same code on Redis

```go
store, err := redis.Open(ctx, redis.Config{Addrs: []string{"localhost:6379"}})
```

Business logic that accepts `iqkvs.Store` does not change and does not import
the driver.

## When not to use it

Not a database server, ORM or query language. No indexes, no cross-key
transactions beyond native backend support, no distributed replication of the
memory engines, no wire protocol server, no hidden retries or logging, no
automatic infrastructure provisioning, and no authorization boundary
(key prefixing is not security).

## Choosing an engine

| Engine | Target read:write | Read path | Write cost | Use for |
|---|---|---|---|---|
| `memory.NewReadMostly` | around 100 000:1 | one atomic load and one lookup, no lock, no shared write | replaces a shard | configuration, feature flags, identifier lookups |
| `memory.NewBalanced` | around 10:1 | a read lock, which is itself a shared write | independent of size | sessions, rate limits, deduplication |

Two engines rather than one adaptive engine, because an engine that switched
between these would introduce a pause nobody asked for at a moment nobody
chose. The crossover between them is a measurement and will be published as
one; until then, pick by the ratio your workload actually has, which
`Stats().ObservedReadWriteRatio` will tell you.

## Capability matrix

Every store this repository ships describes itself, and this table is that
description rather than a summary of it. A capability is what the store
performs and the level beside it is how: a caller who needs an indivisible
multi-key write reads the level, and `middleware/validate` and `Require` refuse
a store that does not have it rather than letting the call fail later.

<!-- benchtable:matrix:capabilities -->
What each store performs, taken from its own descriptor. `✓` is the backend's own operation; `✓ strong` and `✓ weak` are ones this library composes, keeping the atomicity guarantee or not; `?` is a field only the server can settle that nobody has; `–` is an operation the store does not perform.

| Capability | `memory.NewReadMostly` | `memory.NewBalanced` | `driver/file` | `driver/bbolt` | `driver/pebble` | `driver/bigtable` | `driver/nats` | `driver/firestore` | `null` |
|---|---|---|---|---|---|---|---|---|---|
| TTL (resolution) | ✓ 1 ms, native-coarse | ✓ 1 ms, native-coarse | ✓ 1 s, native-coarse | ✓ strong 1 ms, logically-enforced | ✓ strong 1 ms, logically-enforced | – | ✓ 1 s, native-coarse | ✓ strong 1 ms, logically-enforced | ✓ 1 ns, native-exact |
| Exists / Batch / AtomicBatch | ✓ / ✓ / ✓ | ✓ / ✓ / ✓ | ✓ / ✓ / – | ✓ / ✓ / ✓ | ✓ / ✓ / ✓ | ✓ / ✓ / – | – / – / – | ✓ / ✓ / ✓ | ✓ / ✓ / – |
| Create/Replace / CAS / Version | ✓ / ✓ / ✓ | ✓ / ✓ / ✓ | ✓ / ✓ / ✓ | ✓ / ✓ / ✓ | ✓ strong / ✓ strong / ✓ strong | ✓ / ✓ / – | ✓ / ✓ strong / ✓ | ✓ strong / ✓ strong / ✓ strong | – / – / – |
| Counter (encoding) | ✓ decimal-ascii | ✓ decimal-ascii | ✓ decimal-ascii | ✓ decimal-ascii | ✓ strong decimal-ascii | ✓ native | ✓ strong decimal-ascii | ✓ strong decimal-ascii | – |
| Swap | ✓ | ✓ | ✓ | ✓ | ✓ strong | – | ✓ strong | ✓ strong | – |
| View / Append / GetString | ✓ / ✓ / ✓ | ✓ / ✓ / ✓ | ✓ / ✓ / ✓ | ✓ / ✓ / ✓ | ✓ / ✓ / ✓ | – / ✓ / – | – / – / – | – / ✓ / – | – / – / – |
| Scan (ordered / snapshot) | ✓ (ordered –, snapshot ✓) | ✓ (ordered –, snapshot –) | ✓ (ordered –, snapshot –) | ✓ (ordered ✓, snapshot –) | ✓ (ordered ✓, snapshot ✓) | ✓ (ordered ✓, snapshot –) | ✓ (ordered –, snapshot –) | ✓ (ordered ✓, snapshot ✓) | ✓ (ordered –, snapshot –) |
| Watch tier (Prev) | complete-while-connected (✓) | complete-while-connected (✓) | – | – | – | – | revisioned (–) | – | – |
| Snapshot / Image | ✓ / ✓ | – / ✓ | – / – | – / – | ✓ / – | – / – | – / – | – / – | – / – |
| Txn | – | – | – | ✓ serializable | – | – | – | ✓ serializable | – |
| Len / Bytes / Clear / Flush | ✓ / ✓ / ✓ / ✓ | ✓ / ✓ / ✓ / ✓ | ✓ / ✓ / ✓ / ✓ | ✓ / ✓ / ✓ / ✓ | ✓ / ✓ / ✓ / ✓ | – / – / – / – | – / – / – / – | ✓ / ? approx / – / – | ✓ / ✓ / ✓ / ✓ |
| Retention / Durability | no-eviction / process-local | no-eviction / process-local | no-eviction / fsynced | no-eviction / fsynced | no-eviction / fsynced | backend-configured / replicated | no-eviction / volatile | no-eviction / replicated | may-evict / volatile |
| Consistency | process-linearizable | process-linearizable | process-linearizable | process-linearizable | process-linearizable | linearizable | linearizable | linearizable | process-linearizable |
| Tier | root module | root module | root module | 2 | 2 | 2 | 2 | 2 | root module |

Every cell is generated from the store's own descriptor, and `–` means the
store does not perform the operation rather than that nobody has looked.

`memory.NewReadMostly`, `memory.NewBalanced`, `driver/file`, `driver/bbolt`, `driver/pebble`, `driver/bigtable`, `driver/nats`, `null` are opened when this table is generated, so their columns are as current as the commit.

The remote drivers cannot be: several of their fields are answers a server gave,
which section 4 has a probe fill in at `Open`, and a store opened without one
reports them as unknown. Each of these columns is therefore a descriptor
captured against the pinned integration stack and committed. Refreshing one means
starting `dev/integration/compose.yml`, exporting the addresses `make integration`
sets, and running `go run ./dev/tools/cmd/benchtables --capture`:

| Column | Captured | Backend |
|---|---|---|
| `driver/firestore` | 2026-12-13T07:03:08Z | `gcr.io/google.com/cloudsdktool/google-cloud-cli@sha256:3294e8a543de846703594a8a89bfe009e0e9ffbdd2e495d00133f3de14cabcc0` |

A capture is a photograph. Between one and the next, a driver can change what it
says about itself and no check that runs without a backend will notice, so a
change to a driver's descriptor is a change that owes a capture.
<!-- /benchtable -->

## A persistent store with no dependencies

`driver/file` keeps each value in its own file, written to a temporary name,
flushed, and renamed into place, so a value is either wholly there or wholly
absent after a crash. It needs nothing beyond the standard library.

```go
store, err := file.Open(ctx, file.Config{Dir: "/var/lib/app/kv"})
```

It is not a database. There is no journal and no compaction, every write costs
a flush, and one directory belongs to one process at a time. It is a good fit
for configuration, small caches that must survive a restart, and test fixtures,
and a poor one for anything with a write rate. The descriptor and the package
documentation say so.

## Typed values and wrappers

<!-- snippet:example_codec_test.go#typedAndScoped -->
```go
	typed := iqkvs.Typed(store, codec.JSON[session]())
	scoped := namespace.Prefix(store, "app:")
```

A typed store costs the capabilities its codec invalidates, and says which:
[Codecs and typed values](docs/codecs.md) has the list and the reasons.

Wrappers compose and rebuild their capability metadata; a wrapper never
silently drops or invents a capability.

`middleware/validate` applies the store's declared limits before a request
leaves the process, so an oversized key fails in your own goroutine with a
message naming its length and the limit, rather than after a round trip.
Turning on its portable rules is how you say that this code has to keep working
when the backend changes.

## Plugging in a logger

The core and the drivers log nothing by default and start no telemetry
goroutines. When you want lifecycle logging, hand a driver a `*slog.Logger`;
any `slog` handler works.

```go
logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
store, err := redis.Open(ctx, redis.Config{
	Addrs:  []string{"localhost:6379"},
	Logger: logger, // lifecycle events only: open, health check, probe, close
})
```

With [`github.com/iqhive/iqlog`](https://github.com/iqhive/iqlog), use its own
`SlogHandler`; no adapter is needed:

<!-- snippet:examples/logging/main.go#handler -->

```go
	log := iqlog.MustNew(iqlog.Config{Format: iqlog.FormatJSON, Writer: os.Stdout})
	logger := slog.New(log.SlogHandler())
```

Per-operation logging is a wrapper rather than an option, so a program that does
not want it does not link it. `middleware/slog` logs one record per operation at
a level you choose, and records no key and no value unless you supply an
explicit sanitizer:

<!-- snippet:examples/logging/main.go#operations -->

```go
	logged := kvslog.Wrap(store, logger,
		kvslog.WithLevels(slog.LevelInfo, slog.LevelWarn),
		kvslog.WithKeySanitizer(func(key string) string {
			// A bucket rather than the key. A label or an attribute carrying
			// the key itself is one time series or one field per key, which is
			// how a telemetry backend is brought down.
			if len(key) > 0 && key[0] == 's' {
				return "session"
			}
			return "other"
		}),
	)
```

`middleware/otel` and `middleware/prometheus` publish the same operations as
spans and metrics, on the same terms.

The whole of the above is one program in [`examples/logging`](examples/logging).

## Benchmarks

<!-- benchtable:release:headline -->
_No retained benchmark artifact is configured for suite "release", cell "headline"._

Performance figures require a retained benchmark run and raw output before publication.
<!-- /benchtable -->

Comparison tables require retained raw benchmark runs. The table above
remains unavailable until those runs are supplied.

## Ownership, TTL and consistency

| API | Ownership of returned bytes |
|---|---|
| `Get`, `GetMany`, `GetVersioned` | Copy. Caller owns and may mutate. |
| `Scan`, `Iterator.Value()`, `Event.Value` | Copy, caller-owned, valid indefinitely. |
| `Append(dst)` | Appended into `dst`; caller owns the result. |
| `View(key, fn)` | Borrowed for the duration of `fn` only. |
| `GetString`, `LoadString` | Immutable string, may alias store memory. |

TTL is strictly positive on TTL-bearing calls, a persistent write clears any
previous TTL, and rounding is always up, never earlier than requested.

## Stability and Go support

`v0.x` until the API freeze; [docs/versioning.md](docs/versioning.md) says
what may change before v1 and what will not. Go support follows the latest two
stable release families; the root module declares the older supported release.

**64-bit platforms only.** The engines pack their entries against a 64-bit
word and a 64-byte cache line, and the layout tests pin that packing. A 32-bit
build is refused: it fails with `undefined: iqkvs_requires_a_64_bit_platform`,
which says why, rather than with the constant overflows behind it. Byte order
is a different matter: big-endian targets are built and tested, because a
stored image written on one machine has to be readable on another.

## Production checklist

- Set a capacity bound (`MaxEntries`, `MaxLogicalBytes` or `CacheConfig.MaxCost`).
- Set explicit timeouts on every context.
- Use `iqkvs.Require` to assert the capabilities your code depends on.
- Keep scans bounded; `ScanOptions.Unbounded` is a documented anti-pattern.
- Turn TLS on for a remote backend (`rediss://`, `rediss-sentinel://`,
  `rediss-cluster://`, `memcacheds://`, `etcds://` or `Config.TLS`), and leave
  certificate verification on.

## Documentation, contributing, licence

- Design: [the design notes](docs/design.md)
- Drivers: [docs/drivers/](docs/drivers/), one page per remote backend, saying
  what it can and cannot do and where the evidence for each claim is
- Contributing: [CONTRIBUTING.md](CONTRIBUTING.md)
- Security policy: [SECURITY.md](SECURITY.md)
- Licence: Apache-2.0, see [LICENSE](LICENSE)

## Licence and trademarks

The first-party software in this repository is licensed under the
[Apache License, Version 2.0](LICENSE). Third-party components and any
files with separate licence notices remain subject to their respective
terms.

The Apache licence does not grant general permission to use IQ Hive
trademarks. See [Trademarks](TRADEMARKS.md).

See [Contributing](CONTRIBUTING.md) for contribution terms and guidance.
