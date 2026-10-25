# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html). Each
module in this repository is versioned and tagged independently; entries name
the module when the change is not in the root.

## [0.9.1] - 2026-10-25
The first public release, including the source changes from the internal
0.8.x milestones. Version 0.9.0 was reserved and not released. This entry is
a cumulative public-release overview; its feature inventory includes
components introduced in earlier milestones.
Changes to the repository's own tooling, marked (dev), follow this entry
rather than sit in it, so that its release notes fit the length GitHub
accepts.


### Known limitations



### Added



### Changed

- The licence stays Apache-2.0. `NOTICE` is one copyright line, `TRADEMARKS.md` says how
  IQ Hive's marks may be used, and `CONTRIBUTING.md` states the contribution terms.
- `legacy`: `ParseRedisLocation` removes the `tls://` prefix before it looks for the
  password, so a `tls://` location always has `UseTLS` set. `tls://host` is `host:6379` with
  TLS and no password, where the incumbent dialled `tls:/` in plaintext with `host` as the
  password, and `tls://host/pw` gets the default port the incumbent never appended. Every
  location the incumbent parsed correctly gives the incumbent's result. Q-13 moves to the
  register's "Not preserved" table (the TLS location rule, which supersedes part of the legacy adapter's open questions). A caller
  whose server did not actually speak TLS now gets a handshake error instead of a
  plaintext connection.
- The XXH3 candidate for criterion 3 is gone from `internal/hash`, removed for its licence (it
  was transcribed from the BSD-licensed xxHash) rather than for anything the bake-off
  found, and `hash.IQHash`, a port of a pre-release commit of `github.com/iqhive/iqhash`
  (`04c3a78`, IQ Hive Limited; not v1.0.0, whose digests differ) whose digests are that
  commit's for every seed, pinned by that commit's vectors, takes its place with
  `NewIQHash` and `NewIQHashSeeded`.
  `hash/maphash` stays the default. The hash suite's second candidate is now `iqhash`, so
  older results carry `hasher=xxh3` rows, and B-MEM-01 has not yet measured the port
  (the hash encoding's amendment of 2026-09-30). The shared read helpers slice each word out of the
  key before assembling it, so wyhash and mix64 pay one bounds check a read rather than
  one a byte, with no digest moving.
- `codec/compress` and `codec/aead` `Apply` refuse a value larger than `WithMaxDecoded`
  with `codec.ErrTooLarge`; such a value was written and then refused on every read. Snappy
  refuses a value over 4 GiB rather than panicking. `codec.Gob`, `codec/msgpack`,
  `codec/cbor` and `codec/proto` refuse to write, with `iqkvs.ErrInvalidArgument`, a value
  nested past the depth their decoders read; a type that bounds its own depth is not
  walked. `codec/cbor` reads up to the library's maximum number of elements and pairs
  rather than its default of 131,072.
- `codec/msgpack` and `codec/cbor` refuse to write, with `ErrInvalidArgument`, a map whose
  key type is an interface holding an array or struct key, and in CBOR two keys that encode
  alike; they wrote such values and refused them on every read. A type that holds an
  interface anywhere, such as `any` or `map[string]any`, is decoded once after it is
  encoded; a type that holds none pays nothing. the codec contract and the design say `aead`
  authenticates the key identifier, with an amendment on why the store key is not bound.
- One maintainer's approval merges a change, from a core owner for core packages
  (`CONTRIBUTING.md`).
- the codec contract and the code state the same four capability-dropping rules. The record gains
  the two the code applied that it did not name, borrowed reads and images; "mark swap and
  scan values as decoded-only" is restated as the behaviour it is; and the logical value
  limit goes the code's way, because an encoder over an arbitrary type cannot state its
  overhead or its worst-case expansion. The record stays provisional.
- `GetResult`, `ScanEntry`, `SetItem`, `VersionedValue`, `Event` and `Tx` are aliases of
  the generic types `TypedResult`, `TypedEntry`, `TypedItem`, `TypedVersionedValue`,
  `TypedEvent` and `TypedTx` over `[]byte`. Existing code that uses them is unaffected.
- Breaking for typed callers: `TypedStore.GetMany` takes a destination slice and appends
  to it, `SetMany` takes `[]TypedItem[T]` rather than a map and carries a TTL per item,
  and `GetVersioned` returns a `TypedVersionedValue[T]`.
- `iqkvs.MapKeys` implements batch, atomic batch, conditional writes, versions, value
  compare-and-swap, swap, view, transactions, flush and the whole expiry family, and
  watch for a mapper that can map back. Len, bytes and clear are dropped, because the
  store underneath may hold keys the mapper never produced. Batch reads return the
  caller's keys. A scan applies the caller's prefix and limit after mapping back, refuses
  a range or a reverse enumeration, and no longer claims an order.
- `iqkvs.DefaultTTL` implements every capability it advertises, applies the default on
  every path that writes, and drops images, because loading one would restore permanent
  entries through a path the default never sees.
- `iqkvs.IntersectDescriptors` names the combination rather than its first member, takes
  the coarsest expiry resolution, the largest minimum and the smallest positive maximum,
  and keeps a revision only where every member states the same one. A `Rebuild` that
  drops expiry clears the expiry claim with it.
- the driver report's eleventh item holds a driver's published figures to the newest campaign in
  the tree rather than to the version the compatibility manifest is preparing, which
  cannot be measured until its code is settled. The release gate refuses what the release
  owes, from the results directory the tag names.
- `codec.JSON` documents what it does to a string that is not valid UTF-8:
  `encoding/json` replaces each invalid byte with U+FFFD, so the write and the read
  succeed and the string that comes back is not the string that went in. It is the one
  codec in this repository that changes a value without reporting it, and a test pins
  that.
- Every module and the compatibility manifest name `v0.9.1`, the first public release.
- `kvtest.Contract.Ordered` is now read from `CapOrderedScan` instead of `Scan.Ordered`, so
  the range and reverse-walk conformance cases hold a store to the capability `Require`
  checks.
- Breaking for a caller that asked for a range from a store with no order: the memory
  engines at their default (`Config.OrderedScan` off), `iqkvs.MapKeys` and
  `middleware/sharded` refuse a range (`ScanOptions.Start` or `End`) with `ErrUnsupported`,
  and `middleware/sharded` also refuses a reverse walk. They used to answer: the memory
  engines filtered by the bounds and answered in the order the table walked, `MapKeys`
  filtered after mapping back, and `sharded` passed the range or reverse walk to every
  member and joined the parts. A range with no order has no first key, so a limited range
  was an arbitrary part of it. Ask for a prefix instead, or use a store that publishes
  `CapOrderedScan`.
- Breaking for a caller that resumed an enumeration through `middleware/failover`: the pair
  publishes no resumable enumeration (`Scan.Resumable` false), whatever its two stores
  publish, and refuses every `ScanOptions.Cursor` with `ErrUnsupported` before either store
  sees it. A cursor belongs to the store that produced it, the pair hands out none, and the
  store current when a cursor is used can be the other one. The cursor used to go to
  whichever store was current, so after a switch-over one taken from the primary reached the
  secondary, which refused it (Pebble and the file store do) or read it as a position in its
  own keys (etcd does).
- `kvtest`'s reference model, and `kvtest.Fake`, which is built on it, publish no resumable
  enumeration and refuse a cursor with `ErrUnsupported` through `Keys`, `Scan` and
  `NewIterator`, `NewIterator` when it is created. The model claimed one, took any cursor and
  began the walk again from the start, so a caller resuming got the first page again with no
  error.
- `kvtest`'s `RangeBounds` asks an ordered store for the first two keys of a range as well as
  the whole range, through `Keys`, `Scan` and `NewIterator`, and `ReverseNeedsAnOrder` asks
  for its reverse walk through all three. Two kinds of store passed the suite before and fail
  it now: one that counted a range's limit from the start of the keyspace, and one whose
  `Scan` or `NewIterator` answered a range or reverse walk that its `Keys` refused. Its
  failure messages give counts and positions rather than keys.
- `middleware/tiered`: each change the tier makes to one key's L1 entry (a write's L1
  write, a fill, the removal after an operation on L2 alone, an expiry call, an
  `Invalidate` or a feed's event) is made under one of 256 striped locks, so it waits for
  any other such change in the same stripe for one L1 round trip. `Clear`, a feed's
  reset, lag, resync or failure, and `DeletePrefix` take each stripe's lock in turn.
  Write-back adds waits. A read that finds a write waiting takes the key's lock. One flush
  writes to L2 at a time, and `Flush`, `Clear`, a write at the limit and every operation
  that flushes before it asks L2 wait for a flush in progress until it ends or the
  caller's context does; `Close` waits for it to end. A `DeletePrefix` over an L1 that
  cannot delete by prefix holds every key's lock from its second flush to emptying L1,
  and no caller's context ends that wait except a reader's waiting to fill L1. No
  benchmark covers this shape, so the cost has not been measured.
- The definition of provisional now says the deciding benchmark has not run
  on an authoritative reference machine.
- The root test for `Version.String` requires versions whose tokens differ at every byte,
  at seven lengths from 1 to 4096 bytes, to render identically, so a rendering that
  printed the token in hex no longer passes.
- `middleware/otel` over the OpenTelemetry SDK's tracer refuses a call made with a nil
  context as `ErrInvalidArgument` and starts no span. The SDK's tracer used to start the
  span under `context.Background()` and hand the store that context, so the call went
  ahead and was spanned.
- `codec/msgpack` now refuses as corrupt these values, which it read before:
  - A map wrapped in an extension, where it is read into a map.
  - A value holding an extension registered with `RegisterExtDecoder` whose decoder starts
    reading its payload through the `Decoder`, unless the extension is a fixext1 whose
    byte is a fixint.

  Anything that reads a payload as bytes is read as before: timestamps, `Skip`, and
  extensions registered with `RegisterExt`.
- `codec/compress` reads the standard Snappy block format only, with the library's strict
  decoder. A block using S2's repeat-offset copy is refused; the lenient decoder read it,
  and with it five bytes describe sixteen megabytes. `Apply` writes standard Snappy, so
  nothing the transform wrote changes.
- `codec/compress` zstd returns `codec.ErrTooLarge`, where it returned `ErrCorrupt`, for
  three shapes:
  - a frame after the first, or behind a skippable frame, that states more than is left of
    the limit and no more than its blocks could produce;
  - a frame that states no size, whose window the decoder accepts, and that produces more
    than the limit by itself;
  - frames the decoder reads one at a time whose total passes the limit.
  
  Unchanged, and now documented:
  - The decoder accepts a window no larger than the limit or 512 MiB, whichever is
    smaller. A frame with a larger window is refused as corrupt before a block is read,
    whatever it would produce. This includes a frame the library's own streaming writer
    wrote with default settings, whose window was 8 MiB for 2 MiB of text, under a limit
    of 1 MiB.
  - A frame that states a size within what is left of the limit and produces more than
    that size is corrupt.
  
  Also changed: room for a frame's stated size is now made before the decoder reads the
  frame's header. So a frame that states its size, and whose header the decoder refuses
  for its window, a reserved bit or a dictionary ID other than zero, now costs room for
  that size before it is refused. That room is never more than its blocks could produce.
- `codec.Gob` now refuses as corrupt:
  - a value followed by bytes that state a message longer than they carry, though gob
    would not read them and this package never writes one;
  - a value nested more than 10,000 levels deep, counting the structs, arrays, slices,
    maps and interface values open at once, which `Encode` writes and gob reads;
  - a stream whose struct types would have gob compile decoders for more than 10,000 pairs
    of a struct type the stream defines and a Go struct type gob reads it into.
  


### Removed

- `legacy`: `ErrAmbiguousLocation` and `IsAmbiguousLocation`, which nothing returns any
  more. A location with no host is refused with the new `ErrNoHost`, which wraps
  `iqkvs.ErrInvalidArgument`, instead of becoming an address Go dials on the local machine
  (Q-24).

### Fixed





  Before, it answered every one of these as an unavailable backend worth retrying after a
  backoff. The descriptor note says so. A store underneath that was closed other than
  through the breaker is not seen.
- `middleware/breaker` judges the first failure a `Keys` walk or a `Scan` yields when it
  is yielded, before the caller sees it. It used to judge it when the walk ended, so a
  caller who cancelled its context on seeing the failure kept it from being counted.
- `middleware/sharded`'s `Watch` reports a context that has already ended with the
  context's own error. The order is: a closed router, then a nil context, then the ended
  context, all ahead of the refusal of a `FromVersion` and ahead of the merge. Before, it
  answered such a context with `ErrUnsupported` when a `FromVersion` was given. Without
  one, the merged feed could end with no error.
- `middleware/failover` leaves the recovery ping to a call whose context is live. A call
  made with a nil context, or with one the caller had already cancelled, used to claim the
  ping that returns the pair to its primary. At a primary that checks its context, that
  ping failed for the caller's reason, and a healed primary waited another interval. A
  context that ends while the ping is being made still spends it.
- `middleware/breaker`'s documentation had several things wrong. It now says:
  - `Close` and `Stats` go through in every state.
  - `Scan`, `Keys` and `Watch` are refused or let through when they are called, not when
    the sequence they return is ranged.
  - A walk called in half-open can reopen the breaker if a probe has closed it before the
    walk yields its first failure.
  - A probe that fails, with a live context, in a way that does not count closes the
    breaker.
- `driver/bigtable` and `examples` require `google.golang.org/grpc` v1.83.2 and
  `golang.org/x/text` v0.41.0. This fixes GO-2026-6443, GO-2026-6348 and GO-2026-5970,
  which govulncheck found reachable in each module on its own.
- `driver/etcd`: the credential test passes `go vet` against etcd client 3.7.2 as well as
  3.6.14.
- `driver/file`: `ConfigFromDSN` accepts a Windows drive path such as `file:///C:/data`,
  and a share. The crash test expects the stale lock that a kill leaves on Windows and
  reopens with `BreakStaleLock`.
- `kvtest`: on Windows, for a published value limit of 1 GiB or more, the driver report item 7
  records the value half as undecided instead of allocating past the limit. Watch
  conformance cases now wait ten seconds for an event.
- `kvtest`: the driver report's leak check (item 3, `CloseWithOperationsInFlight`) arms a timer
  before it first counts the process's descriptors, so the two descriptors the runtime's
  poller opens on the first timer are not counted as the store's under `-timeout 0`.
- `kvtest`: the driver report item 6 (`DescriptorIsConstantAndPerformsNoIO`) compares every read
  of the descriptor with the read before it rather than with the first. A difference
  across a write, a Ping or a Close is reported of that step, and one between two reads
  with nothing done between them as the two calls disagreeing, and no longer also of
  every later step.
- `kvtest`: the `PrefixLen` case accepts -1 from a store that does not claim
  `CapExactLen`, as `iqkvs.PrefixCounter` documents for an unknown count and as the `Size`
  case already accepts from `Len`. It fails only an answer below -1.
- `codec.Envelope` and `codec.Chain` return the caller's buffer unchanged when the codec
  or transform they wrap refuses a value, rather than with the envelope's header bytes or
  the transform's partial output on it.
- Every failure of a write that a memory store's table reports reaches the caller as an
  `*iqkvs.OpError`, as the error model in the design requires. Before this,
  `Delete`, `CompareAndDelete`, `CompareAndSwapValue`, `Touch`, `Persist` and
  `GetAndTouch` passed the table's error through bare. `LoadImage` and `LoadImageFile` did
  the same with a table's failure of the batch that swaps the contents: those now class
  damage as corrupt, an invalid argument as invalid, a capacity refusal as capacity and
  anything else as internal. `Increment` classed a table's failure as the caller's invalid
  argument; it now classes only its own refusals (a value that is not an integer, a sum
  that overflows) as invalid. `ViewValue` on a closed store returns the store's closed
  error for `OpGet`, which still matches `ErrClosed`, in place of the bare sentinel.
- `driver/consul` keeps a refused transaction's response body out of the error text. When
  the agent answers a transaction with neither 200 nor 409, the Consul client reports a
  plain error whose text is the agent's response body, and that body can quote a key. The
  driver passed it through whole and classified it as unknown and not ambiguous, even for
  a write the agent may have applied. Create, CompareAndSwap, GetMany, SetMany, DeleteMany
  and the atomic batches now report such a refusal without the body, as unknown and never
  retried, and as ambiguous for a write.
- A nil `*dsn.Params` holds no parameters. A `dsn.URL` built by hand has a nil `Query`,
  and every driver's generated `ApplyDSN` panicked on it.
- `driver/nats` classifies a publish that no stream answered (`ErrNoStreamResponse`) as
  unavailable, not ambiguous, with backoff retry. It had been grouped with a timeout, so a
  `Set` or `Delete` to a bucket whose stream was gone came back as a write that might have
  been applied and must not be retried. A `Scan`, `Keys` or `Watch` of a stream that is
  gone is now classified by the older JetStream API's status code, as `Ping`'s refusal
  already was, instead of as unknown. Refusals from both APIs are reduced to their status
  and error codes in the error text.
- `driver/pebble`: an `Open` that fails (a path that is a file, a directory another
  process holds, a corrupt birth record, a failed health check) no longer leaves Pebble's
  disk-health checker goroutine running. The store builds its own checked filesystem and
  stops the checker on every failure path and in `Close`.
- `kvtest.CheckLinearizable` remembers every configuration of placed operations and
  register state from which no ordering succeeded, checks first that every read of a value
  has a write of that value that began before the read returned, and stops after about a
  million configurations with `ErrUndecided`. A history whose operations all overlap was
  searched once for every order of the same sets, and one recorded on Windows kept the
  race tests searching for thirty minutes.
- `kvtest.UniquePrefix` adds random characters to the clock's nanoseconds, which repeated
  on Windows.
- Tests that depended on their platform no longer do: a Windows file-store connection
  string in `cmd/iqkvsctl`'s tests, expiries short enough to pass before an image loaded
  on a slow runner, rebuild times a coarse clock measures as zero, setup budgets under
  coverage instrumentation, a fenced key the s390x emulator reached second, the seqlock
  test on a runner with two processors, and the bounded-store expiry test under a late
  coarse clock. The hash distribution test no longer holds the standard library's maphash
  to the interval on arm64 (see the arm64 entry under Changed).

### Security

- `driver/consul`, `driver/nats`, `driver/bigtable`, `driver/dynamodb`: `Config` gains
  `String`, `GoString`, `Format`, `LogValue` and `MarshalJSON`, and `Store` renders it under
  every verb, so `%+v`, `%d`, `encoding/json` and slog's JSON handler no longer print the ACL
  token, a password, a token or password in a NATS server address, an API key or credentials
  file in `ClientOptions`, or static AWS credentials; a store holds its configuration behind
  a pointer, so one printed inside another type does not either. `dsn.URL` gains the same
  printers. The JSON form of these values is a redacted string rather than an object.
- `driver/dynamodb`: an `http://` endpoint, or SDK `BaseEndpoint`, on a host other than
  localhost, 127.0.0.1 or ::1 is refused unless `Config.InsecurePlaintext` is set; signed
  requests and session tokens crossed the network in cleartext. `driver/consul`: plain HTTP
  to an agent on another machine is refused unless `HTTPS`, `CONSUL_HTTP_SSL=true` or
  `Config.InsecurePlaintext`. `driver/bigtable`: an `Emulator` on another machine is refused
  unless `Config.InsecurePlaintext` is set, and the startup record says `emulator=true`.
  `driver/nats`: `ConfigFromDSN` refuses a scheme other than `nats` or `natss`, and
  `Config.TLS` beside a lent `Conn`.
- `dsn`: `Redact`, `URL.String` and every rendering of a URL remove a userinfo that has no
  password whole (`nats://***@host`), because a scheme may read it as the credential; a NATS
  token written as `nats://token@host` was printed in full. `redis://user@host` now renders
  as `redis://***@host`.
- `driver/consul`: a store builds its client from its `Config` alone. The `CONSUL_*`
  environment no longer supplies a token, basic authentication, TLS or an Enterprise
  namespace and partition unless `Config.ReadEnvironment` is set; `Config.TLS`
  (`consul.TLS`) configures a private authority, a client certificate and
  `InsecureSkipVerify`. `TLS` or `ReadEnvironment` beside a lent `Client` is refused, and the
  startup record says `read_environment`.
- `driver/bigtable`, `driver/etcd`, `drivers/standard`, `cmd/iqkvsctl` and `examples` no
  longer resolve the OpenTelemetry Go SDK at v1.44.0 or its OTLP trace exporters at versions
  GO-2026-6505 names; where they require `otel`, `metric`, `trace`, `sdk`, `sdk/metric` or
  the `otlptrace` exporters, they now require v1.46.0. grpc stays at v1.83.2.
- `driver/redis`: a store configured with TLS and a Sentinel master set dials the sentinels
  over TLS, with the master's dialer. They were reached in plaintext, sent the password, and
  dialled with no timeout.
- `driver/etcd`: `Validate` refuses an `http://` endpoint while `TLS.Enabled` is set, and
  `http://` beside `https://`. Either made the client library dial every endpoint without
  TLS.
- `driver/consul`: `CONSUL_HTTP_SSL_VERIFY=false` in the environment no longer turns
  certificate verification off for a client the store builds.
- `legacy`: `RedisLocation` gains `Format`, `LogValue` and `MarshalJSON`, so
  `encoding/json`, slog's JSON handler and verbs such as `%d` no longer print its password.

### Repository tooling in 0.9.1

Changes to the repository's own development and CI tooling between 0.3.0 and
0.9.1, which no released module contains.

### Added



### Changed



### Fixed



## [0.8.3] - 2026-10-20
### Added

- Complete benchmark registries, coverage accounting and dependency policy
  reporting after the client updates in 0.8.2.

### Notes

- This internal maintenance milestone prepares changes for the next public
  release.

## [0.8.2] - 2026-10-10
### Security

- `driver/firestore`, `driver/bigtable`, `driver/etcd`, `drivers/standard`,
  `cmd/iqkvsctl` and `examples`: `golang.org/x/net` v0.59.0, the update the
  release gate asked for after it refused v0.8.0 for the pin it carried.

## [0.8.0] - 2026-10-10
### Added

- Add Pebble and SQLite, further service adapters, DynamoDB and Bigtable,
  and an experimental Firestore driver with explicit conformance boundaries.
- Add the CLI, driver examples, migration checks, ownership audits and
  concurrent-history and wrapper-composition checks.
- Add coordinated fuzz campaigns and API, documentation and driver reviews.

### Changed

- Adopt Go 1.27 and updated codec and client behavior.

### Notes

- The root tag is `v0.8.0`; nested module tags use this version too.
  All tags are lightweight.

## [0.7.0] - 2026-03-25
### Added

- Extend memory engines with managed writers, layout controls and measured
  alternatives; add fault, ownership and composition checks.
- Add retry, circuit-breaker, loader, failover, mirror, shard and tiered
  middleware, plus shared SQL execution and PostgreSQL and MySQL adapters.
- Add memcached, bbolt, Redis and etcd adapters and their conformance suites.
- Add compression and binary codecs, observability and benchmark campaigns.

### Changed

- Adopt Go 1.26 after the intervening Go toolchain upgrades.
- Keep performance defaults provisional and distinguish partition-scoped
  atomicity from global multi-key atomicity.

### Notes

- Repository foundations and portable core
  contracts were established in 2023 and are not new in this release.

## [0.6.0] - 2024-02-01
### Added

- Add durable file storage, DSN parsing and generated driver grammars.
- Expose memory engine alternatives, bounded eviction, batched reads and
  saved images; add portable-key validation and optional-interface wrappers.
- Extend codecs and record API, escape and toolchain checks.

## [0.5.0] - 2023-09-04
### Added

- Establish the dependency-free root module, portable storage contracts,
  clocks, hashing helpers and primitive and JSON codecs.
- Introduce baseline ReadMostly and Balanced stores, ownership contracts,
  the reference model and executable conformance checks.
- Add typed and scoped wrappers with explicit capability metadata.
