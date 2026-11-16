# Design

The design describes contracts shared by the implemented stores and the limits
that remain specific to a backend. Keep requirements separate from observations:
a proposed guarantee needs an implementation and evidence before it can be
reported as supported.

The criteria below identify implementation questions. The [v1 acceptance criteria](acceptance.md) track release evidence separately.

## Principles

1. State portable contracts explicitly.
2. Expose backend differences through capabilities.
3. Preserve caller ownership.
4. Keep backend dependencies out of the root module.
5. Decide performance choices with reproducible experiments.
6. Libraries have no mandatory output and constructors do not read environment
   variables. Applications own logging, credentials and environment policy.

## 1 Credential handling

Redact credentials from diagnostics and logs.

## 2 Explicit configuration

Constructors take configuration explicitly. They must not read environment variables or silently discover credentials; applications own that policy.

## 3 Acceptance and gates

Coverage, races, allocation budgets and benchmark gates are separate obligations. The acceptance ledger reports their evidence and limitations. Later policy amendments belong to their dated release records.

## 4 Bounded diagnostics

Read-only diagnostics at Open may refine capabilities. Unprobed properties remain unknown; diagnostics must be bounded and must not mutate application data.

## 5 Error details

Errors may report an operation and failure class. Exclude key and value contents.

## 6 Remote adapters

Provide redacted configuration, classified errors, lifecycle ownership, conformance mapping and a native-client escape hatch. Do not add hidden retries beyond native client policy.

## 7 Portable operation semantics

Reject a nil context before checking whether the store is closed. After that check, return the caller’s cancellation error when its context has ended.

Report a watch gap or compaction to the subscriber. Drivers document their recovery semantics.

Increment treats a missing key as zero. Apply its expiry on creation, preserve the existing deadline on update and leave the stored value intact on signed overflow. Expiry rounding must never shorten the requested lifetime.

Close releases owned clients and leaves borrowed clients open.

## 8 Benchmark call accounting

Count native client calls at the adapter boundary so a benchmark cannot pass after executing only local work.

## 9 Benchmark evidence

A documented number names its raw results file and source identity. Equal operation names are insufficient without equivalent semantics.

## 10 Experiment records

Retain rejected alternatives and reconsideration triggers. Distinguish unmeasured choices from measured losses.

## 11 Evidence

A design requirement is not evidence of a production deployment or a measurement. Preserve raw results and label provisional machines.

## 12 Portable core

Keep portable contracts independent of backend clients. Reject requirements an engine cannot satisfy when constructing the store.

## 13 Capabilities

Descriptors distinguish native, strong emulation, weak emulation, unsupported and unknown support. Wrappers rebuild descriptors for the interfaces they actually preserve.

## 14 Dependency boundaries

Keep the root dependency-free and backend clients in independently versioned modules. Check each consumer with the workspace disabled.

## 15 Ownership

Returned values belong to the caller unless a documented view callback explicitly limits their lifetime. Stores must not retain caller-owned mutable buffers.

## 16 Atomicity and transactions

Partitioned engines report MultiKeyScoped. A transaction must provide the declared isolation and rollback semantics; backend scripting is not an excuse to claim a stronger transaction or whole-store clearing guarantee.

## 17 Feature discovery

Feature sets expose only supported optional interfaces. Construction requirements are checked against those features and descriptors.

## 18 Consistency

Publish the consistency scope and any ordering restrictions instead of inferring them from a successful connection.

## 19 Lifecycle

Cancellation and Close release owned workers and clients. Borrowed clients remain the caller's responsibility.

## 20 Hashing

Hash choice is an implementation option rather than portable API identity. Preserve attribution and verify the exact source and vectors of a port.

## 21 Read-mostly engine

An immutable-generation or extendible-directory design must provide a linearizability argument. Specify how readers observe a covering table, how writers publish changes and which synchronization protects resizing.

## 22 Bounded engines

Eviction and expiry must preserve ownership and atomicity. Admission, sampling and reclamation choices remain provisional until measured.

## 23 Driver acceptance

A driver ships only with executable conformance and an honest capability mapping. Emulation must be identified and tested.

## 24 Codecs

Codecs must round-trip accepted values and bound malformed-input resource use. Include authenticated and binary encodings with their dependency and ownership contracts.

## 25 Middleware

Retry only idempotent operations. Load suppression may use single-flight, negative caching, stale values and bounded concurrency. Composition must preserve declared capabilities.

## 26 Driver bundle

Registration belongs in an explicit bundle chosen by the application. Weigh convenience against the dependency graph it brings.

## 27 Machine identity

Record processor, runtime and load conditions. A shared provisional machine cannot establish a production threshold.

## 28 Comparisons

Produce benchstat.txt and regressions.md from interleaved baseline and candidate runs with source and workload identity preserved.

## 29 Defaults

A new default needs a supporting measurement. Provisional machine results cannot silently become a permanent default.

## 30 Faults and histories

Exercise cancellation, network ambiguity and concurrent histories with explicit accounting. A reset after a request may leave its outcome unknown.

## 31 Fuzz targets

Cover codec round trips and arbitrary bytes, parsers, ownership and cross-driver differential behavior. Retain crashers and verify that the operation under study actually executes.

## 32 Memcached

Compare maintained-client and in-house protocol implementations on equivalent operations. Routing, expiry and counter encodings must be stated explicitly.

## 33 Other backends

Embedded and remote adapters are separate modules. Describe each backend by its actual schema and maturity; a candidate backend need not be implemented.

## 34 Redis

Compare client implementations under equivalent semantics. Compare-and-swap and watch strategies must account for the server capabilities they require, transaction isolation and event loss.

## 35 etcd

Publish revision, compaction, transaction and lease semantics. Compare lease allocation and bounded multi-key read strategies without weakening expiry guarantees.

## Conformance criteria

These criteria define questions to investigate. An implementation choice must
be supported by a separate experiment record and retained raw results; this
list records neither a winner nor the completion of an experiment.

| Criterion | Question |
|---|---|
| 1 | Copying is the default for byte and string conversions. Zero-copy may become the default only after a retained headline benchmark demonstrates a substantial benefit and its ownership and lifetime guarantees hold. [target] A headline comparison must show a gain of at least 15%. |
| 2 | Expiry checks on the hot path and clock access |
| 3 | Hash selection, seeding and caller-supplied hash functions |
| 4 | Cost of checking for cancellation before reads |
| 5 | Segment occupancy and directory growth |
| 6 | Codec and adapter resource bounds |
| 7 | Alternative read-mostly table layouts |
| 8 | Scalar and vectorized lookup strategies |
| 9 | Safe reclamation of published generations |
| 10 | Eviction, admission, sampling and recency accounting |
| 11 | Statistics accounting and sampling costs |
| 12 | Capacity estimation and migration costs. Criterion 12a compares shard resize strategies in the open-addressed table. |
| 13 | Overlapping independent lookups in batched memory reads |
| 14 | Expiry reclamation strategy and maintenance budgets |
| 15 | Ordered-scan indexing and maintenance costs |
| 16 | Noise calibration and regression-gate selection |
| 17 | Missing-value reporting |
| 18 | The cost of returning caller-owned values |
| 19 | Batch-read semantics and cost |
| 20 | Enumeration semantics and cost |
| 21 | Instrumentation attachment and overhead |
| 22 | Store construction and the cost of registry lookup and dispatch |
| 23 | Read-mostly publication and reader synchronization |
| 24 | Sharding strategy and shard-count selection |
| 25 | Alternative balanced table layouts and locking strategies |
| 26 | Portable store construction |
| 27 | Capability admission at construction |
| 28 | Error classification and context propagation |
| 29 | Value representation and lifetime |
| 30 | Portable key validation |
| 31 | Watch delivery and explicit loss reporting |
| 32 | Portable lifecycle and cancellation contracts |
| 33 | Write coalescing, queue bounds and publication costs |
| 34 | Compare-and-swap strategies and version-token contracts |
| 35 | Memcached protocol and client comparisons |
| 36 | Key and value storage layout, collector work and memory use |
| 37 | Deletion semantics and synchronous or asynchronous reclamation |
| 38 | Remote-client comparisons under equivalent semantics |
| 39 | Remote watch strategies and event-loss handling |
| 40 | Version tokens and numeric revisions |
| 41 | etcd lease strategies and expiry guarantees |
| 42 | Bounded multi-key read strategies |

## Platforms

The library targets 64-bit platforms. Big-endian builds must preserve stored
image portability. Any reference-machine result must state its measurement conditions and limitations.

## Hash-port requirements

An iqhash candidate must retain its upstream revision, licence and verification
vectors. Results for iqhash and XXH3 must have distinct candidate identities;
timings for different functions or source ports must not be combined.

## 36 Documentation and command interfaces

Keep command usage and documentation entry points consistent with the implemented interface.

## 37 Fuzz campaigns

Separate smoke execution from sustained campaigns. Record actual per-target budgets, executions and corpus provenance instead of presenting a smoke run as broad assurance.

## 38 Acceptance ledger

Acceptance requires both executable checks and external evidence. An absent application trial or external driver author remains blocked.

## 39 Overhead waivers

A driver above its allocation or latency budget requires a recorded investigation, tracking issue and matching measured artefact. A waiver does not turn an over-budget result into a passing measurement.
