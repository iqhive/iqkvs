# Store guarantees and queued writes

The portable contract concerns what a caller may rely on. An implementation
must distinguish accepted work from work already applied to the underlying store.
That distinction is particularly important for the bounded writer queue.

## Acknowledgement and ordering

Enqueueing successfully is not a durability acknowledgement. Flush must wait
for accepted work, including the write currently in flight. Coalescing changes
which intermediate values reach the store and therefore requires an explicit
choice by the application.

## Lifetimes

Returned values belong to the caller unless a separate view operation limits
that lifetime. Closing a wrapper releases only resources it owns. Iteration and
watch cancellation must also release workers when a consumer stops early.

## Guarantees across boundaries

Report atomicity at the scope the engine controls. Remote adapters must expose
limitations rather than infer a stronger contract from one successful request.
Constructors need enough configuration to admit or reject requested guarantees.

## Evidence

Conformance, races, allocation costs and backend behavior require different
checks. Keep their results separate. A proposed performance budget does not
establish that an implementation meets it.

## Conformance criteria

| Criterion | Question |
|---|---|
| 1 | Copying is the default for byte and string conversions. Zero-copy may become the default only after a retained headline benchmark demonstrates a substantial benefit and its ownership and lifetime guarantees hold. |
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

## 8 Benchmark call accounting

Count native client calls at the adapter boundary so a benchmark cannot pass after executing only local work.

## 9 Benchmark evidence

A documented number names its raw results file and source identity. Equal operation names are insufficient without equivalent semantics.

## 10 Experiment records

Retain rejected alternatives and reconsideration triggers. Distinguish unmeasured choices from measured losses.
