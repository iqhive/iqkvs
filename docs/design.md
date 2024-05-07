# Storage contracts and in-process tables

The in-process tables exercise the portable API without a network service.
They must establish ownership and lifecycle behavior before serving as controls
for comparisons with remote stores.

## Ownership

A write must not retain a mutable caller buffer. A normal read returns data the
caller may keep. Any borrowed view needs a separate, explicit lifetime contract.

## Publication and scope

Concurrent readers need a coherent view of published changes. Guarantees apply
to the scope an implementation actually controls; partitioning cannot provide a
global transaction merely because every partition is individually protected.

## Lifecycle

Closing a store must release its workers and resources. Cancellation should
interrupt bounded work without turning a failed operation into partial success.

## Verification

Exercise invalid input, cancellation, mutation after return and early iterator
termination. Performance comparisons require saved inputs and attributable
results; passing correctness tests is not performance evidence.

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
## 1 Credential handling

Redact credentials from diagnostics and logs.
