# Portable store contracts

The core interfaces separate ordinary reads and writes from optional operations.
A successful constructor must meet the guarantees its caller requested. Unknown
backend behavior must remain distinguishable from supported behavior.

## Values and errors

Callers must be able to distinguish absence, invalid input, cancellation and
backend failure. Returned data must have an explicit lifetime; a backend buffer
must not silently become invalid after the next read.

## Configuration boundary

Configuration belongs to the application. A library constructor should not
choose credentials or logging policy on the caller's behalf. Backend clients
belong in separate modules so a basic consumer does not acquire every SDK.

## Enumeration

Iteration must release resources on completion and on early termination.
Ownership and error propagation matter more than choosing one iteration syntax.

## Conformance criteria

| Criterion | Question |
|---|---|
| 1 | Copying is the default for byte and string conversions. Zero-copy may become the default only after a retained headline benchmark demonstrates a substantial benefit and its ownership and lifetime guarantees hold. |
| 2 | Expiry checks on the hot path and clock access |
| 3 | Hash selection, seeding and caller-supplied hash functions |
