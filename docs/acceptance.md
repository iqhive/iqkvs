# v1 acceptance criteria

These twenty questions cover the contracts and evidence required for v1.
The table links each answer to its implementation, runnable check or outstanding
evidence. The [design criteria](design.md#conformance-criteria) use a separate
numbering scheme for implementation choices.

**Yes** means an inspectable implementation or contract settles the criterion.
**Configured** means checks are provided, without claiming a completed run.
**Deferred** means it is outside the current scope, with the reason recorded.
**Blocked** means additional evidence or external participation is required.

## The twenty

| # | Criterion | Answer | Evidence |
|---|---|---|---|
| 1 | A working store is created in fewer than 20 lines | **yes** | [`examples/quickstart`](https://github.com/iqhive/iqkvs/blob/main/examples/quickstart/main.go), which a test runs to completion, and the README block `readmecheck` holds to it |
| 2 | Business logic switches memory→Redis without importing Redis | **yes** | [Connection strings](connection-strings.md) and [the standard bundle](bundle.md); a registry's `Open` returns an `iqkvs.Store`, and the program's `main` registers the driver with its `Register` function, so business logic never imports it |
| 3 | ReadMostly has zero-allocation append and immutable read paths and no reader lock or shared-memory write on its primary read path | **yes** | With the default copy-on-write engine and statistics off, `TestZeroAllocationReads` covers immutable strings and a reusable append buffer. `TestReadsDoNotWriteWhenStatisticsAreOff` checks the counters. [Read-path tests](https://github.com/iqhive/iqkvs/blob/main/memory/memory_test.go) |
| 4 | ReadMostly's high-ratio claims are backed by public raw benchmarks | **blocked** | Raw benchmark output supporting the read-mostly performance claims is not retained. |
| 5 | Balanced is competitive on the public 10:1 matrix, or the delta is documented | **blocked** | The comparison matrix and its raw benchmark output are not retained. |
| 6 | Adapter overhead is measured against native clients with equivalent semantics | **blocked** | Raw native-client and adapter comparison runs are not retained. |
| 7 | Importing `memory` pulls no network-client dependencies | **yes** | `make consumer-check`, which builds [`dev/consumer/memoryonly`](https://github.com/iqhive/iqkvs/tree/main/dev/consumer/memoryonly) with the workspace off and asserts a two-line module graph |
| 8 | Every stable driver passes public conformance; every wrapper passes it nested | **configured** | `kvtest.CheckMapping`, the driver conformance tests and `dev/wrappers` provide checks. Completed results with source and backend identities are required to establish the aggregate criterion. |
| 9 | Race, fuzz and linearizability checks pass; no open crashers | **blocked** | The checks are configured, but campaign records and completed run results are needed before claiming the aggregate target or no open crashers. See [fuzzing and reliability](reliability.md) |
| 10 | Capabilities distinguish Native, EmulatedStrong, EmulatedWeak, Unsupported and Unknown | **yes** | [the capability matrix](capabilities.md), generated from the descriptors, and `iqkvs.Require`'s `MinSupport` and `Strict` |
| 11 | TTL, ownership, consistency, durability and watch differences are understandable without reading source | **yes** | [guarantees](guarantees.md), [reads and ownership](ownership.md) and [the semantics contract](semantics.md) |
| 12 | No release can bypass benchmark, security or compatibility gates | **configured** | The release workflow, `make compat-check`, `make lockstep-check` and the waiver register define checks. Their presence does not establish which releases completed them. |
| 13 | No "fastest" claim exists without a dated, reproducible public result | **blocked** | No retained comparison runs are configured. `docscheck` enforces labels, which do not establish the provenance of a figure; comparative claims require retained raw results. |
| 14 | Every criterion has an experiment record with raw results, and losing implementations remain documented | **blocked** | The experiment result files and their raw benchmark outputs are not retained. |
| 15 | Every performance number carries a label and a link to raw data, every README table is generated, and CI proves it has not drifted | **blocked** | Missing raw benchmark output prevents verification of the recorded performance figures. |
| 16 | At least one real application has run each core workflow, and at least one external driver author has certified a driver with `kvtest`, with their feedback written down | **blocked** | Both require evidence from participants. No completed trial or external certification is recorded here. |
| 17 | Ownership of every returned byte slice is stated in godoc and the retention hazard is documented and observable | **yes** | the godoc on `Get`, `Append`, `GetString` and `View`, and [reads and ownership](ownership.md) |
| 18 | Scans are bounded by default, watch overflow never blocks a writer, counters have one documented encoding, and `Txn` has specified semantics | **yes** | `ScanOptions.Limit` is required unless `Unbounded` is set; watch overflow is an `EventLagged` the reader sees; `CounterEncoding` is in every descriptor; the [`Transactor` contract](https://github.com/iqhive/iqkvs/blob/main/iqkvs.go) requires declared isolation, cancellation before commit and no partial writes after a failed commit |
| 19 | Every module builds with `CGO_ENABLED=0`; `unsafe` appears only in `internal/unsafeutil`; every driver's dependency set matches its allowlist | **configured** | `make cgo0`, `make unsafe-check` and `make deps-check` provide checks. Record completed results at the revision being assessed. |
| 20 | An incumbent caller can migrate memory and Redis use through `legacy` in one line, **and** Bigtable data written by the incumbent is readable by `driver/bigtable` | **yes** | first half: [`dev/consumer/legacycallsite`](https://github.com/iqhive/iqkvs/tree/main/dev/consumer/legacycallsite), an incumbent call site with one line changed, built with the workspace off by `make consumer-check`. Second half: [`driver/bigtable/incumbent_test.go`](https://github.com/iqhive/iqkvs/blob/main/driver/bigtable/incumbent_test.go) writes rows in the incumbent's exact layout, a counter among them, and reads them back through the driver, and reads what the driver writes back through the incumbent's own layout; and [`dev/legacyport`](https://github.com/iqhive/iqkvs/tree/main/dev/legacyport) runs the incumbent's own interface test against a reimplementation of `KVSBigTable`, against `legacy.Adapt` over the driver, and through `legacy.Import`, all against `bttest` |

## What item 20's first half actually proves

`dev/consumer/legacycallsite` is a module outside the workspace whose
`callsite.go` is written against the incumbent's `GenericKVStore` and against
`apierror`'s 404 miss test, and is not edited. The migration is one function:

<!-- fragment: the one line, whose predecessor is in the comment above it in the module itself -->

```go
func openStore() sessionStore {
	return legacy.Adapt(memory.NewBalanced(memory.Config{}), legacy.WithMissError(notFound))
}
```

It runs rather than only compiling, and the assertion that matters is the first
one: a miss, tested with `apierror`'s own rule, is recognised as a miss. If the
error the adapter returned were one that test did not recognise, every call site
in a migration would have to change and the claim would be false. The `apierror`
stand-in in that module is the two methods the rule depends on, written out,
because `apierror` is a private module CI cannot fetch — and those two methods
are exactly what `legacy.IsIncumbentMiss` looks for, so the mechanism under test
is the real one.

## The six that are not code

Six acceptance criteria cannot be satisfied by writing code in this
repository. Each has an artefact that stands in for it, and the
stand-in is named here so that the gap is a thing with a shape rather than an
omission.

| Gap | Stand-in | Where it is |
|---|---|---|
| **A qualified reference benchmark environment** | Target definitions only. Qualification requires retained calibration runs and documented acceptance rules. Hardware inventory and host identifiers remain private. | `dev/bench/machines/` |
| **Real-application adoption evidence** | A trial needs an identified application, start date, workflows and feedback. | Awaiting a trial record |
| **An external driver-author certification** | the apparatus rather than a certificate: `kvtest` is exported, [writing and certifying a driver](writing-a-driver.md) is the checklist, `examples/driver-skeleton` is a driver that passes the conformance suite and the driver report on the day it is copied, and a certification is a thing to invite and record rather than one a checkpoint can schedule. **Prepared, and blocked on a person** | `kvtest`, `examples/driver-skeleton`, and `examples/driver-skeleton` |
| **OpenSSF Scorecard on a public repository** | Configured practices include commit-pinned actions (`make actions-check`), per-module dependency allowlists and a private reporting channel. SBOMs and Sigstore provenance are release prerequisites whose completion must be verified from each release's artifacts; configuration alone does not satisfy them. | `SECURITY.md`, `.github/workflows/`, `make deps-check` |
| **OSS-Fuzz enrolment** | Targets and seed corpora are prepared; enrolment and campaign completion are pending. | `dev/fuzz/targets.txt`, `testdata/fuzz` |
| **Cumulative fuzzing hours** | Run and record campaigns before counting hours or claiming a finding closed. | `make fuzz-campaign`, `dev/fuzz/cmd/fuzzledger` |

## The external API review

An external API review before v1 requires a reviewer independent of the authors. `dev/review/api-packet.md` lists every exported identifier of
every released package with the first sentence of its documentation, then the
questions this repository wants answered, then which decisions it considers
settled; it is generated from the source by `dev/tools/cmd/apireview`, and
`make generate-check` fails when it drifts. **Prepared.** A completed external review still needs a report from the reviewer.

## What is not on this page

This page establishes no comparative performance result. Generated benchmark
regions remain pending until retained results are configured; a table definition
or target profile alone cannot satisfy a measurement criterion.
