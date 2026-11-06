# Success metrics

Section 3 of the design is thirteen rows a v1.0 has to meet. This page
answers each one as **met**, **not met** or **not measurable here**, with the
evidence, so that the distance to v1.0 is a list rather than an impression.

"Not measurable here" is not a polite "not met". It means the row asks for a
figure from a machine or a service this repository does not have: a reference
machine whose results may gate a decision, a public repository, a hosted
runner's history, or a person. Every figure section 3 states is a `[target]`
until a release produces the `[measured]` artefact, and this page quotes no
measured performance figure: the generated tables it links to carry their
machine and their date on their own face, and the one machine they come from is
provisional.

| Row | Answer | Evidence |
|---|---|---|
| ReadMostly `Get` hit | **checks provided; performance not measured** | `TestZeroAllocationReads` in `memory/memory_test.go` checks the read-path allocation contract. Comparative throughput, scaling and latency require retained benchmark runs. |
| ReadMostly memory footprint | **not measurable here** | GC pointers per entry and mark-time bounds require retained measurements with their source and machine identity. |
| Memory `GetMany` | **not measurable here** | the comparison ratio requires retained paired measurements with their source, workload and machine identity. |
| ReadMostly at 100 000:1 | **checks provided; performance not measured** | `TestReadsDoNotWriteWhenStatisticsAreOff` in `memory/memory_test.go` checks the read-path invariant. Throughput and write latency at this workload ratio have no retained measurement. |
| Balanced at 10:1 | **checks provided; performance not measured** | `TestAllocationsPerBalancedWrite` and `TestAllocationsPerBalancedRead` in `memory/alloc_test.go` check allocation contracts. They do not establish comparative performance at this workload ratio. |
| Remote adapter overhead | **not measurable here** | equivalent raw-client and adapter runs, their source identities and their retained results are required to assess the overhead budget. |
| Conformance | **checks provided** | `kvtest.Conformance` and the integration stack provide executable checks. Retain completed results with their source revision and backend configuration before claiming that every driver passed. |
| Fuzzing | **not met** | Record campaigns with `bash dev/fuzz/campaign.sh`, including source revisions, run outputs and regression evidence for closed findings, before assessing cumulative hours or crasher dispositions. |
| Coverage | **not measured** | Run `go run ./dev/tools/cmd/coverage --run` with the integration endpoints configured to measure the configured groups against their backends and retain the source revision and raw profile with the [coverage page](benchmarks/coverage.md). |
| Race | **not measurable here** | Run `go test -race ./...` in each module. Assess the target from completed race runs and their recorded source revisions. |
| Presentation | **checks provided; benchmark evidence unavailable** | The linter, [API review packet](https://github.com/iqhive/iqkvs/blob/main/dev/review/api-packet.md) and `readmecheck` provide documentation and example checks. `benchtables` publishes pending placeholders until retained benchmark inputs are configured. A generated region alone is not evidence of a measurement. |
| Adoption evidence | **not met** | the trial record names no application and no external driver author; both are prepared and wait on a person |
| Release discipline | **configured; not demonstrated** | `.github/workflows/release.yml` defines benchmark, security and compatibility gates. A workflow definition does not establish that a release passed them; retain the run results and their source revisions. |

## Benchmark evidence

No retained benchmark run is configured for the published performance tables.
Their pending placeholders are not measurements. The JSON files in
`dev/bench/machines/` define intended targets without establishing measured
qualification or performance.

Before publishing a performance figure, retain its source revision, toolchain,
workload parameters, measurement conditions and raw output. Link the figure to
that output. Missing evidence leaves the target unmeasured; malformed configured
evidence must fail generation rather than produce a successful placeholder.

## Coverage

`go run ./dev/tools/cmd/coverage --run` measures unit-test coverage; `go run ./dev/tools/cmd/coverage --run` with the integration endpoints configured
also runs against the backend stack. Keep the source revision, toolchain,
integration settings and raw profile with each result. No percentage is
claimed until that measurement is available.

## What this page is not

