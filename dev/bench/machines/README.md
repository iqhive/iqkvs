# Benchmark targets

The JSON files name benchmark targets and their intended roles. Hardware
inventory and host identifiers are private and are not committed.

`iqkvs-bench env -name refbox-amd64 -role "benchmark target"` produces a
public target definition. `-include-machine-details` is an explicit opt-in
for a local run artifact; keep that output outside version control.

Run artifacts record the conditions of a measurement. A target definition
alone establishes neither reference-machine qualification nor performance.

A launcher can supply `IQKVS_JOB_CPUS` and `IQKVS_JOB_ID`. The runner
validates the allocation and records competing work on those processors.
