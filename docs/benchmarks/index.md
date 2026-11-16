# Benchmarks

A benchmark ID identifies a workload. The runner selects suites by name. `B-MEM-10` compares batched lookups and
`B-RD-03` exercises Redis compare-and-swap strategies. The suite registrations
identify the benchmark functions, parameters and services needed for each.
[Memory suite](https://github.com/iqhive/iqkvs/blob/main/dev/bench/suites/register_batch.go) · [Redis suites](https://github.com/iqhive/iqkvs/tree/main/dev/bench/suites)

To inspect the available suites and run one into a directory of your choice:

```sh
go run ./dev/bench/cmd/iqkvs-bench suites
go run ./dev/bench/cmd/iqkvs-bench run -suite getmany -machine local -out ./bench-output
```

The performance table definitions in `dev/bench/tables` currently have no
retained results directory. An empty `results` field leaves that table pending.
The capability matrix reads store descriptors separately. Before publishing a
performance comparison, retain the raw output and summary for the source
revision, select that directory in the table definition and regenerate the
table. [Table definitions](https://github.com/iqhive/iqkvs/tree/main/dev/bench/tables)

The competitor lock lists the library versions and adapters used for comparison.
[Competitor lock](https://github.com/iqhive/iqkvs/blob/main/dev/bench/competitors.lock)
