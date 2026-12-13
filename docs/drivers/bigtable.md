# The Bigtable driver

`driver/bigtable` keeps values in one Google Cloud Bigtable table, a key per
row. It exists because the incumbent this library replaces kept production
data in Bigtable, and its first job is to read that data: by default a value is
the latest cell of family `cfn`, qualifier `cn`, which is the incumbent's
layout.

```go
import "google.golang.org/api/option"

store, err := bigtable.Open(ctx, bigtable.Config{
	Project: "my-project", Instance: "my-instance", Table: "sessions",
	ClientOptions: []option.ClientOption{option.WithCredentialsFile("/etc/myapp/bigtable.json")},
})
if err != nil {
	log.Fatal(err)
}
defer store.Close()
```

Or by connection string, `bigtable://my-project/my-instance/sessions`, which is
the incumbent's location string with a scheme in front.

## What it is for

A process that reads and writes keys in a Bigtable table, and in particular one
migrating off the incumbent. It is Tier 2. Its conformance suite runs in every
build against bttest, the in-memory Bigtable the client library ships.

## Construction creates nothing

`Open` opens a table that exists and fails, naming `examples/bigtable-admin`,
on one that does not. It creates no table, no family and no
garbage-collection policy. The example provisions a table the way the driver
expects it, and closes its admin client.

## Writes, reads and conditions

A `Set` replaces every cell of the value column with one written at the
server's timestamp, in one row mutation, so versions do not pile up and a
writer whose clock is behind another's cannot write a value the latest-cell
rule then ignores. `Create`, `Replace` and `CompareAndSwapValue` are
`CheckAndMutate`: the server compares and writes in one step. `GetMany` is one
`ReadRows` over a row list; `SetMany` and `DeleteMany` are `ApplyBulk`, atomic
per row and not across rows, with each row's failure reported at its position.

A write that fails with `Unavailable` or a deadline may have been applied, and
the error says so. Nothing sends it again, deletions included: a `Delete` sent
twice would take a key that another client had created in between. The client
library retries a deletion, and a whole bulk request, unless it is prevented, so
the driver prevents both. On a connection you lend with `option.WithGRPCConn`, or
under `BIGTABLE_EMULATOR_HOST`, it cannot prevent the second, so `SetMany` and
`DeleteMany` send their rows there one request at a time, which is slower.

## Counters

`Increment` is Bigtable's own atomic increment, a big-endian signed 64-bit
integer, kept in a column of its own, `cfn:ctr` unless configured. An ordinary
read of a counter returns its eight bytes. The incumbent kept counters in the
value column; `IncumbentCounters: true` restores that layout, so the
incumbent's counters can be read and continued. the Bigtable counter layout
records why it is an option and not the default.

## What it does not do

No per-key expiry: a column family's garbage-collection policy applies to the
whole family and is not presented as one. No versions: a cell's timestamp can be
set by any client, so compare-and-swap is on the value. No consistent scan, no
watch, no transaction across rows, no `Len` or `Clear`, no empty key.

## Consistency

Reads are linearizable through a single-cluster app profile. A profile that
routes to several clusters is eventually consistent, and the data API cannot
say which a profile is, so `MultiCluster: true` tells the driver, and the
descriptor follows.

## The fields worth knowing

| Field | What it does |
|---|---|
| `Project`, `Instance`, `Table` | the table |
| `Family`, `Qualifier` | the value column; `cfn` and `cn` unless set |
| `CounterFamily`, `CounterQualifier` | the counter column; the value family and `ctr` |
| `IncumbentCounters` | keep counters in the value column, as the incumbent did |
| `AppProfile`, `MultiCluster` | the app profile, and whether it routes to several clusters |
| `ClientOptions` | credentials, endpoint and connection, passed to the client library |
| `Emulator` | an emulator's address, with authentication and TLS off; on this machine unless `InsecurePlaintext` |
| `InsecurePlaintext` | permit an emulator on another machine, in cleartext and unauthenticated |
| `ScanPage`, `BulkChunk` | rows per scan request and per `ApplyBulk` |

`Client()` and `Table()` are the escape hatches.

## Transport security

A store reaches Bigtable over TLS, verified and authenticated by the client
library with the credentials in `ClientOptions`. `Emulator` turns both off,
which is what an emulator needs, so it is accepted on `localhost`, `127.0.0.1`
or `::1` and refused on any other host unless `InsecurePlaintext` is set in Go,
which no connection string can reach. The startup log record says
`emulator=true`, and `insecure_plaintext=true` when an emulator on another
machine was permitted.

`BIGTABLE_EMULATOR_HOST` is read by the client library itself, with the same
effect as `Emulator`, when `Emulator` is empty. This driver reads no environment
variable, so neither the loopback rule nor the startup record sees an emulator
named that way; keep the variable out of any environment a production store is
opened in. The configuration and the store print each client option as its
type, never as the key or credentials file it holds.

## A production configuration

The package's `Example`, in
[`driver/bigtable/example_test.go`](https://github.com/iqhive/iqkvs/blob/main/driver/bigtable/example_test.go), is the
configuration the driver report's ninth item asks a driver to publish. It names no
`Emulator` and passes no `ClientOptions`, so the client library dials Bigtable
over TLS, verified against the host's authorities, and authenticates with the
credentials the environment supplies. It refuses to start when
`BIGTABLE_EMULATOR_HOST` is set, because the client library reads that variable
itself and turns transport security and authentication off when it is.
`OpenTimeout` bounds the check `Open` makes and `iqkvs.WithTimeout` bounds every
operation after it. A strict `iqkvs.Require` asks for linearizable reads, which
a single-cluster app profile gives, and its enumeration carries a limit.

`go test` compiles it and does not run it, because running it needs an
instance. `TestTheExampleShowsWhatASecureConfigurationNeeds` reads its source
and fails the build when one of those clauses leaves it.
[`examples/tls`](https://github.com/iqhive/iqkvs/blob/main/examples/tls/main.go) is a program that
runs the same store over TLS against a private certificate authority, and shows
a client that does not trust the authority refused.

## Where the detail is

[`driver/bigtable/MAPPING.md`](https://github.com/iqhive/iqkvs/blob/main/driver/bigtable/MAPPING.md)
is the conformance mapping, and `kvtest.CheckMapping` holds it to a running
store.
