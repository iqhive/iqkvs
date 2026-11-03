# The Pebble driver

`driver/pebble` keeps values in a [Pebble](https://github.com/cockroachdb/pebble)
directory: CockroachDB's log-structured merge tree, linked into the process,
in key order, built for write throughput.

```go
store, err := pebble.Open(ctx, pebble.Config{Dir: "/var/lib/myapp/db"})
if err != nil {
	log.Fatal(err)
}
defer store.Close()
```

Or by connection string, `pebble:///var/lib/myapp/db`, after
`pebble.Register(registry)`.

## What it is for

A single process that writes a lot and wants it durable and ordered, with no
server. It is Tier 2, like [bbolt](bbolt.md), and for the same reason. Choose
bbolt when you need transactions over several keys and write little; choose
Pebble when writes are the load.

## What it is not for

**Two processes.** Pebble locks the directory, and a second `Open` returns
`ErrConflict`.

**Transactions.** Pebble has batches and snapshots and no transactions, so
`Txn` is not offered. `AtomicSetMany` and `AtomicDeleteMany` are one Pebble
batch, which is one record in the write-ahead log and applied whole or not at
all.

## Read-modify-write

`Create`, `Replace`, `CompareAndSwap`, `Swap` and `Increment` are a read and a
batch under one of 256 locks chosen by the key's hash. The mapping calls that
emulated-strong and it is atomic rather than merely careful, because Pebble's
directory lock means no other process writes: the locks cover every writer
there is. It would not be honest over a remote store, and no remote driver here
does it.

## Scans and snapshots

A scan walks Pebble's iterator in key order, forwards or backwards, a page of
256 keys at a time. No iterator is open while your loop body runs, so a loop
body may write, or even close the store; a scan still being iterated after
`Close` returns `ErrClosed` at its next page.

A consistent scan reads every page from one Pebble snapshot taken before the
first, so it sees the store as it was when it began. `Snapshot` gives the same
view to keep and read from later, with `Get` and `Scan`; close it when done,
because an open snapshot stops Pebble compacting away what was overwritten
since.

## Expiry and versions

Pebble has no per-key expiry, so every value carries the same envelope as
[bbolt's](bbolt.md): a format byte, a version counter, the key's birth and an
optional deadline. Expiry is checked on every read and reported as
`LogicallyEnforced`; an expired record occupies space until `Sweep` removes it
or the key is written again.

A key's birth is taken from blocks of 1024 the driver reserves in the store,
with a synced write, before handing any out, so a birth is never reissued after
a crash and a version token from a key's earlier life never matches its later
one.

## What a crash costs

| `NoSync` | A write that returned has reached | `Durability` in the descriptor |
|---|---|---|
| `false` (default) | the disk | `Fsynced` |
| `true` | the write-ahead log in the operating system's buffers | `OSBuffered`, and a note saying so |

With `NoSync` on, a write survives the process being killed and does not
survive the machine stopping. `Flush` syncs the log.

## The fields worth knowing

| Field | What it does |
|---|---|
| `Dir` | the directory, created if absent unless `ReadOnly` |
| `NoSync` | skip the sync at each write |
| `ReadOnly` | open without writing and refuse every write |
| `MaxKeyBytes`, `MaxValueBytes` | narrow the largest key and value accepted |
| `Name` | a name in the descriptor, for telling two stores apart |
| `Logger` | where Pebble's own errors go; its informational messages are dropped |

`DB()` returns the `*pebble.DB`. Every key the store writes is behind a one-byte
prefix and every value is in the envelope, so what it shows is not what you
wrote, and a value written through it is reported as corrupt when read through
the store.

## A production configuration

The package's `Example`, in
[`driver/pebble/example_production_test.go`](https://github.com/iqhive/iqkvs/blob/main/driver/pebble/example_production_test.go),
is the configuration the driver report's ninth item asks a driver to publish. Pebble is
a library in the process, so there is no connection to secure, and what the item
asks of a local store is who may read the files and what a returned write has
survived. The example creates the directory holding the store for its owner
alone before Pebble creates anything, because Pebble's own files take whatever
the process's umask allows. It leaves `NoSync` off, and a strict `iqkvs.Require`
with a durability floor refuses a store that turned it on. Its enumeration
carries a limit.

It runs under `go test`, which compares what it prints, and
`TestTheExampleShowsWhatASecureConfigurationNeeds` reads its source and fails
the build when one of those clauses leaves it.

## Where the detail is

[`driver/pebble/MAPPING.md`](https://github.com/iqhive/iqkvs/blob/main/driver/pebble/MAPPING.md)
is the conformance mapping, and `kvtest.CheckMapping` holds it to a running
store.
