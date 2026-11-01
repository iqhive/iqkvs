# The bbolt driver

`driver/bbolt` keeps values in one [bbolt](https://github.com/etcd-io/bbolt)
file: a B+tree, linked into the process, in key order, with a transaction
around every operation.

```go
store, err := bbolt.Open(ctx, bbolt.Config{
	Path:         "/var/lib/myapp/data.db",
	CreateBucket: true,
})
if err != nil {
	log.Fatal(err)
}
defer store.Close()
```

Or by connection string, `bbolt:///var/lib/myapp/data.db?create=true`, after
`bbolt.Register(registry)`.

## What it is for

A single process that wants durable, ordered storage with real transactions
and no server: an agent, a command-line tool, a service with a small local
state. It is Tier 2: maintained here, its conformance mapping checked against a
running store in every build, and its integration run not release-blocking,
because there is no integration run to have; the backend is a library.

## What it is not for

**Two processes.** bbolt takes an exclusive lock on the file. A second `Open`
waits `LockTimeout`, one second by default, and then returns `ErrConflict`
rather than waiting for ever.

**A heavy write load.** bbolt has one writer. Every write, and every
read-modify-write, is a read-write transaction, and they run one at a time.
That is what makes `CompareAndSwap`, `Increment` and `Txn` atomic with no lock
of this driver's own, and it is also the ceiling. [Pebble](pebble.md) is the
embedded store for write throughput.

**The empty key.** bbolt has none, and the driver refuses it before the
transaction begins.

## The bucket, and why it is not created for you

Everything is kept in one bucket, `iqkvs` unless `Bucket` names another. A
store opened on a file without that bucket fails unless `CreateBucket` is set,
because construction provisions nothing it was not asked to: a typo in a bucket
name should be an error at startup, not an empty store. Other buckets in the
file are left alone, including by `Clear`.

## Transactions

`Txn` is bbolt's own read-write transaction, and the descriptor says
`Serializable`, because with one writer there is nothing for it to be
interleaved with. The function passed to it must use only the `Tx` it is given.
bbolt's writer lock is not reentrant, so calling the store's own methods from
inside the function waits for the transaction it is part of and never returns.

## Scans

A scan walks bbolt's cursor in key order, forwards or backwards, bounded by a
prefix or a range. It reads a page of 256 keys per read transaction and resumes
after the last key, so a write made from inside the loop is not blocked.

A consistent scan is refused, with `ErrUnsupported`. It would mean holding one
read transaction across the caller's loop, and bbolt documents that a writer
may need to remap the file and cannot while any read transaction is open, so a
write from inside that loop would deadlock. A paged scan misses nothing that
was present for the whole of it.

## Expiry and versions

bbolt has neither. Both come from a small envelope in front of every value, the
same one [Pebble](pebble.md) uses: a format byte, a version counter, the key's
birth and an optional deadline in milliseconds. Expiry is checked on every read
inside the read's own transaction, which is why the descriptor says
`LogicallyEnforced` and the mapping says emulated-strong. An expired record
still occupies space until `Sweep` removes it or the key is written again;
nothing runs `Sweep` on a schedule unless you do.

A version is the key's write counter and its birth, which comes from bbolt's
bucket sequence and is never reissued, so a token read before a key was
deleted and created again does not match the new key.

## What a crash costs

| `NoSync` | A write that returned has reached | `Durability` in the descriptor |
|---|---|---|
| `false` (default) | the disk | `Fsynced` |
| `true` | the operating system | `OSBuffered`, and a note saying so |

bbolt's own documentation adds that a crash with `NoSync` on can corrupt the
file. `Flush` syncs it.

## The fields worth knowing

| Field | What it does |
|---|---|
| `Path` | the file, created if absent unless `ReadOnly` |
| `Bucket`, `CreateBucket` | the bucket values live in, and whether to make it |
| `NoSync` | skip the fsync at each commit |
| `ReadOnly` | open with a shared lock and refuse every write |
| `LockTimeout` | how long a second `Open` waits for the file |
| `MaxValueBytes` | narrow the largest value accepted |
| `FileMode` | permissions for a created file |
| `Name` | a name in the descriptor, for telling two stores apart |

`DB()` returns the `*bbolt.DB` for anything the portable API does not cover.
Every value in the bucket is in the envelope, so a value written through it is
reported as corrupt when read through the store.

## A production configuration

The package's `Example`, in
[`driver/bbolt/example_production_test.go`](https://github.com/iqhive/iqkvs/blob/main/driver/bbolt/example_production_test.go),
is the configuration the driver report's ninth item asks a driver to publish. bbolt is
a library in the process, so there is no connection to secure, and what the item
asks of a local store is who may read the file, what a returned write has
survived, and how long `Open` waits for another process holding the file. The
example creates the directory for its owner alone and writes `FileMode` out,
because it is the line a reviewer looks for. It sets `LockTimeout`, leaves
`NoSync` off, and a strict `iqkvs.Require` with a durability floor refuses a
store that turned it on. Its enumeration carries a limit.

It runs under `go test`, which compares what it prints, and
`TestTheExampleShowsWhatASecureConfigurationNeeds` reads its source and fails
the build when one of those clauses leaves it.

## Where the detail is

[`driver/bbolt/MAPPING.md`](https://github.com/iqhive/iqkvs/blob/main/driver/bbolt/MAPPING.md)
is the conformance mapping, and `kvtest.CheckMapping` holds it to a running
store.
