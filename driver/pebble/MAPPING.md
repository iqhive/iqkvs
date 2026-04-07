---
driver: pebble
tier: 2
backend: github.com/cockroachdb/pebble/v2, an embedded log-structured merge tree in one directory, linked into the process
backend_versions: the github.com/cockroachdb/pebble/v2 version this module's go.mod requires, recorded for each release in compatibility.json
maintainer: "@iqhive/iqkvs-core"
security_plan: ../../SECURITY.md
probed: true
---

# Conformance mapping: driver/pebble

What each portable operation becomes in Pebble, how well Pebble does it, and
what this driver refuses. `kvtest.CheckMapping` opens a running store and holds
every row to it: a capability the store advertises and this document does not
list fails, a row whose support level differs from the store's fails, and a
refusal of something the store advertises fails.

The backend is a library rather than a server, so the native column names
Pebble calls rather than commands, and nothing can reconfigure it behind the
driver's back. There is nothing to probe and nothing is unknown.

Pebble has batches and snapshots and no transactions. A read-modify-write is
therefore a read and a batch under one of 256 locks chosen by the key's hash.
That is atomic, not merely careful, because Pebble locks its directory: no other
process can write, so the locks cover every writer there is. The rows that rely
on it say emulated-strong.

Every caller key is stored behind a one-byte prefix, so the driver's own record
of reserved births never shares a keyspace with the caller's, and the empty key
is a key like any other.

## Portable operations

| Capability | Operation | Native | Support | Descriptor |
|---|---|---|---|---|
| ttl | SetTTL, Touch, Persist, GetAndTouch, Expiration | a deadline in unix milliseconds in the value's envelope, checked on every read; reclaimed by Sweep or by writing the key again, not by Pebble | emulated-strong | Expiration |
| exists | Exists | DB.Get and decode the envelope header, because the expiry lives in the value | native | Support[exists] |
| batch | GetMany, SetMany, DeleteMany | reads from one snapshot; writes as one batch, with an invalid item reported by position and the rest committed together | native | Limits.MaxBatchOps |
| atomic_batch | AtomicSetMany, AtomicDeleteMany | one Pebble batch, which is one write-ahead log record and applied whole or not at all | native | Atomicity |
| conditional | Create, Replace | DB.Get and a batch under the key's lock | emulated-strong | Atomicity |
| version | GetVersioned, CompareAndSwap, CompareAndDelete | the key's write counter and its life, from the envelope, as a sixteen-byte token; lives are reserved in synced blocks of 1024 so none is reissued after a crash | emulated-strong | Support[version] |
| value_cas | CompareAndSwapValue | DB.Get, compare the bytes, and a batch under the key's lock | emulated-strong | Support[value_cas] |
| counter | Increment | DB.Get, parse the decimal text, add, and a batch under the key's lock | emulated-strong | CounterEncoding |
| swap | Swap | DB.Get and a batch under the key's lock | emulated-strong | Atomicity |
| scan | Scan, Keys, NewIterator | DB.NewIter bounded to the caller's keyspace, First or Last, Next or Prev, a page of 256 per iterator | native | Scan.Ordered |
| ordered_scan | Scan with Start, End or Reverse | the iterator walks bytewise key order in either direction | native | Ordering |
| consistent_scan | Scan with Consistent | every page read from one Pebble snapshot taken before the first, whatever is written while the caller's loop runs | native | Scan.Snapshot |
| snapshot | Store.Snapshot, then Get and Scan on it | DB.NewSnapshot, with expiry judged at the instant it was taken | native | Scan.Snapshot |
| len | Len | an iterator over the caller's keyspace, counting the live records | native | Support[exact_len] |
| exact_len | Len | the same walk, which counts rather than estimates | native | Support[exact_len] |
| bytes | Bytes | the same walk, summing the live values | native | Support[exact_bytes] |
| exact_bytes | Bytes | the same walk, which sums rather than estimates | native | Support[exact_bytes] |
| clear | Clear | DB.DeleteRange over the caller's keyspace, under every lock, leaving the driver's own record | native | Support[clear] |
| flush | Flush | DB.LogData with Sync, which syncs the write-ahead log and everything before it | native | Durability |
| view | View | the value's bytes as DB.Get returned them, valid until the closer is called after the function returns | native | Support[view] |
| persistent | the store itself | the values are in a directory and outlive the process | native | Durability |
| empty_key | every keyed operation | the empty key is the one-byte prefix, which Pebble stores like any other | native | Support[empty_key] |
| binary_key | every keyed operation | Pebble keys are bytes | native | Support[binary_key] |
| prefix_delete | DeletePrefix | DB.DeleteRange from the prefix to the key after it, under every lock | native | Support[prefix_delete] |
| prefix_len | LenPrefix | an iterator bounded to the prefix, counting | native | Support[prefix_len] |

## What this driver refuses, and why

| Capability | Why |
|---|---|
| txn | Pebble has no transaction. An indexed batch could read its own writes, but nothing would stop a second writer between a transaction's read and its commit without holding every lock for the transaction's whole life, and a Txn that serialised the store would advertise something it does not do well. |
| watch | Pebble publishes no change feed. |
| watch_values | there is no watch to carry a value. |
| watch_prev | there is no watch to carry a previous value. |
| image | the directory is already the image. |
| distributed | the directory is locked by one process; a second is refused with ErrConflict. |

## What a caller should know that no table says

NoSync turns durability from Fsynced into OSBuffered. A write that returned is
in the write-ahead log the operating system holds, so it survives the process
being killed and does not survive the machine stopping. The crash test runs
both ways for that reason.

No Pebble iterator is open while a caller's loop body runs. Pebble requires
every iterator closed before its database is, and a loop body may close the
store, so each page of a scan is read by an iterator that is closed before the
page is handed over. A scan still being iterated after Close returns ErrClosed
at its next page. The one place the caller's code runs inside Pebble is View's
callback, which must not close the store.

Clear and DeletePrefix take every lock, so a compare-and-swap in flight
finishes first and one that starts after sees the range gone. A range deletion
is one tombstone rather than one per key, and the space comes back when Pebble
compacts.

A value written through DB, the escape hatch, is not an envelope and is refused
as corrupt; it can be overwritten through the store. A key written through DB
without the data prefix is invisible to the store.
