---
driver: bbolt
tier: 2
backend: go.etcd.io/bbolt, an embedded B+tree in one file, linked into the process
backend_versions: the go.etcd.io/bbolt version this module's go.mod requires, recorded for each release in compatibility.json
maintainer: "@iqhive/iqkvs-core"
security_plan: ../../SECURITY.md
probed: true
---

# Conformance mapping: driver/bbolt

What each portable operation becomes in bbolt, how well bbolt does it, and what
this driver refuses. `kvtest.CheckMapping` opens a running store and holds every
row to it: a capability the store advertises and this document does not list
fails, a row whose support level differs from the store's fails, and a refusal
of something the store advertises fails.

The backend is a library rather than a server, so the native column names bbolt
calls rather than commands, and nothing can reconfigure it behind the driver's
back. There is nothing to probe and nothing is unknown.

Every operation is one bbolt transaction, and bbolt runs one read-write
transaction at a time. That is what makes every read-modify-write below atomic
with no lock of this driver's own.

## Portable operations

| Capability | Operation | Native | Support | Descriptor |
|---|---|---|---|---|
| ttl | SetTTL, Touch, Persist, GetAndTouch, Expiration | a deadline in unix milliseconds in the value's envelope, checked on every read inside the read's own transaction; reclaimed by Sweep, not by bbolt | emulated-strong | Expiration |
| exists | Exists | Bucket.Get and decode the envelope header, because the expiry lives in the value | native | Support[exists] |
| batch | GetMany, SetMany, DeleteMany | one transaction for the whole batch; an invalid item is reported by position and the rest committed together | native | Limits.MaxBatchOps |
| atomic_batch | AtomicSetMany, AtomicDeleteMany | one read-write transaction, committed or rolled back as a whole | native | Atomicity |
| conditional | Create, Replace | read and write inside one read-write transaction | native | Atomicity |
| version | GetVersioned, CompareAndSwap, CompareAndDelete | the key's write counter and its life, from the envelope, as a sixteen-byte token; the life comes from Bucket.NextSequence and is never reissued | native | Support[version] |
| value_cas | CompareAndSwapValue | compare the stored bytes and write inside one read-write transaction | native | Support[value_cas] |
| counter | Increment | read, parse the decimal text, add, write, inside one read-write transaction | native | CounterEncoding |
| swap | Swap | read then write inside one read-write transaction | native | Atomicity |
| scan | Scan, Keys, NewIterator | Bucket.Cursor, Seek and Next or Prev, a page per read transaction | native | Scan.Ordered |
| ordered_scan | Scan with Start, End or Reverse | the cursor walks bytewise key order in either direction | native | Ordering |
| len | Len | walk the bucket in one read transaction and count the live records | native | Support[exact_len] |
| exact_len | Len | the same walk, which counts rather than estimates | native | Support[exact_len] |
| bytes | Bytes | the same walk, summing the live values | native | Support[exact_bytes] |
| exact_bytes | Bytes | the same walk, which sums rather than estimates | native | Support[exact_bytes] |
| clear | Clear | delete every key in the bucket in one transaction, keeping the bucket and its sequence | native | Support[clear] |
| flush | Flush | DB.Sync | native | Durability |
| txn | Txn | bbolt's read-write transaction, serializable because there is one writer | native | TxnIsolation |
| view | View | the value's bytes on bbolt's page, lent for the duration of the read transaction | native | Support[view] |
| persistent | the store itself | the values are in a file and outlive the process | native | Durability |
| binary_key | every keyed operation | bbolt keys are bytes | native | Support[binary_key] |
| prefix_delete | DeletePrefix | a cursor from the prefix, deleting inside one transaction | native | Support[prefix_delete] |
| prefix_len | LenPrefix | the same cursor, counting | native | Support[prefix_len] |

## What this driver refuses, and why

| Capability | Why |
|---|---|
| consistent_scan | a consistent scan would hold one read transaction across the caller's loop, and bbolt documents that a read-write transaction may need to remap the file and cannot while any read transaction is open, so a write made from inside the loop would deadlock. A scan is a page per transaction instead, which misses nothing present throughout because each page resumes from the last key in order. |
| snapshot | the same reason: a snapshot is a read transaction a caller holds for as long as they like. |
| watch | bbolt publishes no change feed. |
| watch_values | there is no watch to carry a value. |
| watch_prev | there is no watch to carry a previous value. |
| image | the file is already the image. |
| distributed | the file is locked by one process; a second is refused with ErrConflict after Config.LockTimeout. |
| empty_key | bbolt has no empty key. It is refused before the transaction begins. |

## What a caller should know that no table says

A function passed to Txn must reach the store only through the Tx it is given.
bbolt's writer lock is not reentrant, so a call to the store's own methods from
inside the function waits for the transaction it is part of and never returns.

NoSync turns durability from Fsynced into OSBuffered, and bbolt's own
documentation adds that a crash with NoSync on can corrupt the file. The crash
test runs with it off for that reason.

A value written through DB, the escape hatch, is not an envelope and is refused
as corrupt; it can be overwritten through the store.
