---
driver: file
tier: 1
backend: the local filesystem, through the standard library alone
backend_versions: any filesystem this Go runtime can open, with an advisory lock on Unix and a lock file elsewhere
maintainer: "@iqhive/iqkvs-core"
security_plan: ../../SECURITY.md
probed: true
---

# Conformance mapping: driver/file

This is the document section 6 requires of every driver and the driver tier policy repeats:
what each portable operation becomes at the backend, how well the backend does
it, and what this driver refuses. It is checked rather than read. The gate in
`kvtest.CheckMapping` opens a running store and holds every row to it: a
capability the store advertises and this document does not list fails, a row
whose support level differs from the store's fails, and a refusal of something
the store advertises fails. So the tables below cannot drift from the code
without a test going red, which is the only property that makes a document like
this worth writing.

The front matter is a closed set of keys, and a key the checker does not read is
refused rather than ignored, because a key nobody acts on reads like a fact
somebody is held to. The keys are `driver`, `tier`, `backend`,
`backend_versions`, `maintainer`, `security_plan` and `probed`.

The backend here is the filesystem, which makes some of the rows unusual. There
is no wire protocol, so the native column names the system calls rather than
commands, and the store cannot be reconfigured by somebody else while it runs.
There is therefore nothing for a probe to ask a server, and the descriptor
reports itself as probed with no field left unknown, which is the front matter's
`probed: true` and is held to the running store by the same gate as the rows.

## Portable operations

| Capability | Operation | Native | Support | Descriptor |
|---|---|---|---|---|
| ttl | SetTTL, Touch, Persist, GetAndTouch, Expiration | the deadline is a unix second in the file's envelope, written by the same temporary file, fsync and rename as a value | native | TTL.Resolution |
| exists | Exists | open and read the envelope header, because the expiry lives in the file rather than in its metadata | native | Support[exists] |
| batch | GetMany, SetMany, DeleteMany | the single-key operation repeated, since the filesystem groups nothing | native | Limits.MaxBatchOps |
| conditional | Create, Replace | read under the key's stripe lock, then the ordinary write | native | Atomicity |
| version | GetVersioned, CompareAndSwap, CompareAndDelete | the birth and the change count from the envelope, as a sixteen-byte token | native | Support[version] |
| value_cas | CompareAndSwapValue | read and compare the stored bytes under the key's stripe lock, then the ordinary write | native | Support[value_cas] |
| counter | Increment | read, parse the decimal text, add, write, all under the key's stripe lock | native | CounterEncoding |
| swap | Swap | read then write under the key's stripe lock | native | Atomicity |
| scan | Scan, Keys, NewIterator | walk the digest directories with ReadDir, reading each file for its key and value | native | Scan.MayMiss |
| len | Len | walk the digest directories and count the files that have not expired | native | Support[exact_len] |
| exact_len | Len | the same walk, which counts rather than estimates | native | Support[exact_len] |
| bytes | Bytes | the same walk, summing the stored payload of each file | native | Support[exact_bytes] |
| exact_bytes | Bytes | the same walk, which sums rather than estimates | native | Support[exact_bytes] |
| clear | Clear | walk and unlink every value file, leaving the manifest and the lock | native | Support[clear] |
| flush | Flush | fsync each directory, which is the most a store can do for writes the operating system still holds | native | Durability |
| view | View | read the file and lend the caller the buffer for the duration of the call | native | Support[view] |
| persistent | the store itself | the values are files and outlive the process | native | Durability |
| empty_key | every keyed operation | the key is hashed, so the empty key has a digest like any other | native | Support[empty_key] |
| binary_key | every keyed operation | the key is hashed and stored inside the file, so no byte of it reaches a filename | native | Support[binary_key] |
| prefix_delete | DeletePrefix | walk, read each key, unlink the files whose key has the prefix | native | Support[prefix_delete] |
| prefix_len | LenPrefix | the same walk, counting rather than unlinking | native | Support[prefix_len] |

## What this driver refuses, and why

| Capability | Why |
|---|---|
| atomic_batch | nothing groups two files. A rename is atomic for one key and there is no filesystem operation that commits two of them together, so a batch that claimed to be all or nothing would be a lie a caller would build on. |
| ordered_scan | enumeration is in digest order, and a digest carries no information about the key it came from. Config.Ordered makes the order stable between runs; it does not make it key order, and nothing here can produce key order without reading every file first. |
| consistent_scan | a walk reads directory entries as it goes, so a write that lands in a directory the walk has passed is missed and one that lands ahead of it is seen. That is not a point in time and is published as MayMiss rather than dressed up. |
| snapshot | there is no cheap copy of a directory tree, and a snapshot built by copying every file would be a different store rather than a view of this one. |
| watch | the filesystem publishes no change feed this driver could subscribe to. The portable alternatives are polling, which is not a watch, and the platform notification interfaces, which need a dependency this module does not have. |
| watch_values | there is no watch to carry a value. |
| watch_prev | there is no watch to carry a previous value. |
| image | the directory is already the image. A separate one would be a second copy of the same bytes with its own way of going stale. |
| txn | there is no filesystem transaction over several files, and emulating one with a lock would protect only the writers that agreed to use it, which is not isolation. |
| distributed | the directory is locked by one process. A second is refused rather than allowed to corrupt it, so nothing here is shared between processes. |

## What a caller should know that no table says

The store creates its directory at Open, which is the one place this driver
knowingly differs from the rule that a constructor provisions nothing. It is
recorded here rather than hidden, because the driver report names that
clause as a person's judgement and this is the fact that judgement is about.

Every write is a temporary file, an optional fsync and a rename. That is what
makes a value either wholly present or wholly absent after a crash, and it is
also the ceiling on the write rate. A deletion is an unlink and an fsync of the
directory the file was in, which a batch does once for each directory, and a
deletion whose fsync failed is reported as ambiguous. The files a sweep reclaims
are not flushed: one that came back would still be expired. Turning Sync off moves durability from
fsynced to buffered by the operating system, and the descriptor says so rather
than leaving a caller to infer it from the configuration.
