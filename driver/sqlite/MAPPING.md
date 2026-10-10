---
driver: sqlite
tier: 2
backend: SQLite, compiled into the process through github.com/ncruces/go-sqlite3 (WebAssembly translated to Go, no cgo); one table and its meta table in one database file
backend_versions: SQLite 3.53.4 through github.com/ncruces/go-sqlite3 v0.35.6, pinned exactly in go.mod and recorded for each release in compatibility.json
maintainer: "@iqhive/iqkvs-core"
security_plan: ../../SECURITY.md
probed: true
---

# Conformance mapping: driver/sqlite

What each portable operation becomes in SQLite, how well this driver does it,
and what it refuses. `kvtest.CheckMapping` opens a running store and holds
every row to it: a capability the store advertises and this document does not
list fails, a row whose support level differs from the store's fails, and a
refusal of something the store advertises fails.

The backend is a library in this process, so nothing is a server's setting:
the pragmas the descriptor rests on are set and read back on every connection
at Open, and the descriptor is probed in that sense.

Every write is `BEGIN IMMEDIATE`, its statements and `COMMIT` on the one
writer connection, with the store's clock read after the write lock is taken.
A live row is one whose `exp` is NULL or later than that clock.

## Portable operations

| Capability | Operation | Native | Support | Descriptor |
|---|---|---|---|---|
| persistent | the store itself | a database file at `synchronous=FULL` in WAL mode, every commit fsynced | native | Durability |
| empty_key | every keyed operation | the empty BLOB is a key like any other, bound as a zero-length blob | native | Support[empty_key] |
| binary_key | every keyed operation | keys are STRICT BLOBs compared with memcmp | native | Support[binary_key] |
| ttl | SetTTL, Touch, Persist, Expiration, GetAndTouch | a deadline `exp` in Unix milliseconds, `@now + @ttl` rounded up; every read, scan and count filters `exp IS NULL OR exp > @now`; a lapsed row stays until a write reclaims it or a sweep removes it: `Store.Sweep(ctx, limit)`, a bounded `DELETE` per batch inside `BEGIN IMMEDIATE`, run in a goroutine when `SweepInterval` is positive (default zero: without a sweep expired rows accumulate); GetAndTouch is the Touch's `UPDATE` and a read of the row inside one `BEGIN IMMEDIATE` | emulated-strong | Expiration |
| exists | Exists | `SELECT 1` on the primary key with the liveness predicate | native | Support[exists] |
| view | View | the value's column memory as the engine lends it (`sqlite3_column_blob`), valid while the callback runs: the reader connection and its row are held until it returns | native | Support[view] |
| batch | GetMany, SetMany, DeleteMany | GetMany is one `SELECT ... WHERE k IN (...)` over up to 128 distinct keys, padded to a row bucket, and several inside one read transaction past that; SetMany and DeleteMany are point statements over the distinct keys in ascending order inside one `BEGIN IMMEDIATE`; an invalid item is reported by position and the rest written together | native | Support[batch] |
| conditional | Create, Replace | Create is one `INSERT ... ON CONFLICT DO UPDATE ... WHERE` the row has lapsed, so a lapsed key is reclaimed and a live one left alone; Replace is an `UPDATE` of a live row | native | Atomicity |
| version | GetVersioned, CompareAndSwap, CompareAndDelete, Revision | the row's life (63 random bits drawn at creation and at every reclaim) and write counter, with the store's tag, as the token; CAS is one `UPDATE ... WHERE life AND ver` on a live row; Revision is the write counter, `SELECT ver` of a live row | native | Support[version] |
| value_cas | CompareAndSwapValue | one `UPDATE ... WHERE k AND v = old` on a live row, the value compared byte for byte; an absent or lapsed key matches nothing | native | Support[value_cas] |
| counter | Increment | one `INSERT ... ON CONFLICT DO UPDATE ... WHERE` guard `RETURNING v` inside `BEGIN IMMEDIATE`, its one row drained before the statement is reset; a lapsed row is reset to the delta with a fresh life, a live row's value has the delta added only when it is canonical decimal text of an int64 and the sum is one (the guard is held to `ParseCounter` by a differential test); a value the guard refuses is left alone and read again to report why | native | CounterEncoding |
| swap | Swap | read the row and write it inside one `BEGIN IMMEDIATE`; a lapsed row counts as absent and is written as a new key | emulated-strong | Support[swap] |
| scan | Scan, Keys | keyset pages over the primary key, live rows only, each page read and reset before it is yielded | native | Scan.Ordered |
| ordered_scan | Scan with Start, End or Reverse | `ORDER BY k` or `k DESC` over BLOB keys, which SQLite compares with memcmp | native | Ordering |
| len | Len | `count(*)` of live rows, O(n) | native | Support[exact_len] |
| exact_len | Len | the same count | native | Support[exact_len] |
| bytes | Bytes | `sum(length(k) + length(v))` of live rows, O(n) | native | Support[exact_bytes] |
| exact_bytes | Bytes | the same sum | native | Support[exact_bytes] |
| clear | Clear | `DELETE FROM` the table, keeping the meta row | native | Support[clear] |
| prefix_delete | DeletePrefix | one `DELETE` over `[prefix, successor)`; the empty prefix is every key | native | Support[prefix_delete] |
| prefix_len | LenPrefix | `count(*)` of live rows over `[prefix, successor)` on the primary key, O(rows in the range); the empty prefix counts every key | native | Support[prefix_len] |
| atomic_batch | AtomicSetMany, AtomicDeleteMany | the batch's statements inside one `BEGIN IMMEDIATE`, every item checked first; a batch beyond MaxBatchOps or MaxBatchBytes is refused with ErrBatchTooLarge and never split | native | Atomicity |
| txn | Txn, TxnWithOptions | `BEGIN IMMEDIATE` on the writer before fn runs, fn's reads on that connection, its writes buffered and applied in key order at the end, then `COMMIT`; every transaction runs alone, and fn runs again only on a conflict, up to TxnAttempts with a jittered pause | native | TxnIsolation |
| consistent_scan | Scan and Keys with Consistent | every page on one reader inside one deferred read transaction, which holds its WAL snapshot for the walk, liveness judged by one clock reading; held for at most ConsistentScanTimeout, and offered only with at least two readers | native | Scan.Snapshot |

## What this driver refuses, and why

| Capability | Why |
|---|---|
| snapshot | a snapshot is a read transaction a caller holds for as long as they like, which keeps the WAL from being reset; a consistent scan holds one only for its own walk, bounded by ConsistentScanTimeout. |
| image | the database file is already the image; copy it while no store holds it open. |
| watch | SQLite publishes no change feed that another connection can read. |
| watch_values | there is no watch to carry a value. |
| watch_prev | there is no watch to carry a previous value. |
| distributed | one process owns the file: Open takes an exclusive lock beside it, and a second Open is refused after Config.LockTimeout. |

## What a caller should know that no table says

A scan without Consistent reads one page per statement and resets it before
yielding, so no connection holds a snapshot across the caller's loop; each
page resumes strictly after the last key in order, so nothing present
throughout is missed or repeated. A consistent scan holds one reader and its
WAL snapshot until the walk ends, which keeps a checkpoint from resetting the
WAL for that long.

Txn's function must reach the store only through its Tx: the transaction
holds the one writer, so a write through the store itself from inside it
waits until its own context ends.

Touch, Persist, Increment and GetAndTouch move a key's version, as every
write does. Revision is the write counter: one when a key is created, and one
again when it is written after a delete or a lapse, as bbolt's revision starts
again after a deletion; within one life it increases with every write.

Resident memory can reach about the number of readers times two times the
largest value served: each connection is its own WebAssembly instance whose
memory grows and never shrinks, and a connection that handled a value larger
than Config.RecycleBytes is closed rather than pooled for that reason.

The `-wal` file takes the database file's mode. The `-shm` file takes the
process's umask, which go-sqlite3 does not let a caller change; it holds the
WAL index, not values.

Rotate the meta table's `store_id` (`UPDATE "iqkvs_meta" SET store_id =
randomblob(16)`) after restoring a copy of the file, so that tokens and
cursors taken from the original are refused by the copy.
