---
driver: mysql
tier: 2
backend: MySQL and MariaDB over the MySQL protocol, through github.com/go-sql-driver/mysql and database/sql; one InnoDB table and its meta table in a database of the caller's server
backend_versions: MySQL 8.4 and 9.x and MariaDB 11.8 and 12.x; the go-sql-driver version this module's go.mod requires is recorded for each release in compatibility.json
maintainer: "@iqhive/iqkvs-core"
security_plan: ../../SECURITY.md
probed: true
---

# Conformance mapping: driver/mysql

What each portable operation becomes in MySQL and MariaDB, how well this
driver does it, and what it refuses. `kvtest.CheckMapping` opens a running
store and holds every row to it: a capability the store advertises and this
document does not list fails, a row whose support level differs from the
store's fails, and a refusal of something the store advertises fails.

One document serves both flavours, because the driver publishes the same
support levels on both: where MariaDB has a faster statement for an
operation, it is an internal path and the level is the one both share.

## Portable operations

| Capability | Operation | Native | Support | Descriptor |
|---|---|---|---|---|
| persistent | the store itself | an InnoDB table; the server's durability is read at Open | native | Durability |
| distributed | the store itself | every client of the server sees the same table | native | Support[distributed] |
| empty_key | every keyed operation | the empty VARBINARY is a key like any other | native | Support[empty_key] |
| binary_key | every keyed operation | keys are VARBINARY, compared bytewise with no padding, always bound as bytes | native | Support[binary_key] |
| ttl | SetTTL, Touch, Persist, Expiration, GetAndTouch | a deadline `exp` in Unix milliseconds, `SYSDATE(6)` rounded up plus the expiry; every read, scan and count filters `exp IS NULL OR exp > SYSDATE(6)` in milliseconds, read on the row once it is locked, and the sweep `exp <= NOW(6)`, the statement's start; Expiration reads `SYSDATE(6)` once, in a derived table of one row, and judges the row live and counts its remaining time by that one reading; GetAndTouch is the Touch's `UPDATE` and a read of the row it now holds, in one READ COMMITTED transaction (neither flavour has `UPDATE ... RETURNING`) | emulated-strong | Expiration |
| exists | Exists | `SELECT 1` on the primary key with the liveness predicate | native | Support[exists] |
| view | View | through Open, the `sql.RawBytes` go-sql-driver fills from its receive buffer, valid while the callback runs: the connection and its row are held until it returns. Through New, over a pool this driver did not configure, View is withdrawn | native | Support[view] |
| batch | GetMany, SetMany, DeleteMany | multi-row statements over the distinct keys in ascending order: `IN` lists padded to 1 to 128 rows, and inserts split into exactly those sizes, inside one transaction when there is more than one | native | Support[batch] |
| conditional | Create, Replace | Create is a plain `INSERT`; on a duplicate key it deletes the row only if it has lapsed and inserts again, so its answer does not depend on clientFoundRows; Replace is an `UPDATE` of a live row that always changes `ver`, so changed rows are matched rows | native | Atomicity |
| version | GetVersioned, CompareAndSwap, CompareAndDelete, Revision | the row's life (63 random bits drawn at creation and at every reclaim) and write counter, with the store's tag, as the token; CAS is one `UPDATE ... WHERE life AND ver` on a live row; Revision is the write counter, `SELECT ver` of a live row | native | Support[version] |
| value_cas | CompareAndSwapValue | one `UPDATE ... WHERE k AND v = old` on a live row, the value compared byte for byte; an absent or lapsed key matches nothing | native | Support[value_cas] |
| counter | Increment | one `INSERT ... ON DUPLICATE KEY UPDATE` whose new value comes back as `LAST_INSERT_ID(expr)` in the OK packet (one row affected: inserted at the delta; two: updated); a lapsed row is reset with a fresh life, a live row's value has the delta added only when it is canonical decimal text of an int64 and the sum is one (the guard is held to `ParseCounter` by a differential test), and any other value fails the statement with a numeric overflow, changes nothing, and is read under `SELECT ... FOR UPDATE` to report why | native | CounterEncoding |
| swap | Swap | `SELECT ... FOR UPDATE` and an `UPDATE` or `INSERT` in one READ COMMITTED transaction; a lapsed row counts as absent. MariaDB's RETURNING does not help: it has none on `UPDATE`, and `INSERT ... ON DUPLICATE KEY UPDATE ... RETURNING` returns the new row | emulated-strong | Support[swap] |
| scan | Scan, Keys | keyset pages over the primary key, live rows only, each page read before it is yielded | native | Scan.Ordered |
| ordered_scan | Scan with Start, End or Reverse | `ORDER BY k` or `k DESC` over VARBINARY keys, which compare bytewise | native | Ordering |
| len | Len | `COUNT(*)` of live rows, O(n) | native | Support[exact_len] |
| exact_len | Len | the same count | native | Support[exact_len] |
| bytes | Bytes | `SUM(LENGTH(k) + LENGTH(v))` of live rows, O(n) | native | Support[exact_bytes] |
| exact_bytes | Bytes | the same sum | native | Support[exact_bytes] |
| clear | Clear | `DELETE FROM` the table, never `TRUNCATE`, keeping the meta row, one statement at the session's isolation: indivisible against readers, and at the READ COMMITTED of Open's sessions not linearizable against concurrent writers (a key inserted after it began survives it, a key updated after it began does not) | emulated-weak | Support[clear] |
| prefix_delete | DeletePrefix | one `DELETE` over `[prefix, successor)` at the session's isolation; the empty prefix is every key; indivisible against readers, not linearizable against concurrent writers at READ COMMITTED, as Clear | emulated-weak | Support[prefix_delete] |
| prefix_len | LenPrefix | `COUNT(*)` of live rows over `[prefix, successor)` on the primary key, O(rows in the range); the empty prefix counts every key | native | Support[prefix_len] |
| atomic_batch | AtomicSetMany, AtomicDeleteMany | AtomicSetMany is SetMany's multi-row upserts, in one statement or one transaction, each holding its row to the end; AtomicDeleteMany is its `DELETE ... IN` statements in one REPEATABLE READ transaction, which locks the gaps of absent keys too; every item is checked first, and a batch beyond MaxBatchOps or MaxBatchBytes is refused with ErrBatchTooLarge and never split | native | Atomicity |
| txn | Txn, TxnWithOptions | REPEATABLE READ; every read is `SELECT ... FOR UPDATE`, holding the row or the absent key's gap to COMMIT, and the writes are buffered and applied in key order at the end, so the transaction is two-phase locked; fn runs again on a deadlock (1213), MariaDB's 1020 or a key read live that lapsed before COMMIT, up to TxnAttempts with a jittered pause; a lock wait timeout (1205) rolls the whole transaction back and is returned | native | TxnIsolation |
| consistent_scan | Scan and Keys with Consistent | every page on one connection inside one REPEATABLE READ READ ONLY transaction, liveness judged by one reading of the server's clock; held for at most ConsistentScanTimeout, and offered only on a pool of at least two connections | native | Scan.Snapshot |

## What this driver refuses, and why

| Capability | Why |
|---|---|
| flush | a commit already reaches the durability the descriptor declares; there is nothing further to wait for. |
| snapshot | a snapshot is a transaction a caller holds open for as long as they like, which holds back purge. |
| image | a consistent copy of a table is the server's own backup tools' work. |
| watch | the binary log is a replication stream, which needs a replica's privileges and provisioning; nothing else publishes changes. |
| watch_values | there is no watch to carry a value. |
| watch_prev | there is no watch to carry a previous value. |

## What a caller should know that no table says

A scan without Consistent reads one page per statement, so no connection
holds a snapshot across the caller's loop. A consistent scan holds one
connection and its snapshot until the walk ends, holding back purge for that
long, and fails with ErrTimeout at the first page asked for after
ConsistentScanTimeout.

Txn's function must reach the store only through its Tx: a write through the
store itself to a key the transaction holds waits for the transaction.

Touch, Persist, Increment and GetAndTouch move a key's version, as every
write does. Revision is the write counter: one when a key is created, and one
again when it is written after a delete or a lapse, as bbolt's revision starts
again after a deletion; within one life it increases with every write.

Liveness is judged by the server's clock, so clients whose clocks disagree
still agree on which keys are live. A lapsed row is invisible to every read,
scan and count, and stays in the table until a write reclaims it or a sweep
removes it. `Store.Sweep(ctx, limit)` removes them a batch at a time (`DELETE ... ORDER BY exp LIMIT n` at READ COMMITTED: autocommit on Open's sessions, which are, and in a READ COMMITTED transaction of its own over a borrowed pool), and a positive `SweepInterval` runs it in a goroutine that `Close` stops. The default
`SweepInterval` is zero, and without a sweep expired rows accumulate.

The transport Open reached (tls-verified, tls-unverified or plaintext) is the
store's `Transport()` and a descriptor note, and it is the floor for every
later connection of the pool.
