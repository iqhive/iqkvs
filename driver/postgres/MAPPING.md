---
driver: postgres
tier: 2
backend: PostgreSQL over its wire protocol, through pgx v5's native connection (pgxpool and pgconn) for Open and through database/sql for New over a borrowed pool; one table and its meta table in a schema of the caller's database
backend_versions: PostgreSQL 15, 16, 17 and 18, and hosted services that pass the same checks; the pgx version this module's go.mod requires is recorded for each release in compatibility.json
maintainer: "@iqhive/iqkvs-core"
security_plan: ../../SECURITY.md
probed: true
---

# Conformance mapping: driver/postgres

What each portable operation becomes in PostgreSQL, how well this driver does
it, and what it refuses. `kvtest.CheckMapping` opens a running store and holds
every row to it: a capability the store advertises and this document does not
list fails, a row whose support level differs from the store's fails, and a
refusal of something the store advertises fails.

## Portable operations

| Capability | Operation | Native | Support | Descriptor |
|---|---|---|---|---|
| persistent | the store itself | a logged table; the server's durability is read at Open | native | Durability |
| distributed | the store itself | every client of the server sees the same table | native | Support[distributed] |
| empty_key | every keyed operation | the empty bytea is a key like any other | native | Support[empty_key] |
| binary_key | every keyed operation | keys are bytea, compared bytewise, always bound as bytes | native | Support[binary_key] |
| ttl | SetTTL, Touch, Persist, Expiration, GetAndTouch | a deadline `exp` in Unix milliseconds, `clock_timestamp()` rounded up plus the expiry, so a wait for the lock of a row the write then updates never makes it early, while an inserted row's, computed before the INSERT waits on another transaction's insert of the key or its delete of the key's row, can be (the descriptor's insert deadline window); every read, scan and count filters `exp IS NULL OR exp > statement_timestamp()` in milliseconds, and a write judges an existing row by `clock_timestamp()` once it holds the row's lock, which Touch, Persist and GetAndTouch take first in a `MATERIALIZED` CTE, so that a key that lapses during a lock wait is lapsed to them; GetAndTouch is one `UPDATE ... RETURNING v` | emulated-strong | Expiration |
| exists | Exists | `SELECT 1` on the primary key with the liveness predicate | native | Support[exists] |
| view | View | through Open, pgconn's receive buffer for the row, valid while the callback runs: the connection and its row are held until it returns. Through New the database/sql drivers have already copied every value, and with ExecMode exec the results come in text format and a bytea is decoded into a copy, so View is withdrawn in both | native | Support[view] |
| batch | GetMany, SetMany, DeleteMany | GetMany and DeleteMany are one statement over a bytea array, `k = ANY(...)`; SetMany is a Set per distinct key in ascending order, in one pgx batch (one round trip and one implicit transaction) through Open and in one transaction through New | native | Support[batch] |
| conditional | Create, Replace | Create is one `INSERT ... ON CONFLICT (k) DO UPDATE ... WHERE` the row has lapsed, so a lapsed key is reclaimed and a live one left alone; Replace is an `UPDATE` of a live row, which it locks first in a `MATERIALIZED` CTE and judges after the lock | native | Atomicity |
| version | GetVersioned, CompareAndSwap, CompareAndDelete, Revision | the row's life (63 random bits drawn at creation and at every reclaim) and write counter, with the store's tag, as the token; CAS is one `UPDATE ... WHERE life AND ver` on a live row, locked first as Replace's; Revision is the write counter, `SELECT ver` of a live row | native | Support[version] |
| value_cas | CompareAndSwapValue | one `UPDATE ... WHERE k AND v = old` on a live row, locked first as Replace's, the value compared byte for byte; an absent or lapsed key matches nothing | native | Support[value_cas] |
| counter | Increment | one `INSERT ... ON CONFLICT DO UPDATE ... WHERE` guard `RETURNING v`: a lapsed row is reset to the delta with a fresh life, a live row's value has the delta added only when it is canonical decimal text of an int64 and the sum is one (the guard is held to `ParseCounter` by a differential test); a value the guard refuses is left alone and read under `SELECT ... FOR UPDATE` to report why | native | CounterEncoding |
| swap | Swap | on PostgreSQL 18, Set's upsert with `RETURNING old.v`, one statement; on 15 to 17, an `UPDATE ... FROM` a locking CTE of the row, returning what it replaced, and when the key has no row an `INSERT ... ON CONFLICT`, the round run again after a lost insert race, up to RMWAttempts; a lapsed row counts as absent | native (PostgreSQL 18 and later) or emulated-strong (PostgreSQL 15 to 17) | Support[swap] |
| scan | Scan, Keys | keyset pages over the primary key, live rows only, each page read before it is yielded | native | Scan.Ordered |
| ordered_scan | Scan with Start, End or Reverse | `ORDER BY k` or `k DESC` over bytea keys, which compare bytewise | native | Ordering |
| len | Len | `count(*)` of live rows, O(n) | native | Support[exact_len] |
| exact_len | Len | the same count | native | Support[exact_len] |
| bytes | Bytes | `sum(octet_length(k) + octet_length(v))` of live rows, O(n) | native | Support[exact_bytes] |
| exact_bytes | Bytes | the same sum | native | Support[exact_bytes] |
| clear | Clear | `DELETE FROM` the table, never `TRUNCATE`, keeping the meta row, one statement at READ COMMITTED: indivisible against readers, not linearizable against concurrent writers (a key inserted after it began survives it, a key updated after it began does not) | emulated-weak | Support[clear] |
| prefix_delete | DeletePrefix | one `DELETE` over `[prefix, successor)` at READ COMMITTED; the empty prefix is every key; indivisible against readers, not linearizable against concurrent writers, as Clear | emulated-weak | Support[prefix_delete] |
| prefix_len | LenPrefix | `count(*)` of live rows over `[prefix, successor)` on the primary key, O(rows in the range); the empty prefix counts every key | native | Support[prefix_len] |
| atomic_batch | AtomicSetMany, AtomicDeleteMany | AtomicSetMany is SetMany's upserts, in one pgx batch (one implicit transaction) or one READ COMMITTED transaction, each holding its row to the end; AtomicDeleteMany locks the keys' rows in key order with `SELECT ... FOR UPDATE` and deletes them in one READ COMMITTED transaction, so a row updated meanwhile is deleted and a key inserted after the delete's snapshot survives, as serially; every item is checked first, and a batch beyond MaxBatchOps or MaxBatchBytes is refused with ErrBatchTooLarge and never split | native | Atomicity |
| txn | Txn, TxnWithOptions | SERIALIZABLE; reads in the snapshot, writes buffered and, at the end, locked with `SELECT ... FOR UPDATE` (a serialization failure on a row changed since the snapshot) and applied in key order; fn runs again on 40001, 40P01 or a key read live that lapsed before COMMIT, up to TxnAttempts with a jittered pause; published snapshot-read, because every other operation runs at READ COMMITTED, outside PostgreSQL's serializable guarantee | native | TxnIsolation |
| consistent_scan | Scan and Keys with Consistent | every page on one connection inside one REPEATABLE READ READ ONLY transaction, liveness judged by one reading of the server's clock; held for at most ConsistentScanTimeout, holding back vacuum while it is, and offered only on a pool of at least two connections | native | Scan.Snapshot |

## What this driver refuses, and why

| Capability | Why |
|---|---|
| flush | a commit already reaches the durability the descriptor declares; there is nothing further to wait for. |
| snapshot | a snapshot is a transaction a caller holds open for as long as they like, which holds back vacuum. |
| image | a consistent copy of a table is the database's own backup tools' work. |
| watch | LISTEN and NOTIFY lose what happens during a disconnect, and logical decoding needs a replication slot, which is provisioning. |
| watch_values | there is no watch to carry a value. |
| watch_prev | there is no watch to carry a previous value. |

## What a caller should know that no table says

A scan without Consistent reads one page per statement, so no connection
holds a snapshot across the caller's loop. A consistent scan holds one
connection and its snapshot until the walk ends, holding back vacuum for that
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
removes it. `Store.Sweep(ctx, limit)` removes them a batch at a time (`DELETE ... WHERE ctid = ANY(ARRAY(SELECT ctid ... ORDER BY exp LIMIT n FOR UPDATE SKIP LOCKED))`, the deadline re-checked on the locked row), and a positive `SweepInterval` runs it in a goroutine that `Close` stops. The default
`SweepInterval` is zero, and without a sweep expired rows accumulate.

The transport Open reached (tls-verified, tls-unverified or plaintext) is the
store's `Transport()` and a descriptor note, and it is the floor for every
later connection of the pool.
