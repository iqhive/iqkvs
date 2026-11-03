# The SQLite driver

`driver/sqlite` keeps values in one table of a SQLite database file, run in
this process through ncruces' build of SQLite, with no cgo. It is Tier 2.

```go
store, err := sqlite.Open(ctx, sqlite.Config{Path: "/var/lib/app/kv.db", Create: true})
```

Or `sqlite:///var/lib/app/kv.db?create=true`. `Create` makes the file and its
tables; without it Open expects a file that `sqlite.DDL` has provisioned.

## What it offers

The v1 common set every SQL driver here shares: Get, Set and
Delete; SetTTL, Expiration, Touch and Persist; Exists; Create and Replace;
GetVersioned, CompareAndSwap and CompareAndDelete; Increment; Scan and Keys
in byte order; DeletePrefix; GetMany, SetMany and DeleteMany; Len, Bytes and
Clear.

Beyond it, added after the common set: Swap and GetAndTouch, each a read and
a write inside one `BEGIN IMMEDIATE`; CompareAndSwapValue, one `UPDATE`
conditioned on the stored value byte for byte; Revision, the write counter,
which starts again at one after a delete or a lapse; LenPrefix, a count over
the prefix's key range; and View, which hands your callback the value in the
engine's own memory without a copy, valid only until the callback returns.

Every write is `BEGIN IMMEDIATE`, its statements and `COMMIT` on the one
writer connection, at `synchronous=FULL` in WAL mode, with the store's clock
read after the write lock is taken. Reads run on reader connections and never
block the writer. GetMany is one `IN` list for up to 128 keys; the write
batches are one transaction over their distinct keys in ascending order.
Increment is one upsert inside the write transaction.

A key's version is its life (random bits drawn when the key is created) and
a write counter that moves on every write, Touch and Persist included. A
token taken before a key was deleted or lapsed never matches the key written
again.

## Transactions, atomic batches and consistent scans

`Txn` and the atomic batches are `BEGIN IMMEDIATE` on the writer, so each
runs alone and the descriptor publishes serializable. A transaction's
writes wait in a buffer and are applied in key order before the commit; its
function runs again only when a key it read lapses before the commit, up to
`TxnAttempts` times. The function must use only its `Tx`: a write through
the store from inside it waits for the writer the transaction holds.

A scan with `Consistent` reads every page on one reader inside one read
transaction, which keeps a checkpoint from resetting the WAL while it runs,
and fails with `ErrTimeout` at the first page asked for after
`ConsistentScanTimeout` (30 seconds unless set). A store with one reader
does not offer it.

## Expiry

A deadline is stored in Unix milliseconds and every read, scan and count
treats a lapsed row as absent. A lapsed row stays in the file until a write
reclaims the key or a sweep removes it. `Store.Sweep(ctx, limit)` removes
lapsed rows in short batches, and a positive `SweepInterval` runs it in the
background until `Close`. The default runs no sweeper, so a store that writes
expiring keys and never sweeps keeps growing.

## What it does not offer

Watches and images are not in v1. One process owns the file: Open takes an
exclusive lock beside it.
