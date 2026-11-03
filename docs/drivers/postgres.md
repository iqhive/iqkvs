# The PostgreSQL driver

`driver/postgres` keeps values in one table of a PostgreSQL 15 to 18
database. `Open` runs on pgx v5's own pool; `New` borrows a `*sql.DB` the
program already has. It is Tier 2.

```go
store, err := postgres.Open(ctx, postgres.Config{
	Host: "db.internal:5432", User: "app", Password: os.Getenv("PGPASSWORD"), Database: "app",
})
```

Neither runs DDL. `postgres.DDL(cfg)` returns the statements an administrator
runs once; the store's own role needs SELECT, INSERT, UPDATE and DELETE on
the table and SELECT on its meta table.

## What it offers

The v1 common set every SQL driver here shares: Get, Set and
Delete; SetTTL, Expiration, Touch and Persist; Exists; Create and Replace;
GetVersioned, CompareAndSwap and CompareAndDelete; Increment; Scan and Keys
in byte order; DeletePrefix; GetMany, SetMany and DeleteMany; Len, Bytes and
Clear.

Beyond it, added after the common set: Swap, one upsert returning the old row
on PostgreSQL 18 (native) and a locked `UPDATE ... FROM (SELECT ... FOR
UPDATE)` with an insert for a missing key on 15 to 17 (emulated-strong);
GetAndTouch, one `UPDATE ... RETURNING`; CompareAndSwapValue, one `UPDATE`
conditioned on the stored value byte for byte; Revision, the write counter,
which starts again at one after a delete or a lapse; LenPrefix, a count over
the prefix's key range; and View through `Open`, which hands your callback
pgx's receive buffer without a copy, valid only until the callback returns.
A store from `New` does not offer View, because the database/sql drivers
copy every value before the store sees it, and neither does one with
`ExecMode` exec, whose results come as text that is decoded into a copy.

Each operation is one statement, prepared once per connection by pgx's
statement cache. Increment is one upsert that adds to a live counter, resets
a lapsed one and returns the new value; a value that is not a counter is
left alone and reported. GetMany and DeleteMany are one
statement over an array of keys. SetMany is one pgx batch through `Open`, one
round trip in one implicit transaction, and one transaction through `New`;
either way the distinct keys go in ascending order, so two batches over the
same keys never deadlock.

Liveness and deadlines are judged by the server's clock, so clients whose
clocks disagree still agree on which keys are live. A lapsed row is never
served, but it stays in the table until a write reclaims the key or a sweep
removes it. `Store.Sweep(ctx, limit)` removes lapsed rows in short batches
that skip rows another session has locked, and a positive `SweepInterval`
runs it in the background until `Close`. The default runs no sweeper, so a
store that writes expiring keys and never sweeps keeps growing.

## Transactions, atomic batches and consistent scans

`Txn` runs SERIALIZABLE. Its function reads in the transaction's snapshot and
its writes wait in a buffer; at the end the driver locks the written keys
with `SELECT ... FOR UPDATE`, applies the writes in key order and commits. A
row that changed or vanished since the snapshot fails the lock with a
serialization failure, so a transaction never overwrites a change it did not
see. The function runs again only after a serialization failure, a deadlock
or a key it read lapsing before the commit, up to `TxnAttempts` times with a
jittered pause. Every other operation runs at READ COMMITTED, which
PostgreSQL's serializable guarantee does not cover, so the descriptor
publishes snapshot-read: two transactions that each change a key the other
only read can both commit.

`AtomicSetMany` is SetMany's unit, whose upserts hold their rows until it
ends. `AtomicDeleteMany` locks its rows and then deletes them in one READ
COMMITTED transaction. Both check every item, `MaxBatchOps` and
`MaxBatchBytes` first and never split a batch.

A scan with `Consistent` holds one connection in a REPEATABLE READ READ ONLY
transaction for the whole walk, which holds back vacuum while it runs, and
fails with `ErrTimeout` at the first page asked for after
`ConsistentScanTimeout` (30 seconds unless set). A pool of one connection
does not offer it.

## Transport security

With no configuration the store connects in the best mode the server
allows: TLS with the certificate verified, then TLS without verification
(a self-signed server connects), then plaintext only when the server answers
that it offers no TLS. A failed handshake never falls back to plaintext. The
driver makes the verified attempt itself, because pgx's own `sslmode=prefer`
skips verification. The mode reached is `store.Transport()`, a descriptor
note and a log record (a warning for anything below verified TLS), and every
later connection of the pool must reach it too.

`SSLMode` takes `prefer`, `require`, `verify-ca`, `verify-full` and
`disable`. On an untrusted network use `verify-full`, with `Config.TLS`
naming a private authority's root.

## What it does not offer

Watches are not in v1, and View is not offered by a store from `New`.
