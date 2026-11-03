# The MySQL and MariaDB driver

`driver/mysql` keeps values in one InnoDB table of a MySQL 8.4 or 9 or a
MariaDB 11.8 or 12 server, through go-sql-driver/mysql. `Open` owns its pool;
`New` borrows a `*sql.DB`. It is Tier 2.

```go
store, err := mysql.Open(ctx, mysql.Config{
	Host: "db.internal:3306", User: "app", Password: os.Getenv("MYSQL_PWD"), Database: "app",
})
```

Neither runs DDL. `mysql.DDL(cfg)` returns the statements an administrator
runs once.

## What it offers

The v1 common set every SQL driver here shares: Get, Set and
Delete; SetTTL, Expiration, Touch and Persist; Exists; Create and Replace;
GetVersioned, CompareAndSwap and CompareAndDelete; Increment; Scan and Keys
in byte order; DeletePrefix; GetMany, SetMany and DeleteMany; Len, Bytes and
Clear.

Beyond it, added after the common set: Swap, a locked read and a write in one
READ COMMITTED transaction (MariaDB's `RETURNING` cannot return the row an
upsert replaced, and neither flavour has it on `UPDATE`); GetAndTouch, the
touch and a read of the row it holds, in one transaction; CompareAndSwapValue,
one `UPDATE` conditioned on the stored value byte for byte; Revision, the
write counter, which starts again at one after a delete or a lapse;
LenPrefix, a count over the prefix's key range; and View through `Open`,
which hands your callback the driver's receive buffer through `sql.RawBytes`
without a copy, valid only until the callback returns. A store from `New`
does not offer View.

The point statements are prepared once per connection and reused. A batch
is a multi-row statement, split into groups of 1 to 128 rows so that no row
is written twice, with the distinct keys in ascending order. Increment is one
`INSERT ... ON DUPLICATE KEY UPDATE` that returns the new value through
`LAST_INSERT_ID`; a value that is not a counter is left alone and reported.

A lapsed row is never served, but it stays in the table until a write
reclaims the key or a sweep removes it. `Store.Sweep(ctx, limit)` removes
lapsed rows in short batches, each a `DELETE ... ORDER BY exp LIMIT n` at
READ COMMITTED (in a transaction of its own over a borrowed pool, whose
isolation is yours), and a positive `SweepInterval` runs it
in the background until `Close`. The default runs no sweeper, so a store that
writes expiring keys and never sweeps keeps growing.

Two MySQL habits are handled for you. Every UPDATE changes the write
counter, so the server's changed-rows count is its matched-rows count. Create
inserts, and on a duplicate key removes the row only if it has lapsed and
inserts again, so its answer is the same whatever a borrowed pool's
`clientFoundRows` says.

`Open`'s sessions run in UTC. A borrowed pool's session settings are yours:
one whose time zone observes daylight saving can serve a key for up to an
hour past its deadline in the hour that repeats.

## Transactions, atomic batches and consistent scans

`Txn` runs REPEATABLE READ and reads every key with `SELECT ... FOR UPDATE`,
which holds the row, or the gap where an absent key would go, until the
commit. Its writes wait in a buffer and are applied in key order at the end.
Every key a transaction touches stays locked from its first use to the
commit, so the descriptor publishes serializable. The function runs again
only after a deadlock (1213), MariaDB's record-changed error (1020) or a key
it read lapsing before the commit, up to `TxnAttempts` times with a jittered
pause. A lock wait timeout (1205) rolls the whole transaction back and comes
back to you.

`AtomicSetMany` is SetMany's statements in one unit, each upsert holding its
row until it ends. `AtomicDeleteMany` is one REPEATABLE READ transaction, so
its DELETE statements lock the gaps of absent keys and no key of the batch
can be inserted between two of them. Both check every item, `MaxBatchOps`
and `MaxBatchBytes` first and never split a batch.

A scan with `Consistent` holds one connection in a REPEATABLE READ READ ONLY
transaction for the whole walk, which holds back purge while it runs, and
fails with `ErrTimeout` at the first page asked for after
`ConsistentScanTimeout` (30 seconds unless set). A pool of one connection
does not offer it.

## Transport security

The same ladder as the PostgreSQL driver: verified TLS, then unverified TLS
(the self-signed certificate MySQL generates for itself connects), then
plaintext only when the server's handshake offers no TLS. The mode reached is
`store.Transport()`, a descriptor note and a log record, and it is the floor
for every later connection. Over plaintext the driver fetches the server's
RSA key to authenticate, which an attacker on the network can replace; use
`verify-full` on an untrusted network.

## What it does not offer

Watches are not in v1, and View is not offered by a store from `New`.
