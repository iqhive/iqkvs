// Package mysql stores values in a MySQL or MariaDB table: one table of keys
// and a one-row meta table beside it, in a database of the caller's server,
// reached over the MySQL protocol through go-sql-driver/mysql and
// database/sql.
//
// It is a driver over internal/sqlkv, the engine-independent core the SQL
// drivers share (the SQL driver design, accepted): the core decides what every operation
// means, when a key has lapsed, what a version token is and which failed
// write may have been applied, and this package supplies the statement text,
// for MySQL and for MariaDB where they differ, the connector and the
// description. Both flavours are one module with one descriptor: the support
// levels it publishes are the same on either.
//
// Open owns its pool; New borrows a *sql.DB the caller made with
// go-sql-driver. Every statement with arguments is prepared: a hot set of
// them once per connection and reused, the rest per use. Batches are
// multi-row statements in row groups of 1 to 128. Neither runs DDL: DDL
// returns the statements an administrator runs once.
//
// # Capabilities in v1
//
// Get, Set, Delete; SetTTL, Expiration, Touch and Persist; Exists; Create and
// Replace; GetVersioned, CompareAndSwap and CompareAndDelete; Increment;
// Scan and Keys in byte order, keyset paged; DeletePrefix; GetMany, SetMany
// and DeleteMany, and AtomicSetMany and AtomicDeleteMany; Txn, serializable
// by two-phase locking; consistent scans; Len, Bytes and Clear; Ping. Added
// after it: Swap and GetAndTouch (each a locked read and write in one
// transaction), CompareAndSwapValue, Revision, LenPrefix, and View through
// Open. Watches are not in v1 and the descriptor does not offer them.
//
// Create inserts, and on a duplicate key deletes the row only if it has
// lapsed and inserts again, so its answer is the same whatever a borrowed
// pool's clientFoundRows says; every UPDATE changes the write counter, so
// MySQL's changed-rows count is its matched-rows count.
//
// # Transport security
//
// With no configuration a store connects in the best mode the server allows
// (SSLMode prefer, the maintainer's decision M1 in the SQL driver design): TLS with the
// certificate chain and the host name verified; TLS without verification
// when the server offers TLS whose certificate cannot be verified, such as
// the self-signed certificate a server generates for itself; plaintext only
// when the server's handshake offers no TLS. A handshake that fails, a reset
// or a timeout is never a reason to try plaintext. The mode reached at Open
// is reported (Transport, the descriptor's Note, and a warning through
// Config.Logger for every step down) and is the floor for every later
// connection of the pool, which fails rather than reaching less. libpq's
// sslmode values select the mode, and go-sql-driver's tls=true, false,
// skip-verify and preferred are read as verify-full, disable, require and
// prefer.
//
// Under prefer and require an active attacker on the network can impersonate
// the server or force plaintext, and on MySQL that exposes the password
// itself: caching_sha2_password's full authentication and sha256_password
// send it in clear inside the unverified TLS, and fetch the server's RSA key
// unauthenticated over plaintext. verify-full prevents both and is the
// setting for an untrusted network, with Config.TLS's root CA for a private
// authority. A borrowed pool's transport is the caller's. A host that is a
// unix socket's path connects in plaintext, which is no step down: a socket
// crosses no network and carries no TLS, so only prefer and disable are
// accepted for one, and nothing is logged as a warning.
//
// # Backend version window
//
// MySQL 8.4 and 9.x and MariaDB 11.4 and 11.6.x, each on InnoDB. Open and New
// read VERSION() and refuse any other version. The scheme names the flavour,
// and a server that contradicts it is refused.
//
// # Unsupported capabilities
//
// No watch: the binary log is a replication stream, which needs a replica's
// privileges and provisioning. No snapshot and no consistent scan: a scan
// reads a page per statement, so that no connection holds a read view
// across the caller's loop. No flush: a commit already reaches the
// durability the descriptor declares. No image. Each refusal is a row in
// MAPPING.md.
//
// # Backend configuration the descriptor depends on
//
// Durability follows innodb_flush_log_at_trx_commit, log_bin and
// sync_binlog, read at Open and New unless ProbeServer is false (Fsynced
// when the first is 1 and the binary log is off or synced at every commit;
// OSBuffered otherwise); unprobed, the descriptor states the default,
// Fsynced. binlog_format=STATEMENT is refused when probed. Open's sessions
// run in UTC at READ COMMITTED under STRICT_ALL_TABLES; a borrowed pool's
// session settings are the caller's, and one whose time zone observes
// daylight saving can serve a key for an hour past its deadline in the hour
// that repeats. The transport reached at Open is in the descriptor's Note.
//
// # Lapsed rows
//
// A lapsed row is invisible to every read, but it stays in the table and its
// indexes until a write reclaims its key or a sweep removes it. Store.Sweep
// removes them in batches of SweepBatch rows, each one DELETE ... ORDER BY
// exp LIMIT n at READ COMMITTED (Open's sessions are; over a borrowed pool,
// in a READ COMMITTED transaction of its own), which takes no gap locks and
// judges each row's deadline on the version it locks, so a key written
// again meanwhile survives. A positive SweepInterval runs it in a goroutine that Close
// stops. The default starts none, and a store that writes expiring keys
// without sweeping grows without bound.
//
// # The native escape hatch
//
// DB returns the *sql.DB the store issues its statements through, for a
// caller who needs SQL the store does not run. A statement run through it is
// the caller's to classify and to retry.
//
// # Connection string
//
// dsngen:grammar begin
//
//	mysql|mariadb://[user[:password]@]host[,host...]/path[?healthtimeout=&maxbatchbytes=&maxbatchops=&maxidle=&maxidletime=&maxlifetime=&maxvalue=&name=&pool=&prepared=&probe=&rmwattempts=&scanpage=&scanpagebytes=&scantimeout=&sslmode=&sweepbatch=&sweepgrace=&sweepinterval=&table=&txnattempts=]
//
//	healthtimeout  duration, such as 100ms or 5s                 — HealthCheckTimeout bounds Open's one check
//	maxbatchbytes  size, such as 64KiB or 2MB                    — MaxBatchBytes bounds a batch's bytes
//	maxbatchops    integer                                       — MaxBatchOps bounds a batch's items
//	maxidle        integer                                       — MaxIdle bounds the idle connections an owned pool keeps
//	maxidletime    duration, such as 100ms or 5s                 — ConnMaxIdleTime closes a connection idle this long
//	maxlifetime    duration, such as 100ms or 5s                 — ConnMaxLifetime retires a pooled connection after this long
//	maxvalue       size, such as 64KiB or 2MB                    — MaxValueBytes is the largest value accepted, enforced before any input or output
//	name           string                                        — Name identifies this store in its descriptor, for telling two apart
//	pool           integer                                       — MaxConns bounds an owned pool
//	prepared       integer                                       — PreparedStatements is the size of the prepared hot set, the statements prepared once per connection and reused, the point operations first; the rest are prepared for each use
//	probe          true|false                                    — ProbeServer reads the server's durability settings and limits at Open
//	rmwattempts    integer                                       — RMWAttempts bounds the emulated-strong loops
//	scanpage       integer                                       — ScanPage is the rows per scan page when the caller sets no BatchSize
//	scanpagebytes  size, such as 64KiB or 2MB                    — ScanPageBytes bounds a scan page's value bytes
//	scantimeout    duration, such as 100ms or 5s                 — ConsistentScanTimeout bounds how long a consistent scan (ScanOptions Consistent) holds its snapshot transaction and its connection; a page asked for after it fails with ErrTimeout
//	sslmode        prefer|require|verify-ca|verify-full|disable  — SSLMode is libpq's sslmode, which this driver takes too: prefer, the default, tries verified TLS, then unverified TLS, then plaintext only when the server offers no TLS; require demands TLS and reports whether it verified; verify-ca demands a certificate chain to a trusted root; verify-full demands that and the host name, and never steps down; disable connects in plaintext
//	sweepbatch     integer                                       — SweepBatch is how many lapsed rows one sweep statement removes; a sweep runs as many as it needs, each a short write of its own
//	sweepgrace     duration, such as 100ms or 5s                 — SweepGrace is how long past its deadline a row is kept before a sweep may remove it
//	sweepinterval  duration, such as 100ms or 5s                 — SweepInterval starts a goroutine that removes lapsed rows at this interval, until Close
//	table          string                                        — Table names the table the store's keys live in
//	txnattempts    integer                                       — TxnAttempts bounds Txn's attempts when the caller gives none
//
// dsngen:grammar end
package mysql
