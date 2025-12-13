// Package postgres stores values in a PostgreSQL table: one table of keys and
//
// This edition uses pgxpool's fixed one-second idle health-check threshold.
// IdlePingAfter accepts zero (the default) or one second; other positive
// thresholds are refused until the client exposes a configurable policy.
// a one-row meta table beside it, in a schema of the caller's database,
// reached over PostgreSQL's wire protocol.
//
// It is a driver over internal/sqlkv, the engine-independent core the SQL
// drivers share (the SQL driver design, accepted): the core decides what every operation
// means, when a key has lapsed, what a version token is and which failed
// write may have been applied, and this package supplies PostgreSQL's
// statement text, its connections and its description.
//
// Open owns its pool and runs on pgx v5's native pool (pgxpool) through the
// core's executor seam: each statement is prepared once per connection by
// pgx's statement cache, parameters and results are binary, GetMany and
// DeleteMany are one statement over an array of keys, and SetMany goes as
// one pgx batch, one round trip in one implicit transaction. New borrows a
// *sql.DB the caller made, through any PostgreSQL driver for database/sql,
// and runs SetMany as point statements inside one transaction. Neither runs DDL: DDL returns the statements an administrator
// runs once.
//
// # Capabilities in v1
//
// Get, Set, Delete; SetTTL, Expiration, Touch and Persist; Exists; Create and
// Replace; GetVersioned, CompareAndSwap and CompareAndDelete; Increment;
// Scan and Keys in byte order, keyset paged; DeletePrefix; GetMany, SetMany
// and DeleteMany, and AtomicSetMany and AtomicDeleteMany; Txn, at
// snapshot-read isolation; consistent scans; Len, Bytes and Clear; Ping.
// Added after it: Swap (one statement on PostgreSQL 18, a locked rewrite
// before it), GetAndTouch, CompareAndSwapValue, Revision, LenPrefix, and View
// through Open. Watches are not in v1 and the descriptor does not offer them.
//
// # Transport security
//
// With no configuration a store connects in the best mode the server allows
// (SSLMode prefer, the maintainer's decision M1 in the SQL driver design): TLS with the
// certificate chain and the host name verified; TLS without verification
// when the server offers TLS whose certificate cannot be verified, such as a
// self-signed one; plaintext only when the server answers that it offers no
// TLS at all. A handshake that fails, a reset or a timeout is never a reason
// to try plaintext. The mode reached at Open is reported (Transport, the
// descriptor's Note, and a warning through Config.Logger for every step
// down) and is the floor for every later connection of the pool, which fails
// rather than reaching less. libpq's other modes are accepted: require
// demands TLS, verify-ca a certificate chain to a trusted root, verify-full
// that and the host name, and disable connects in plaintext; allow is
// refused. Under prefer and require an active attacker on the network can
// impersonate the server or force plaintext; verify-full prevents both and
// is the setting for an untrusted network, with Config.TLS's root CA for a
// private authority. A borrowed pool's transport is the caller's. A host
// that is a unix-socket directory connects in plaintext, which is no step
// down: a socket crosses no network and carries no TLS, so only prefer and
// disable are accepted for one, and nothing is logged as a warning.
//
// # Connection poolers
//
// Behind PgBouncer in transaction pooling mode, each statement and each
// transaction may run on a different server connection, so a statement
// prepared on one is not there on the next. PgBouncer 1.21 and later track
// protocol-level prepared statements when max_prepared_statements is above
// zero (it is 200 by default in 1.25), and the default ExecMode,
// cache_statement, works through them unchanged. With max_prepared_statements
// = 0, or an older PgBouncer, set ExecMode to exec, which prepares nothing
// that outlives its statement: cache_statement fails at Open there with a
// prepared-statement error (SQLSTATE 42P05). New over a borrowed pool sends
// what the caller's pool sends: pgx's stdlib with QueryExecModeExec works.
// The suites run through PgBouncer 1.25 with max_prepared_statements = 0
// (IQKVS_POSTGRES_PGBOUNCER_ADDR). Session pooling needs nothing.
//
// # Backend version window
//
// PostgreSQL 15 to 18. Open and New read server_version_num and refuse a
// server older than 15.
//
// # Unsupported capabilities
//
// No watch: LISTEN and NOTIFY lose what happens during a disconnect, and
// logical decoding needs a replication slot, which is provisioning. No
// snapshot and no consistent scan: a scan reads a page per statement, so
// that no connection holds a snapshot across the caller's loop, which would
// hold back vacuum. No flush: a commit already reaches the durability the
// descriptor declares. No image. No View from New: the database/sql drivers
// copy every column before the store sees it. No View with ExecMode exec
// either: its results come in text format, and a bytea's hex is decoded
// into a copy. Each refusal is a row in MAPPING.md.
//
// # Backend configuration the descriptor depends on
//
// Durability follows the server's fsync and synchronous_commit, read at Open
// and New unless ProbeServer is false (Fsynced when fsync is on and
// synchronous_commit is not off; OSBuffered otherwise); unprobed, the
// descriptor states the default, Fsynced. The meta read runs whatever
// ProbeServer says, because it reads the store's own table. The transport
// reached at Open is in the descriptor's Note.
//
// # Lapsed rows
//
// A lapsed row is invisible to every read, but it stays in the table and its
// indexes until a write reclaims its key or a sweep removes it. Store.Sweep
// removes them in batches of SweepBatch rows, one short statement each, that
// lock the rows they take with FOR UPDATE SKIP LOCKED and re-check the
// deadline on the locked row, so a key written again meanwhile survives and
// two sweepers never wait on each other. A positive SweepInterval runs it in a
// goroutine that Close stops. The default starts none, and a store that
// writes expiring keys without sweeping grows without bound; pg_cron calling
// a DELETE of the same shape is the alternative for a deployment that wants
// one sweeper for many clients.
//
// # The native escape hatch
//
// Pool returns Open's *pgxpool.Pool and DB returns New's *sql.DB, for a
// caller who needs SQL the store does not run. A statement run through
// either is the caller's to classify and to retry.
//
// # Connection string
//
// dsngen:grammar begin
//
//	postgres|postgresql://[user[:password]@]host[,host...]/path[?appname=&execmode=&healthtimeout=&idleping=&maxbatchbytes=&maxbatchops=&maxidle=&maxidletime=&maxlifetime=&maxvalue=&name=&pool=&probe=&rmwattempts=&scanpage=&scanpagebytes=&scantimeout=&schema=&sslmode=&sweepbatch=&sweepgrace=&sweepinterval=&table=&txnattempts=]
//
//	appname        string                                        — ApplicationName is reported to the server as application_name
//	execmode       cache_statement|exec                          — ExecMode is how statements are sent: cache_statement, the default, or exec for a transaction-mode pooler that keeps no prepared statements
//	healthtimeout  duration, such as 100ms or 5s                 — HealthCheckTimeout bounds Open's one check
//	idleping       duration, such as 100ms or 5s                 — IdlePingAfter pings a connection idle longer than this before it is reused
//	maxbatchbytes  size, such as 64KiB or 2MB                    — MaxBatchBytes bounds a batch's bytes
//	maxbatchops    integer                                       — MaxBatchOps bounds a batch's items
//	maxidle        integer                                       — MaxIdle bounds the idle connections an owned pool keeps
//	maxidletime    duration, such as 100ms or 5s                 — ConnMaxIdleTime closes a connection idle this long
//	maxlifetime    duration, such as 100ms or 5s                 — ConnMaxLifetime retires a pooled connection after this long
//	maxvalue       size, such as 64KiB or 2MB                    — MaxValueBytes is the largest value accepted, enforced before any input or output
//	name           string                                        — Name identifies this store in its descriptor, for telling two apart
//	pool           integer                                       — MaxConns bounds an owned pool
//	probe          true|false                                    — ProbeServer reads the server's durability settings and limits at Open
//	rmwattempts    integer                                       — RMWAttempts bounds the emulated-strong loops
//	scanpage       integer                                       — ScanPage is the rows per scan page when the caller sets no BatchSize
//	scanpagebytes  size, such as 64KiB or 2MB                    — ScanPageBytes bounds a scan page's value bytes
//	scantimeout    duration, such as 100ms or 5s                 — ConsistentScanTimeout bounds how long a consistent scan (ScanOptions Consistent) holds its snapshot transaction and its connection; a page asked for after it fails with ErrTimeout
//	schema         string                                        — Schema qualifies every identifier
//	sslmode        prefer|require|verify-ca|verify-full|disable  — SSLMode is libpq's sslmode: prefer, the default, tries verified TLS, then unverified TLS, then plaintext only when the server offers no TLS; require demands TLS and reports whether it verified; verify-ca demands a certificate chain to a trusted root; verify-full demands that and the host name, and never steps down; disable connects in plaintext
//	sweepbatch     integer                                       — SweepBatch is how many lapsed rows one sweep statement removes; a sweep runs as many as it needs, each a short write of its own
//	sweepgrace     duration, such as 100ms or 5s                 — SweepGrace is how long past its deadline a row is kept before a sweep may remove it
//	sweepinterval  duration, such as 100ms or 5s                 — SweepInterval starts a goroutine that removes lapsed rows at this interval, until Close
//	table          string                                        — Table names the table the store's keys live in
//	txnattempts    integer                                       — TxnAttempts bounds Txn's attempts when the caller gives none
//
// dsngen:grammar end
package postgres
