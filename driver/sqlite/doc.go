// Package sqlite stores values in a SQLite database: one table of keys in one
// file, run in process through ncruces' pure-Go build of SQLite.
//
// It is one of two drivers over internal/sqlkv, the engine-independent core
// the SQL drivers share (the SQL driver design, accepted): the core decides what every
// operation means, when a key has lapsed, what a version token is and which
// failed write may have been applied, and this package supplies SQLite's
// statement text, its connections and its description. It is held to its
// conformance mapping, MAPPING.md, by a test that opens a running store.
//
// # The model
//
// A store owns one table, named by Config.Table, and a one-row meta table
// beside it. A row is a key, its value, a random life drawn when the key is
// created, a write counter that starts at one and moves on every write, and
// an optional deadline in Unix milliseconds. The life and the counter are
// the version, so a token taken before a key was deleted or lapsed never
// matches the key written again, and the counter restarts at one when it is,
// which is bbolt's reading of a revision after a deletion.
//
// Writes go to one writer connection, each inside BEGIN IMMEDIATE with the
// store's clock read after the write lock is taken, at synchronous=FULL.
// Reads go to up to Config.MaxReaders reader connections over WAL, and never
// wait for the writer. Every statement is reset as soon as its last row is
// read, so no connection keeps a snapshot between operations.
//
// Txn and the atomic batches are BEGIN IMMEDIATE on the writer too, so each
// runs alone: Txn is serializable, its writes are buffered and applied in
// key order before COMMIT, and its function runs again only when a key it
// read lapsed before the commit.
//
// One process owns a file: Open takes an exclusive lock beside it,
// <path>-iqkvs.lck, as bbolt does, and a second Open, in this process or
// another, waits Config.LockTimeout and is refused with ErrConflict. The
// lock is flock(2), or on Windows the lock file opened with no sharing; on a
// system with neither (wasm, plan9, illumos, Solaris, AIX) a file database
// is refused with ErrUnsupported, and only an in-memory one opens.
//
// # Backend version window
//
// The backend is a library compiled into the program rather than a server:
// SQLite 3.51.3, translated to Go from WebAssembly by wasm2go and carried by
// github.com/ncruces/go-sqlite3-wasm v1.0.1-0.20260321101821-261d0f98d39c, through
// github.com/ncruces/go-sqlite3 v0.33.0, which go.mod pins exactly because it
// is pre-1.0. compatibility.json records the module for each release. Each
// bump of go-sqlite3 runs, before it is accepted: the value-limit test at
// exactly MaxValueBytes, the file-mode test, the crash tests, the WAL bound
// test and the golden statements, because what changes between its releases
// is behaviour (out-of-memory panics, file modes, directory syncs) that no
// compiler sees.
//
// No cgo is needed, and production code imports only ncruces' root package:
// its database/sql driver registers the name "sqlite3" at initialisation,
// which mattn's driver also registers, and a program linking both would
// panic at start.
//
// # Unsupported capabilities
//
// No watch: SQLite has no change feed a process outside the writer can read.
// No snapshot: a scan reads a page per statement and resets it before
// yielding, so that the caller's loop holds no snapshot; only a scan that
// asks for one with Consistent holds a reader's read transaction, for at
// most Config.ConsistentScanTimeout, and only a store with two readers or
// more offers it. No image: the file is already one. Not distributed: one process owns the file. Each refusal is a row in
// MAPPING.md, and the operations of each group of this driver are added by
// that group and listed there as they land.
//
// # Backend configuration the descriptor depends on
//
// # The native escape hatch: none beyond Path
//
// Path returns the database file. No connection is lent: every connection
// here runs its pragmas, its prepared statements and its interrupt under the
// store's rules, and a statement run on the writer outside them would hold
// the write lock or a snapshot across the store's next operation. A caller
// who needs SQL opens the file with github.com/ncruces/go-sqlite3 in a
// process that does not hold the store open.
//
// # Goroutines
//
// The store starts one only when Config.SweepInterval is positive: a
// sweeper that calls Store.Sweep at that interval, which Close stops and
// waits for. A lapsed row is invisible to every read, scan and count, but it
// stays in the file until a write reclaims its key or a sweep removes it, so
// a store that writes expiring keys and never sweeps grows without bound.
// Store.Sweep removes them in batches of SweepBatch rows, each one bounded
// DELETE inside BEGIN IMMEDIATE.
//
// # Connection string
//
// dsngen:grammar begin
//
//	sqlite|sqlite+memory:///path[?busytimeout=&create=&locktimeout=&maxbatchbytes=&maxbatchops=&maxmemory=&maxvalue=&name=&readers=&recycle=&scanpage=&scanpagebytes=&scantimeout=&sweepbatch=&sweepgrace=&sweepinterval=&table=&txnattempts=]
//
//	busytimeout    duration, such as 100ms or 5s  — BusyTimeout bounds a statement's wait for SQLite's write lock
//	create         true|false                     — Create creates the file, the table, its index and the meta row when they are absent, and puts the file in WAL mode
//	locktimeout    duration, such as 100ms or 5s  — LockTimeout bounds the wait for another process to release the file
//	maxbatchbytes  size, such as 64KiB or 2MB     — MaxBatchBytes bounds a batch's bytes
//	maxbatchops    integer                        — MaxBatchOps bounds a batch's items
//	maxmemory      size, such as 64KiB or 2MB     — MaxMemory is each connection's memory in bytes
//	maxvalue       size, such as 64KiB or 2MB     — MaxValueBytes is the largest value accepted, enforced before any input or output
//	name           string                         — Name identifies this store in its descriptor, for telling two apart
//	readers        integer                        — MaxReaders bounds the reader connections
//	recycle        size, such as 64KiB or 2MB     — RecycleBytes closes, rather than pools, a connection that handled a value larger than this
//	scanpage       integer                        — ScanPage is the rows per scan page when the caller sets no BatchSize
//	scanpagebytes  size, such as 64KiB or 2MB     — ScanPageBytes bounds a scan page's value bytes; a page always holds at least one row
//	scantimeout    duration, such as 100ms or 5s  — ConsistentScanTimeout bounds how long a consistent scan (ScanOptions Consistent) holds its snapshot transaction and its connection; a page asked for after it fails with ErrTimeout
//	sweepbatch     integer                        — SweepBatch is how many lapsed rows one sweep statement removes; a sweep runs as many as it needs, each a short write of its own
//	sweepgrace     duration, such as 100ms or 5s  — SweepGrace is how long past its deadline a row is kept before a sweep may remove it
//	sweepinterval  duration, such as 100ms or 5s  — SweepInterval starts a goroutine that removes lapsed rows at this interval, until Close
//	table          string                         — Table names the table the store's keys live in
//	txnattempts    integer                        — TxnAttempts bounds Txn's attempts when the caller gives none
//
// dsngen:grammar end
package sqlite
