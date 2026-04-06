// Package pebble stores values in Pebble, the LSM tree CockroachDB is built on,
// in one directory, linked into the process.
//
// It is the second of the two embedded drivers section 33 of the design
// asks for, chosen for write throughput where bbolt is chosen for simplicity:
// a write is an append to a log and a memtable rather than a copy-on-write of a
// B+tree path. It is held to the driver report of the design, the definition of
// done for a production driver, by the report in driverreport_test.go, and to its
// conformance mapping, MAPPING.md, by a test that opens a running store.
//
// # The model
//
// Every key the caller writes is stored under a one-byte data prefix, and the
// driver keeps one record of its own under another, so the caller's keyspace
// can be any bytes at all, the empty key included, and a scan, a Clear or a
// DeletePrefix over it never reaches the driver's record. Every value is in the
// envelope the embedded drivers share: the key's write counter, a number
// identifying this life of the key, and an optional expiry.
//
// # What is native and what is composed
//
// A Pebble batch commits atomically, so the batch writes and the atomic batch
// writes are native. A consistent scan reads every page from one Pebble
// snapshot, so it sees the store as it was when it began however long the
// caller's loop takes, and Snapshot hands the same view to a caller to keep.
//
// No Pebble iterator is open while a caller's loop body runs. Pebble requires
// every iterator closed before its database is, and panics on a call after
// Close, so a scan reads a page at a time under the store's read lock and
// hands the page over with the iterator closed, and Close waits for every
// operation inside Pebble to leave.
//
// Pebble has no read-modify-write and no transaction, so Create, Replace,
// CompareAndSwap, Swap and Increment are a read and a write under a lock on the
// key. That is honest here, and it would not be over a remote store, because
// Pebble takes a lock on its directory: no other process can write while this
// one holds it, so a lock in this process is a lock on every writer there is.
// The descriptor says EmulatedStrong for each of them rather than Native. No
// transaction is offered: an indexed batch is not an isolation level.
//
// # Expiry
//
// Pebble has none. The deadline in the envelope is checked on every read, so an
// expired key is never served; the record stays until Sweep removes it, and
// nothing runs Sweep on a schedule.
//
// # Backend version window
//
// The backend is a library linked into the program, so the window is the
// Pebble module this driver's go.mod requires, which compatibility.json records
// for the release. The on-disk format is Pebble's own and moves with Pebble's
// format major version, which Pebble upgrades on open and never downgrades.
//
// # Unsupported capabilities
//
// No transaction, no watch and no image. Nothing distributed: the directory is
// locked by one process, and a second is refused with ErrConflict. Each refusal
// is a row in MAPPING.md.
//
// # Backend configuration the descriptor depends on
//
// None of it is a server's, so nothing is probed and nothing is unknown. NoSync
// turns durability from Fsynced into OSBuffered and adds a note, ReadOnly makes
// every write return an unsupported error, and MaxKeyBytes and MaxValueBytes
// are the published limits.
//
// # The native escape hatch
//
// DB returns the *pebble.DB. Keys there carry this driver's prefix and values
// are envelopes, so a caller reading through it sees neither as written, and
// a value written through it is refused as corrupt.
package pebble
