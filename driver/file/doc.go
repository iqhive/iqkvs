// Package file stores each value in its own file, in one directory.
//
// It exists so that every user of this library has a persistent backend without
// adding a dependency, and so that the conformance suite has a durable target
// written entirely against the standard library. It is the reference for what
// a driver has to do: validate, classify errors honestly, describe itself
// accurately, and never claim an operation it cannot perform.
//
// # This is not a database
//
// There is no journal, no compaction, no write-ahead log and no background
// maintenance beyond an expiry sweep you ask for. Every write creates a
// temporary file, fsyncs it, and renames it over the target, which is what
// makes a value either wholly present or wholly absent after a crash, and
// which also means a write costs two or three system calls plus a disk flush.
// At a few hundred writes a second on a spinning disk, or a few thousand on
// SSD, that is the ceiling. Reads are a stat and an open.
//
// It is a good fit for configuration, small caches that must survive a
// restart, test fixtures, and single-process tools. It is a poor fit for
// anything with a write rate, for large numbers of small keys where one inode
// per key is wasteful, or for concurrent access from several processes: the
// directory is locked, and a second process is refused rather than allowed to
// corrupt it.
//
// # Layout
//
// Each key is hashed with SHA-256 and stored under its hexadecimal digest,
// spread over Config.Fanout levels of two-character subdirectories. The key
// itself is stored inside the file, because the filename is a digest and an
// enumeration has to return the keys the caller wrote. A MANIFEST file records
// the format version and the fan-out, so a directory opened with a different
// fan-out is refused rather than silently half-read. A LOCK file holds an
// advisory lock for the lifetime of the store.
//
// # Ordering
//
// Enumeration order is the order of the digests, not of the keys. Setting
// Config.Ordered makes that order deterministic across runs; it does not make
// it key order, and the descriptor therefore reports the store as unordered.
// Range bounds and reverse enumeration are unsupported for the same reason.
//
// # Connection strings
//
// dsngen:grammar begin (generated from the Config tags; edit those, not this)
//
//	file:///path[?breakstalelock=&fanout=&maxkey=&maxvalue=&name=&ordered=&readonly=&sync=]
//
//	breakstalelock  true|false                  — BreakStaleLock removes a lock file left behind by a process that died
//	fanout          integer                     — Fanout is how many levels of two-character subdirectories the digests are spread over, from 0 to 3
//	maxkey          integer                     — MaxKeyBytes is the longest key accepted
//	maxvalue        size, such as 64KiB or 2MB  — MaxValueBytes is the largest value accepted
//	name            string                      — Name identifies this store in its descriptor, for telling two apart
//	ordered         true|false                  — Ordered makes enumeration order deterministic by sorting each directory listing
//	readonly        true|false                  — ReadOnly opens an existing directory without taking the write lock and refuses every write
//	sync            true|false                  — Sync fsyncs each write and its directory before returning
//
// dsngen:grammar end
package file
