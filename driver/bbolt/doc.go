// Package bbolt stores values in a bbolt database: one file, one writer, a B+tree
// of pages, pure Go.
//
// It is the first of the embedded drivers section 33 of the design asks
// for, and the simplest durable ordered transactional store there is. Every
// operation is one bbolt transaction. bbolt allows one read-write transaction at
// a time, so a conditional write, a compare-and-swap and an increment are
// atomic without any lock of this package's own: the check and the write are
// one serialised transaction.
//
// It is held to the driver report of the design, the definition of done for a
// production driver, by the report in driverreport_test.go, and to its
// conformance mapping, MAPPING.md, by a test that opens a running store.
//
// # The model
//
// A store owns one bucket in the file, named by Config.Bucket. Keys are the
// bucket's keys and enumeration is its cursor, so a scan is in bytewise key
// order, forwards or backwards, bounded by a prefix and a half-open range.
// Clear empties that bucket and nothing else.
//
// Every value is stored in an envelope: a format byte, the key's write
// counter, a number identifying this life of the key, and an optional expiry
// in unix milliseconds. The counter and the life together are the version a
// compare-and-swap is conditioned on, and the life is what stops a token taken
// before a key was deleted from matching the key written again. The life comes
// from the bucket's sequence, which bbolt persists in the same transaction as
// the write, so it is never reissued, even after a crash.
//
// # Expiry
//
// bbolt has none. The deadline in the envelope is checked on every read, in the
// same transaction as the read, so an expired key is never served; the record
// stays in the file until Sweep removes it, and nothing runs Sweep on a
// schedule. The descriptor says LogicallyEnforced, with the capability at
// EmulatedStrong.
//
// # Backend version window
//
// The backend is a library linked into the program rather than a server, so
// the window is the bbolt module this driver's go.mod requires, which
// compatibility.json records for the release. The file format is bbolt's, and a
// file written by one bbolt version is read by the next as bbolt promises; a
// file whose values were written by something other than this driver is
// refused value by value as corrupt rather than served.
//
// # Unsupported capabilities
//
// No watch, no snapshot and no consistent scan: a scan reads a page per
// transaction, because a read transaction held across the caller's loop would
// deadlock a write made from inside it, which bbolt documents. No image, and
// nothing distributed: the file is locked by one process, and a second is
// refused with ErrConflict after Config.LockTimeout. The empty key is refused,
// because bbolt has none. Each refusal is a row in MAPPING.md.
//
// # Backend configuration the descriptor depends on
//
// None of it is a server's, so nothing is probed and nothing is unknown. What
// the descriptor follows is this driver's own configuration: NoSync turns
// durability from Fsynced into OSBuffered and adds a note, ReadOnly makes
// every write return an unsupported error, and MaxValueBytes is the published
// limit.
//
// # The native escape hatch
//
// DB returns the *bbolt.DB. A caller who writes through it bypasses the
// envelope, and this store refuses such a value as corrupt; one who reads
// through it sees envelopes rather than values.
package bbolt
