// Package pebblebench holds the Pebble driver's raw-client-versus-adapter
// cells.
//
// the driver report's eleventh item asks every driver in a module of its own for a
// benchmark that prices the adapter against the client library it is built on,
// published with the difference beside it. Pebble's client library is Pebble,
// so the raw arm is a program that opens a Pebble directory and calls Get and
// Set, and the adapter arm is the same operations through driver/pebble.
//
// Like bbolt's cells, these have no wire: Pebble is linked into this process,
// so the four seam figures of section 10 are not counted, asserted on or
// published, which is what harness.RemoteSeam.NoWire says. The table shows a
// dash in those columns.
//
// Each arm opens a directory of its own, because Pebble locks the directory it
// opens. Both arms write without syncing, for the reason bbolt's cells give:
// the cost this row is about is what the driver's key prefix, envelope and
// store surface add to a Pebble call, and a sync at every write would bury it
// on both arms equally. Both arms also silence Pebble's informational log, so
// neither pays for lines the other does not write.
//
// The adapter arm pays for one thing the raw arm has no equivalent of and that
// a reader should know is in the difference: a write takes the key's lock,
// because the driver's compare-and-swap is a read and a batch under it, and an
// unconditional write has to be ordered against one.
package pebblebench
