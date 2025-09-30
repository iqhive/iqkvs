// Package bboltbench holds the bbolt driver's raw-client-versus-adapter cells.
//
// the driver report's eleventh item asks every driver in a module of its own for a
// benchmark that prices the adapter against the client library it is built on,
// published with the difference beside it. bbolt's client library is bbolt, so
// the raw arm is a program that opens a bbolt file and calls Get and Put on a
// bucket, and the adapter arm is the same operations through driver/bbolt.
//
// Two decisions about the arms are worth stating because a reader could
// reasonably expect the opposite.
//
// Each arm opens a file of its own. bbolt takes an exclusive lock on the file
// it opens, so two arms cannot share one, and the population the shape writes
// goes through each arm's own handles anyway. Two files in one directory under
// the same filesystem is the closest thing to a shared backend this backend
// has.
//
// Both arms run with syncing off. The cost this row is about is what the
// driver's envelope, key validation and store surface add to a bbolt call, and
// an fsync at every commit is a millisecond of disk that would bury it on both
// arms equally. A row measured with syncing on would be a row about the disk.
// The driver's own conformance suite runs both settings; this cell measures the
// one where the difference is visible.
package bboltbench
