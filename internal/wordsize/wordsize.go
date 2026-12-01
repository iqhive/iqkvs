// Package wordsize refuses a 32-bit build of this library with a message that
// says so.
//
// The library is 64-bit only by decision: the engines pack their
// entries against a 64-bit word, and several limits are constants that do not
// fit a 32-bit int. A 32-bit build used to fail with whichever of those the
// compiler reached first, "MaxEntries (untyped int constant 3758096384)
// overflows int" in memory/internal/swiss among them, which names a symptom and
// sends the reader to the wrong place. It now fails in this package, whose
// 32-bit file names an identifier nothing defines:
//
//	undefined: iqkvs_requires_a_64_bit_platform
//
// Every package of the library that a user can import imports the root
// package, and the root package imports this one, as does every internal
// package that would otherwise fail on a 32-bit build without importing the
// root. The go command builds no package whose dependency failed, so a 32-bit
// build of any of them reports this error and not the overflows behind it.
// The cross-build workflow's make cross-check builds every released module for
// 32-bit platforms and fails if the build stops failing, or fails with any
// error of this repository's other than this one.
package wordsize
