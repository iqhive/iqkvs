// Package integration is the Go side of the container stack in this directory.
//
// The compose file describes backends and the README states the rules a test
// against them obeys. This package is those rules as code, so that a driver's
// integration test inherits them instead of restating them and getting one of
// them slightly wrong.
//
// There are three rules and they are not decorative.
//
// A test skips when IQKVS_IT is unset. An ordinary verify run must never wait
// on a container, so the skip is in the function that hands out addresses
// rather than in each test, and a test cannot reach a backend without passing
// through it.
//
// An address comes from the compose file or from an explicit variable, and from
// nowhere else. The design's rule is that no test targets shared
// infrastructure; the half a program can decide is that this package is the
// only source of an address, that it knows only the compose file's published
// ports, and that an override pointing off this machine is refused until the
// operator says plainly that the machine it names is theirs to break. The other
// half, that no hostname is written into a test somewhere this package cannot
// see, is a source-level check and not this package's to make.
//
// A test works inside a prefix of its own and leaves nothing behind. The prefix
// comes from [github.com/iqhive/iqkvs/kvtest.UniquePrefix], the cleanup removes
// that prefix and nothing else, and the prefix is then read back and asserted
// empty, because a cleanup that failed quietly is how the next run inherits a
// key it did not write.
package integration
