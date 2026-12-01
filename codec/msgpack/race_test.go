//go:build race

package msgpack_test

// msgpackRaceDetector reports that this binary was built with the race detector.
//
// It matters for one test, the one that decides whether an encoding lands in a
// buffer the caller lent. That is a question about bytes allocated per call,
// and under the detector the bytes charged to an operation are not the
// program's: a loop that allocates nothing at all is charged about a kilobyte
// of the detector's own bookkeeping per iteration, and an encoder that pools a
// buffer internally does not get it back. The figure would be the detector's
// rather than the encoder's, so that test skips here and says so, and
// `make gates` runs it in a plain build where the figure means what it says.
const msgpackRaceDetector = true
