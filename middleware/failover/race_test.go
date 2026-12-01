//go:build race

package failover_test

// raceDetector reports that this binary was built with the race detector.
//
// It matters for one test. The figure this package publishes is what a call
// that succeeds first time costs, and under the detector the bytes and the
// counters charged to an operation include the detector's own bookkeeping, so
// the figure would be its rather than this wrapper's. That test skips here and
// says so, and make gates runs it in a plain build.
const raceDetector = true
