//go:build race

package loader_test

// raceDetector reports that this binary was built with the race detector.
//
// The figure this package publishes is what a read costs when the value is
// there, and under the detector the allocations charged to an operation include
// the detector's own bookkeeping. That test skips here and says so, and
// make gates runs it in a plain build.
const raceDetector = true
