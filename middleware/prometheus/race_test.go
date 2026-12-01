//go:build race

package prometheus_test

// raceDetector reports that this binary was built with the race detector.
//
// It matters for one test. The figure this package publishes is what an
// instrumented call costs over a wrapper that only forwards, and under the
// detector the counters charged to an operation include the detector's own
// bookkeeping, so the figure would be its rather than this wrapper's. That test
// skips here and says so, and make gates runs it in a plain build.
const raceDetector = true
