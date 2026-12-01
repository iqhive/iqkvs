//go:build race

package legacy_test

// raceDetector reports that this binary was built with the race detector.
//
// It matters for the allocation gate. Under the detector every operation is
// charged the detector's own bookkeeping, so an absolute count measured here
// would be its count and not this adapter's. That test skips here and says so,
// and make gates runs it in a plain build.
const raceDetector = true
