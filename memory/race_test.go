//go:build race

package memory_test

// raceDetector reports that this binary was built with the race detector,
// under which an allocation count is partly the detector's rather than the
// code's: among other things its sync.Pool drops a quarter of what it is given.
const raceDetector = true
