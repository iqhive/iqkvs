//go:build race

package envelope

// raceDetector reports that this binary was built with the race detector,
// under which an allocation count is the detector's rather than the code's.
const raceDetector = true
