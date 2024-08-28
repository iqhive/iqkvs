//go:build !race

package envelope

// raceDetector reports that this binary was built without the race detector.
const raceDetector = false
