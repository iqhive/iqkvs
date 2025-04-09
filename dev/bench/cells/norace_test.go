//go:build !race

package cells

// cellsRaceDetector reports that this binary was built without the race
// detector; see race_test.go for what a wall-clock budget test does when it is.
const cellsRaceDetector = false
