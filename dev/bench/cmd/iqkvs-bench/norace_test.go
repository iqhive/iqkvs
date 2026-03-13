//go:build !race

package main

// runnerRaceDetector reports that this binary was built without the race
// detector, which is the build the timing-sensitive tests of this package are
// statements about. [race_test.go] says what the detector does to them.
const runnerRaceDetector = false
