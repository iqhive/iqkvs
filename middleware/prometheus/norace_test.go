//go:build !race

package prometheus_test

// raceDetector reports that this binary was built without the race detector;
// see race_test.go for what the allocation test does when it is.
const raceDetector = false
