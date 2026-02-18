//go:build !race

package etcdbench

// etcdRaceDetector reports that this binary was built without the race
// detector; see race_test.go for what a test that runs a whole cell does when it
// is.
const etcdRaceDetector = false
