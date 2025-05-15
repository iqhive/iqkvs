//go:build !race

package msgpack_test

// msgpackRaceDetector reports that this binary was built without the race
// detector; see race_test.go for what the allocation test does when it is.
const msgpackRaceDetector = false
