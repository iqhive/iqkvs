//go:build !race

package cbor_test

// cborRaceDetector reports that this binary was built without the race
// detector; see race_test.go for what the allocation test does when it is.
const cborRaceDetector = false
