//go:build !race

package codec_test

// codecRaceDetector reports that this binary was built without the race
// detector; see race_test.go for what the allocation test does when it is.
const codecRaceDetector = false
