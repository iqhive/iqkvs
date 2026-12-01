//go:build race

package compress_test

// compressRaceDetector reports that this binary was built with the race
// detector.
//
// It matters for the allocation tests, which count what a chained encoding
// and decoding allocate per call. The chain keeps its buffers in a sync.Pool,
// and under the detector a pool drops a quarter of what it is given on
// purpose, so a pooled buffer comes back fresh and the count is the
// detector's rather than the chain's. Those tests skip here and say so, and
// `make gates` runs them in a plain build where the count means what it says.
const compressRaceDetector = true
