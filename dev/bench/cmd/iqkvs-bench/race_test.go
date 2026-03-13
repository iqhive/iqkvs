//go:build race

package main

// runnerRaceDetector reports that this binary was built with the race
// detector, under which every memory access is instrumented and costs several
// times what it costs in a plain build. A test that needs a reader to get
// through many reads while a writer replaces a file is a statement about the
// plain build: under the detector the reader cannot reach the number of reads
// the test needs before it can conclude anything, so it would fail on the
// detector's cost rather than on a torn write. Such a test skips here and says
// so.
const runnerRaceDetector = true
