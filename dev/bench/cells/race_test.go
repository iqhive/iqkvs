//go:build race

package cells

// cellsRaceDetector reports that this binary was built with the race
// detector, under which every operation costs several times what it costs in
// a plain build. A test that holds a cell's setup to the benchmark's wall-clock
// budget is a statement about the plain build the campaign runs, and asserting
// it under the detector would fail on the detector's cost rather than on the
// setup's; such a test skips here and says so, and the guard in harness.Setup
// holds the budget where it is meant to, at run time.
const cellsRaceDetector = true
