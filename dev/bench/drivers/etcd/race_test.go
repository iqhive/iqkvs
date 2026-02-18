//go:build race

package etcdbench

// etcdRaceDetector reports that this binary was built with the race detector,
// under which every operation costs several times what it costs in a plain
// build.
//
// A cell of this package prepares by writing the shape's keyspace through a
// client into a cluster in this process, and the harness holds that preparation
// to a wall-clock budget. Under the detector both sides of that write are slowed
// and the guard fails on the detector's cost rather than on the preparation's,
// so the tests that run a whole cell skip here and say so. What they decide is
// which conversation an arm holds, which is not a property the detector changes.
const etcdRaceDetector = true
