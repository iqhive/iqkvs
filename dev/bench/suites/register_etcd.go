package suites

import (
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// This file registers the three etcd suites: the two of the etcd lease strategy, which are the
// first suites of this repository whose cells are not in this module, and the
// raw-client-versus-adapter cells the driver report's eleventh item asks of every Tier
// 1 driver, whose cells are.
//
// A cell measuring a driver has to import it, and there are two ways to arrange
// that. The memcached suite beside this one takes the first: its cells are in
// this module, in dev/bench/drivers/memcached, and the development module
// requires that driver and the client it is compared against. The two suites of
// the etcd lease strategy take the second, and the reason is what their cells need to reach a
// server. Each of them talks to a cluster of its own, and the only cluster this
// repository can start without a container is the in-process one the driver's
// own tests use, which is a test dependency of the driver module and nothing a
// benchmark in this module could reach. The runner takes a package path and
// hands it to go test, which resolves a package of another module in the
// workspace, so those registrations name driver/etcd and the cells live beside
// the driver they measure. The file comment there states what each of them
// measures and what had to be traded to fit a campaign.
//
// The overhead suite takes the first way, because what it needs is the server
// the integration stack publishes rather than a cluster of its own making, and
// that stack is something this module already names. Its cells are in
// dev/bench/drivers/etcd, beside the other two drivers' overhead cells, which is
// where the shape wants them: a row of that shape is comparable with another
// driver's row of the same name only because all three suites are written
// against one harness, and a suite that had built its own sweep would be
// producing numbers that compare with nothing.
//
// Three things about the two registrations of the etcd lease strategy that a reader should not
// have to infer.
//
// The cell counts for those two are the sweep the driver's own benchmark file
// performs, and the test that holds every other suite's count true cannot hold
// theirs: it enumerates the cells, and those cells are in a test package of
// another module that this one cannot import. Asking a reader who changes one
// to change the other was the whole of the mechanism, and it failed twice, the
// second time by admitting twelve cells to a campaign that ran sixteen. So the
// counts are now read back from the driver's benchmark file as text, by
// TestTheEtcdSweepsAreTheOnesTheDriverRuns, which counts the lists the sweep
// ranges over. That is still weaker than enumerating the cells, because it
// reads a file rather than running it, and it is what the cells being where the
// driver is leaves available. The overhead suite is not in that position: its
// cells are in this module and a test beside them enumerates every one.
//
// The bench time of those two is not the standard one. A cell of them makes
// network round trips, so a tenth of a second of loop already contains several
// hundred operations and the figure is bound by the wall clock rather than by
// the sample count; registering the standard bench time would double what the
// two suites take out of a campaign ceiling that has little left in it. The
// overhead suite registers the standard one, because its rows are compared with
// the rows of the other drivers' overhead suites and those register it: two
// suites of one shape whose loops ran for different lengths would be two sample
// counts a reader would have to reconcile before comparing anything.
//
// That ceiling is the third thing. Four driver checkpoints owe suites and the
// two of the etcd lease strategy were the first to arrive; what is left under the total after
// them does not obviously hold the rest, and the answer when they arrive is
// either the owner's to raise or a suite's to shrink rather than something a
// driver checkpoint can settle for the others. `iqkvs-bench budget` prints every
// suite against the total, which is where that conversation starts. The overhead
// suite takes nothing out of it, because it names a backend: like the Redis and
// memcached comparisons, it cannot run at all on a machine with no container, so
// charging the default campaign for it would reserve time for a run that cannot
// happen and take that time from the suites that can.

// The sweeps the cells of driver/etcd perform, as the registrations need them
// counted. They are the lengths of the lists in that package's benchmark file,
// written out here because this module cannot import them: the cells are in a
// test package of another module, so no expression here can reach the list.
//
// They are no longer only written out. TestTheEtcdSweepsAreTheOnesTheDriverRuns
// reads that file and counts the lists the sweep ranges over, for the reason the
// file comment gives: what found the last disagreement was a run the runner
// refused, which needs a stack and several minutes, and this needs a file.
const (
	etcdLeaseStrategies = 4
	etcdBatchForms      = 2
	etcdBatchSizes      = 4
	etcdBatchOutcomes   = 2
)

// etcdBenchTime is the timed loop these suites register.
//
// It is less than the standard bench time for the reason the file comment
// gives, and Register admits less rather than more.
const etcdBenchTime = 100 * time.Millisecond

// etcdLeasePopulation is what the projection charges one preparation of a cell
// of the lease suite.
//
// The cell writes its keyspace with an expiry before it measures anything,
// which is a lease and a write per key across a socket, and that is more than
// the ordinary allowance and less than the population allowance the memory
// suites are charged. It is stated rather than left at the default because the
// runner compares what a suite's setups actually cost with what its
// registration charged them, and a charge nobody stated is a charge nobody can
// be held to.
//
// It is the larger of the two costs the cell can have, because this suite is the
// one whose backend is decided when it runs rather than when it is registered:
// it names no service, so it prepares against an etcd inside the benchmark
// process where none is reachable and against the pinned three-member cluster
// where one is. A cluster commits and persists every one of those writes on a
// quorum before it answers, and it costs about what the overhead suite's cluster
// half costs for a population of the same kind. Charging the embedded figure
// left the suite overrunning its projection on any machine with the stack up,
// which the runner reported every time.
const etcdLeasePopulation = 1300 * time.Millisecond

// The sweep the overhead cells perform, as the registration needs it counted.
//
// The shape is the harness's and is the same for every driver. What this driver
// adds is nothing: it ships one client library and one wire protocol, so the
// only factor beside the shape's own axes is the arm, and every cell runs both
// arms, which is what makes it a comparison rather than two runs.
const (
	etcdOverheadTopologies = 2
	etcdOverheadArms       = 2
)

// The two charges the projection makes for one preparation of an overhead cell,
// by the topology the cell runs against.
//
// A preparation opens a client, writes the shape's keyspace through it one key
// at a time, takes the sample either side of the timed region, builds the trace
// and the ring of batches and takes one connection per goroutine. Every one of
// those keys is a write the cluster commits and persists before it answers,
// which is why these are stated rather than left at the ordinary allowance and
// why the standalone one is the charge the lease suite above makes for a
// population of the same kind rather than the charge the Redis and memcached
// suites make for theirs.
//
// There are two of them because the sweep now reaches both topologies and they
// do not cost the same. A standalone server acknowledges a write once it has
// committed it; a three member cluster acknowledges it once a majority has,
// which is a round of agreement per write on top of the same population. The
// first campaign measured the standalone cells alone, because the cluster cells
// skipped, and one charge was right for what ran. The first run with the cluster
// services up is what says the rest, in the setup-ms column every cell of the
// sweep reports: the standalone half is where it was and the cluster half is
// not, so the two are charged apart rather than averaged into one number that
// describes neither half.
//
// The runner compares what a suite's setups actually cost with what its
// registration charged them, in both directions now, so these are held to a run
// rather than asserted. If a population ever costs more than the guard allows,
// what changes is the keyspace or the shape rather than these figures.
const (
	etcdOverheadSetup        = 700 * time.Millisecond
	etcdOverheadClusterSetup = 1300 * time.Millisecond
)

// etcdOverheadCells is how many benchmarks the overhead suite runs, which is
// both arms of every cell of one goroutine over both topologies.
//
// The cells of several goroutines are not among them and the registration says
// why: the iteration ramp runs such a cell's preparation again on every step,
// and a preparation that writes this keyspace through this backend does not fit
// the budget one setup of a repeated cell has. They are written, they skip with
// that reason, and the test beside them shows this registry refusing the shape
// they would need.
func etcdOverheadCells() int {
	return etcdOverheadArms * harness.RemoteCellCount(etcdOverheadTopologies, 1)
}

// etcdOverheadCellsPerTopology is how many of those run against one of the two
// topologies, which is both arms of the shape's sweep at one goroutine.
//
// It exists because the two topologies are charged different preparations, and
// a shape charges a number of cells rather than a named half of a sweep. The
// division is even, because the shape runs the same cell list against each
// topology, and the test beside the cells is what holds the shapes to the cells
// the suite states.
func etcdOverheadCellsPerTopology() int {
	return etcdOverheadArms * harness.RemoteCellCount(1, 1)
}

// etcdClusterServices are the three members of the cluster
// dev/integration/compose.yml pins, which is the deployment all three suites
// here reach where the stack is up.
func etcdClusterServices() []string {
	return []string{"etcdc1", "etcdc2", "etcdc3"}
}

// etcdOverheadPkg is where the overhead cells live.
//
// A package of its own rather than the cells package, because that package
// measures the memory engines and takes no network client, and a reader running
// the memory sweeps should not be linking a cluster client to do it.
const etcdOverheadPkg = "./bench/drivers/etcd"

func registerEtcd() {
	register(Suite{
		Name: "etcdleases",
		// Four rather than the five criterion 41 names. The fifth is the
		// application-provided lease, which this driver implements behind the
		// same seam and refuses at Open, for the reason its own documentation
		// gives: a key on a lease the application owns lives until that lease
		// goes, so its expiry is the lease's rather than the one the caller
		// asked for, and a store cannot report both. A cell for it would have
		// nothing to open, so the sweep runs the four that do and this says so
		// rather than leaving a reader of the projection to count the rows and
		// wonder which one failed.
		Description: "the four lease strategies of criterion 41 a store opens with, at the keyspace a cell can prepare, " +
			"per strategy; the fifth, the application-provided lease, is refused at Open and measured by nothing",
		Package:   "../driver/etcd",
		Match:     "^BenchmarkEtcdLeases$/^strategy=/^keys=5e2$",
		BenchTime: etcdBenchTime,
		Count:     harness.Count,
		Cells:     etcdLeaseStrategies,
		Shapes:    []Shape{{Cells: etcdLeaseStrategies, Setup: etcdLeasePopulation}},

		Dials: etcdClusterServices(),
		Criteria: []int{
			41,
		},
		// the etcd lease strategy's selection criterion for the lease strategy is lease count,
		// the traffic the leases make, the write tail and the expiry accuracy,
		// and those are the four figures these cells report beside the time.
		// The keepalive traffic the design names is not among them and
		// cannot be: this driver never renews a lease, so that traffic is zero
		// for every strategy, and the driver's benchmark file says so where the
		// substitute is counted.
		Provides: []string{"B-ET-01"},
	})
	register(Suite{
		Name:        "etcdbatch",
		Description: "the two batched-read forms of criterion 42 by batch size, at hit and at miss",
		Package:     "../driver/etcd",
		Match:       "^BenchmarkEtcdBatchReads$/^form=/^size=/^outcome=",
		BenchTime:   etcdBenchTime,
		Count:       harness.Count,
		Cells:       etcdBatchForms * etcdBatchSizes * etcdBatchOutcomes,
		// The same three, for the same reason and with the same condition: the
		// cells choose their deployment when they run rather than when they are
		// registered, so this is what the manifest records where the stack is
		// up and nothing where it is not. What a linearizable batched read
		// costs is a property of the deployment above everything else, which is
		// why a row of this suite with no server beside it decides very little.
		Dials: etcdClusterServices(),
		Criteria: []int{
			42,
		},
		// the benchmark criteria gives latency by batch size as this identifier's
		// criterion, and these are those cells. What the suite cannot settle on
		// its own is the default, because the two forms answer different
		// questions: one returns every key at one revision and the other does
		// not, and no latency decides between them. The record says which is in
		// force and why.
		Provides: []string{"B-ET-02"},
	})
	register(Suite{
		Name: "etcdoverhead",
		Description: "the etcd driver against the client library it adapts, with the raw-client-versus-adapter shape's " +
			"sweep and its four seam figures on both arms, at one goroutine, reporting what the store surface costs " +
			"over the client and the delta against the target section 3 sets for it",
		Package:   etcdOverheadPkg,
		Match:     "^BenchmarkEtcdOverhead$/^driver=etcd$/^topology=/^op=/^keys=/^val=/^p=1$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		Cells:     etcdOverheadCells(),
		Shapes: []Shape{
			{Cells: etcdOverheadCellsPerTopology(), Setups: 1, Setup: etcdOverheadSetup},
			{Cells: etcdOverheadCellsPerTopology(), Setups: 1, Setup: etcdOverheadClusterSetup},
		},

		Backend: "etcd37",
		Dials:   etcdClusterServices(),
		// None, and the reason is the design rather than this suite.
		// the driver report's eleventh item asks every Tier 1 driver for a comparison
		// between its adapter and the client that adapter is built on, and the
		// design gives that comparison an identifier for Redis and one
		// for memcached and none for etcd. B-ET-01 and B-ET-02 are the lease
		// strategies and the batched-read forms, which are computed from the
		// two suites above and not from these cells, so listing either here
		// would send a reader following a citation to the wrong evidence.
		//
		// It informs no criterion for the same reason. What these cells
		// answer is an obligation every Tier 1 driver has, which is what the
		// adapter costs over the client and whether that clears the target of
		// section 3; no record of this phase is decided from it, and a
		// criterion listed here would make a campaign appear to be taking
		// a measurement some record was computed from.
	})
}
