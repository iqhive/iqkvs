package suites

import (
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// This file registers the four Redis suites: B-RD-01, the client comparison
// criterion 38 and section 34 rest on, and B-RD-02, B-RD-03 and
// B-RD-04, the three decisions one driver makes for itself.
//
// They are in one file because they share a backend and because a reader
// deciding what a campaign with a Redis running should cost wants the four
// numbers together. They are four suites rather than one because a decision
// record cites a suite and a reader follows the citation to a run: a single
// registration covering all four would send whoever followed B-RD-04 to a set
// of cells of which theirs was a sixth.
//
// The first is documented immediately below and the other three below that.
//
// B-RD-01's decision is which of two client libraries a caller with no existing
// one should prefer, which makes it the one driver suite with four subjects
// rather than two. Every other Tier 1 driver owes a raw-client-versus-adapter
// comparison, which is one client and the adapter over it; this one runs that
// shape twice, once for rueidis and once for go-redis, so each library has its
// own raw arm and its own adapter arm and all four are interleaved inside one
// invocation. the benchmark policy is why they must be: this machine's calibration
// concluded it cannot gate on a difference between runs, so a number from one
// run and a number from another are not comparable here.
//
// Whichever way it falls, both drivers ship. Section 34 says so in as many
// words: the benchmark recommends one of them in the documentation, and a
// caller who already owns the other client library has a valid reason to ignore
// the recommendation. A comparison whose loser is deleted is a different
// exercise from one whose loser ships, and this is the second kind.
//
// The suite names a backend, which is what keeps it out of the default
// campaign's ceiling without making it a suite nobody runs. Every cell of it
// needs a Redis: the comparison is a client against a client and neither arm
// has anything to talk to on a machine with no container. The cells skip when
// the stack is not meant to be up and under a short run, which is how the bench
// smoke of `make verify` compiles and passes them with nothing running, and a
// campaign with the stack up runs the suite by name:
//
//	iqkvs-bench run -suite redis -out <directory>

// benchRedisService is the service in dev/integration/compose.yml that every
// Redis suite here names, which is the Redis 8.2 image pinned there by digest.
//
// One constant rather than four spellings, because a suite that named a service
// the file does not define would be a suite the runner cannot start, and four
// chances to mistype it is three too many.
const benchRedisService = "redis8"

// redisClusterServices are the three nodes of the cluster the same file pins,
// which the cluster half of B-RD-01's sweep opens.
func redisClusterServices() []string {
	return []string{"rediscluster1", "rediscluster2", "rediscluster3"}
}

// The sweep the Redis cells perform, as the registration needs it counted.
//
// The shape is the harness's and is the same for every driver; what this driver
// adds is a second client library, and section 34's sweep adds a second
// topology that no other driver in this repository has. Every cell runs both
// arms, which is what makes it a comparison rather than two runs.
const (
	redisLibraries  = 2
	redisTopologies = 2
	redisArms       = 2
)

// redisSetup is what the projection charges one preparation of a cell.
//
// A preparation opens a client, writes the shape's keyspace through it one key
// at a time, takes the sample either side of the timed region, builds the trace
// and the ring of batches and takes one connection per goroutine. Every one of
// those keys crosses a socket, which is why this is stated rather than left at
// the allowance a cell whose population is a map is charged.
//
// It is the figure the memcached registration charges, for the same
// preparation over the same keyspace against a server on the same loopback
// interface, and it is stated as the same number deliberately: two suites that
// charged one preparation differently would make a campaign's projection
// depend on which driver happened to be in it. What neither has been compared
// with is a preparation that ran, because nothing here has spoken to a server;
// the first campaign against the containers is what settles it, and if a real
// population costs more than the guard allows a cell whose iteration ramp
// repeats it, what changes is the keyspace or the shape rather than this
// number.
const redisSetup = 150 * time.Millisecond

// redisSerialCells is how many benchmarks prepare once, which is both arms of
// every cell that runs on one goroutine.
func redisSerialCells() int {
	return redisLibraries * redisArms * harness.RemoteCellCount(redisTopologies, 1)
}

// redisParallelCells is how many of them have their preparation repeated by the
// iteration ramp, which is both arms of every cell that fans out.
func redisParallelCells() int {
	return redisLibraries * redisArms *
		harness.RemoteCellCount(redisTopologies, len(harness.RemoteParallelism())-1)
}

func registerRedis() {
	register(Suite{
		Name: "redis",
		Description: "B-RD-01: the two Redis drivers against the two client libraries they adapt, with the " +
			"raw-client-versus-adapter shape's sweep and its four seam figures on all four arms, interleaved in one " +
			"run so that the two libraries are comparable on a machine whose calibration forbids comparing runs",
		Package:   redisPkg,
		Match:     "^BenchmarkRedisOverhead$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		Cells:     redisSerialCells() + redisParallelCells(),
		Shapes: []Shape{
			{Cells: redisSerialCells(), Setups: 1, Setup: redisSetup},
			{Cells: redisParallelCells(), Setups: harness.RampRuns, Setup: redisSetup},
		},

		Backend: benchRedisService,
		Dials:   redisClusterServices(),
		Provides: []string{
			// Section 34 names it and criterion 38's record is written from it: the
			// recommendation in the documentation is the throughput and the
			// overhead these cells report, and nothing else in this repository
			// measures a client library against a client library.
			"B-RD-01",
		},
		Criteria: []int{38},
	})
}

// redisPkg is where the cells live.
//
// A package of its own rather than the cells package, because that package
// measures the memory engines and takes no network client, and a reader running
// the memory sweeps should not be linking two Redis clients to do it.
const redisPkg = "./bench/drivers/redis"

// The three suites the Redis driver's own criteria are argued from.
//
// They measure one driver against one server rather than one library against
// another, which is what separates them from B-RD-01 and why their cells are in
// a package of their own. Each of them names the same backend, for the same
// reason B-RD-01 does: every cell needs a Redis, so a campaign on a machine with
// no container would be reserving the ceiling for cells that all skip, and the
// ceiling exists to pay for the measurements this repository can always take.
// None of them is on demand, because each implements the identifier the Redis client choice
// cites for its criterion and a record citing a suite the campaign does not
// run is a citation to a measurement nobody takes.
//
// The three have since run against the pinned server, once each, at the loop
// each registration declares, and every cell of them either took its figures or
// skipped naming what the deployment would have to have. What that has not done
// is hold these projections to a campaign: a campaign runs a suite the declared
// number of times and compares what the setups really cost with what was charged
// for them, and one run of one count compares nothing. The two numbers that are
// claims about the world rather than constants of the budget are the setup
// charge, which is left at the allowance because every cell here opens a store
// and seeds a handful of keys, and the wait, which is stated per suite and
// explained where it is stated.

// redisDecisionsPkg is where the cells of the three live.
//
// A package of its own rather than the one next door, because that package
// holds the four-armed client comparison and links two client libraries to do
// it; these three adapt one driver and a reader running them should link one.
const redisDecisionsPkg = "./bench/drivers/redisdecisions"

// The sweep B-RD-02 performs, as the registration needs it counted.
//
// Two commands, because the decision is between them; two value sizes, because
// the design names 64 B and 1 MiB and a reader of the decision expects
// both, rather than because the commands differ by size, which they do not for
// anything this driver writes: Redis defers a free in UNLINK only when an
// object's free effort passes a threshold, a string's effort is one, and every
// value either Redis driver stores is a string; and two call sites,
// because the driver has one line that chooses the command and more than one
// operation that reaches it. DeleteMany is the batch a caller asks for and
// DeletePrefix is the unlink half of what a portable caller calls Clear, which
// this driver spells that way for the reason its documentation gives.
const (
	redisDeleteCommands = 2
	redisDeleteSizes    = 2
	redisDeleteSites    = 2
)

// redisDeleteBenchTime is the target this suite registers for its timed loops.
//
// It is shorter than the budget's own bench time, which [Suite.BenchTime]
// permits for a suite whose cells are bound by the wall clock rather than by the
// loop, and this is the first such suite in the tree. Every timed removal in
// these cells consumes a value that an untimed step has to put back, and putting
// a mebibyte back costs the server a copy of it while removing it costs an
// unlink; so the untimed half is the number of timed iterations multiplied by a
// ratio that grows with the value size. A loop of the campaign's ordinary length
// would multiply the large cells' seeding by ten, and no honest declaration of
// that wait would fit the three seconds one execution may take. What the shorter
// loop costs is spread rather than the measurement: a removal over a loopback
// socket is tens of microseconds, so this is still hundreds of them.
const redisDeleteBenchTime = 20 * time.Millisecond

// The wall clock one execution of a delete cell spends outside its timed loop,
// by value size.
//
// Each is what the seeding of a cell of that size costs, with room above it for
// a machine having a worse day. The seeding is the whole of it: the removal of
// what a cell wrote runs in the cell's own cleanup and is a scan and a batch
// over the handful of keys in a database this family owns.
//
// They used to be the guard the cells fail themselves at, which is a different
// number and was chosen before the suite had ever run. Every row this suite
// publishes carries what its own execution spent in a seed-ms column, so what
// these should be is in the artefact rather than in anybody's judgement, and the
// two campaigns since are where they come from. Declaring the guard instead
// reserved campaign time this suite does not spend, and the runner now refuses a
// run that comes in far under what its projection reserved, which is how the gap
// was found rather than argued about. A reservation is the campaign's time
// whether or not the suite is in the default campaign, and a projection that
// cannot be wrong is the thing that accounting was added to catch.
//
// What has to move with them is the guard itself, which is deleteSeedBudget in
// the cells: a registration may not declare less than a cell is permitted to
// spend, and TestTheRegistrationDeclaresTheSeedingTheCellsGuard beside the cells
// is what holds the two together.
const (
	redisDeleteSmallWait = 100 * time.Millisecond
	redisDeleteLargeWait = 250 * time.Millisecond
)

// redisDeleteSetup is what the projection charges one preparation of a delete
// cell.
//
// It is far under the ordinary allowance and is stated rather than left there,
// because a preparation here opens a client and writes one value: the keyspace
// a cell removes is eight keys the server copies from that one value, inside the
// timed loop's own untimed half, and none of it is in the setup. What these
// setups cost is in the setup-ms column of every row the suite has published,
// and the ordinary allowance is written for a cell that populates a keyspace.
const redisDeleteSetup = 25 * time.Millisecond

// redisCASStrategies is how many candidates B-RD-03 sweeps, which is the five
// of criterion 34.
//
// It is a number here rather than the length of the driver's own list of them,
// because reading that list would link a Redis client into every program that
// reads a registration, and the program that prints the budget is one of them.
// The cells build their sweep from the driver's list, so a sixth candidate is
// measured the moment it exists, and the cell-count test in that package is what
// notices this number has stopped matching.
const redisCASStrategies = 5

// redisCASContentions is how many contention levels each candidate is measured
// at: nought per cent, where a swap always succeeds, and fifty, where it
// sometimes does not.
const redisCASContentions = 2

// redisCASWait is what one execution of a compare-and-swap cell spends outside
// its loop.
//
// These cells count their iterations with b.N, because the work is spread over
// goroutines, so the framework runs the whole cell again for every larger count
// of the ramp and the preparation and the cleanup run again with it. The wait is
// the removal of the handful of keys each of those runs wrote, which includes the
// version keys the strategies that keep one write beside the value.
const redisCASWait = 200 * time.Millisecond

// The sweep B-RD-04 performs: two sources, each under two conditions.
//
// The conditions are named differently for the two sources, because the two lose
// a change for different reasons and one word that covered both would describe
// neither. A feed loses a change when the subscriber is slower than the rate of
// change; an invalidation is never sent for a key this connection has not read,
// which is not a slow consumer but a source with nothing to say. The second of
// those is a cell that skips and prints why, which is the finding criterion 39 turns on
// and is why it is a cell rather than an omission.
const (
	redisWatchSources    = 2
	redisWatchConditions = 2
)

// redisWatchWait is what one execution of a watch cell spends outside its loop.
//
// It covers the bounded drain a feed cell gives the events still between the
// server and this process when the loop ends, and the removal of the keys the
// cell published. The drain is what keeps an event still in flight from being
// counted as a loss, and it is bounded because the whole point of the count is
// that some changes really are lost.
const redisWatchWait = 750 * time.Millisecond

func registerRedisDel() {
	register(Suite{
		Name: "redisdel",
		Description: "B-RD-02: DEL against UNLINK at the two value sizes the design names, through the batch " +
			"removal and through the prefix removal that is this driver's unlink half of Clear, reporting latency by " +
			"value size, which is the benchmark criteria's criterion",
		Package:   redisDecisionsPkg,
		Match:     "^BenchmarkRedisDeleteCommand$",
		BenchTime: redisDeleteBenchTime,
		Count:     harness.Count,
		Cells:     redisDeleteCommands * redisDeleteSizes * redisDeleteSites,
		Shapes: []Shape{
			{Cells: redisDeleteCommands * redisDeleteSites, Setups: 1, Setup: redisDeleteSetup, Wait: redisDeleteSmallWait},
			{Cells: redisDeleteCommands * redisDeleteSites, Setups: 1, Setup: redisDeleteSetup, Wait: redisDeleteLargeWait},
		},
		Backend: benchRedisService,
		Provides: []string{
			// the Redis client choice cites it for criterion 37 and the criterion is latency by
			// value size, which is what these cells report and nothing else in
			// this repository measures. What they do not report is what the
			// server does after the reply, and for the values this driver
			// writes there is nothing to report: a string's free effort is one,
			// which is under the threshold at which UNLINK hands the freeing to
			// another thread, so both commands free where they answer. The
			// comparison is client-side and each cell says so in its own
			// output.
			"B-RD-02",
		},
		Criteria: []int{37},
	})
	register(Suite{
		Name: "rediscas",
		Description: "B-RD-03: the five compare-and-swap strategies of criterion 34 at nought and at fifty per cent contention, " +
			"reporting round trips, retries, script-cache reloads and storage overhead beside the time, because the " +
			"criterion is the fewest round trips among the strategies that pass conformance everywhere",
		Package:   redisDecisionsPkg,
		Match:     "^BenchmarkRedisCASStrategy$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		Cells:     redisCASStrategies * redisCASContentions,
		Shapes: []Shape{
			{Cells: redisCASStrategies * redisCASContentions, Setups: harness.RampRuns, Wait: redisCASWait},
		},
		Backend: benchRedisService,
		Provides: []string{
			// the Redis client choice cites it for criterion 34, and what the citation buys is
			// narrower than the criterion, which is said here because the
			// difference is the decision's and not the suite's. The criterion
			// is the fewest round trips among the strategies that pass
			// conformance everywhere, "everywhere" is Valkey 9 and a three-node
			// cluster as well as the servers the stack pins, and this suite
			// opens the one backend named above and sweeps no server axis at
			// all. So what it measures is the cost of the candidates on one
			// deployment, and a default read off it is provisional on the two
			// deployments it did not reach.
			//
			// What keeps that from being a sentence nobody checks: each cell
			// prints what the run did not reach, and the lines are derived from
			// what the census read out of the server rather than written down,
			// so a run that did reach one of them prints one line fewer and a
			// run that reached both prints none. They were a constant pair
			// until now, which under-claimed and would have gone on printing
			// unchanged beside the cells that disproved them.
			"B-RD-03",
		},
		Criteria: []int{34},
	})
	register(Suite{
		Name: "rediswatch",
		Description: "B-RD-04: event latency and loss for criterion 39's two watch sources against a ground truth recorded in the " +
			"keys, with this driver's own dropped events counted apart from the changes nobody was told about, and " +
			"neither source presented as a revisioned watch",
		Package:   redisDecisionsPkg,
		Match:     "^BenchmarkRedisWatchSource$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		Cells:     redisWatchSources * redisWatchConditions,
		Shapes: []Shape{
			{Cells: redisWatchSources * redisWatchConditions, Setups: 1, Wait: redisWatchWait},
		},
		Backend: benchRedisService,
		Provides: []string{
			// the Redis client choice cites it for criterion 39. Both sources are best-effort and the
			// cells say so: a notification carries no value and delivers nothing
			// while the subscription is down, and an invalidation carries no
			// type and is never sent for a key this connection has not read.
			// The cell for that last case skips and prints the reason, because
			// it is the reason the decision falls the way it does.
			"B-RD-04",
		},
		Criteria: []int{39},
	})
}
