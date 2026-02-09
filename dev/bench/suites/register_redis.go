package suites

import (
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// This file registers the four Redis suites: B-RD-01, the client comparison
// criterion 38 and section 34 rest on, and Redis deletion, Redis compare-and-swap and
// Redis watch delivery, the three decisions one driver makes for itself.
//
// They are in one file because they share a backend and because a reader
// deciding what a campaign with a Redis running should cost wants the four
// numbers together. They are four suites rather than one because a decision
// record cites a suite and a reader follows the citation to a run: a single
// registration covering all four would send whoever followed Redis watch delivery to a set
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
// the stack is not meant to be up and in short mode so local smoke tests can run offline.
// A campaign with the stack up runs the suite by name:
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
