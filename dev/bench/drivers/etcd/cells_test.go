package etcdbench

import (
	"context"
	"testing"

	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/integration"
)

// The etcd driver's raw-client-versus-adapter cells.
//
// They are an instance of the shape in the harness package and build no part of
// it: the sweep, the interleaving of the two arms inside one run, the
// equivalence gate and the overhead arithmetic are the harness package's, which
// is where they belong so that two drivers' rows are rows about the same cells.
// What this file adds is the two arms, the backend a cell reaches and the
// reasons the cells that cannot run say why.
//
// Every cell here needs a cluster. They skip when the integration stack is not
// meant to be up, so that an ordinary verify with no container running passes,
// and they skip under -short, which is what the bench smoke of `make verify`
// runs them with.

// benchDriver is the driver name a row carries.
//
// It is the driver alone, with no variant appended, because this driver ships
// one wire protocol and one client library: the axes a row of these cells varies
// are the shape's own. A reader comparing etcd with Redis compares this column
// with one of that driver's two.
const benchDriver = "etcd"

// benchTopologies is the arrangement these cells run against.
//
// Both of the shape's values, because the design's remote sweep names
// both and because this backend is a cluster by design: a store whose reads are
// linearizable pays for that across members, and a figure taken from one member
// is not the figure a deployment sees. Both halves now run. The cluster half
// spent a campaign skipped on the ground that the stack had no three-member
// service, which it had had since two commits before the campaign's own, so the
// registration reserved time for forty eight cells and twenty four produced
// rows and nothing compared the two numbers.
func benchTopologies() []string {
	return []string{harness.RemoteStandalone, harness.RemoteCluster}
}

// benchCells returns every cell of the shape's sweep for this driver, in the
// order the benchmark runs them.
func benchCells() []harness.RemoteParams {
	return harness.RemoteCells(benchDriver, benchTopologies())
}

// registeredCells returns the cells the suite's match selects, which are the
// ones a campaign can run.
//
// They are the cells of one goroutine. A parallel cell has its preparation run
// again by the iteration ramp and is guarded at the share of the cell budget
// that gives one setup, and a preparation here writes the shape's whole keyspace
// through the arm one key at a time, where a write is a quorum commit the
// cluster persists before it answers. Registering those cells would be
// registering a projection of cells the guard fails, so the match leaves them
// out, the benchmark skips them with that reason, and
// TestTheRampedShapeThisPopulationWouldNeedIsRefused shows the registry refusing
// the shape they would need.
func registeredCells() []harness.RemoteParams {
	var out []harness.RemoteParams
	for _, p := range benchCells() {
		if p.Parallel == 1 {
			out = append(out, p)
		}
	}
	return out
}

// BenchmarkEtcdOverhead runs the raw-client-versus-adapter shape for this
// driver.
//
// The clients are opened through one cache for the whole family rather than by
// each cell, and [armCache] says why: a client opened per call of a cell's body
// is a client opened again for every repeat, and every one of those costs a
// socket, a handshake and a health check against a member that commits before it
// answers. The cache is closed when the family ends, which is where the sockets
// go back.
func BenchmarkEtcdOverhead(b *testing.B) {
	arms := newArmCache()
	b.Cleanup(func() {
		if err := arms.close(); err != nil {
			b.Error("releasing the family's clients: ", err)
		}
	})
	for _, p := range benchCells() {
		b.Run(p.Name(), func(b *testing.B) {
			addrs := benchAddresses(b, p)
			harness.RunRemoteCell(b, p, benchFixture(arms, addrs))
		})
	}
}

// benchFixture returns the two arms of one cell.
//
// Both come from the family's cache rather than from a constructor here, so a
// cell of a deployment the family has already opened is handed the client that
// is already open. The framework calls a cell's body again for every repeat and
// this suite has a cell for every operation, value size and key count on each of
// two topologies, so the difference between opening a client here and asking for
// one is the difference between a client per call and a client per topology.
//
// Both reach the same cluster and both speak through the same client library,
// because the overhead a row reports is the adapter's over its own client.
//
// The seam the fixture declares is what the cell is allowed to assert on, and on
// this backend the byte figure is not part of it. Both arms speak one protocol,
// which the fixture states because it is true and because it is half of what
// section 8 asks; what the other half asks for, a figure both arms observed
// on their own sockets, is not available here. An etcd reply carries the key's
// modification revision beside the value as a variable-width integer, so two
// arms that wrote the same keys at different moments are answered with different
// numbers of bytes while holding one conversation, and a cell that asserted on
// the difference would refuse pairs that agree about everything the comparison
// is for. So the bytes are charged to a model, the column says it is one, and the
// cell holds the two arms to their round trips, their portable operation counts
// and their connections instead.
//
// The round trips are the other half of the declaration and this suite is the
// one that can make it. Both arms take the figure from the statistics handler
// every client here is built with, so what a row reports is what the transport
// divided the call into rather than how many times this file called something:
// a store chunking one batch into two transactions waits twice where the client
// it is measured against waited once, and [newAdapterArmChunkedAt] is the knob
// a test turns to show the cell refusing exactly that. The Redis and memcached
// suites cannot say this and do not.
func benchFixture(arms *armCache, addrs []string) harness.RemoteFixture {
	return harness.RemoteFixture{
		Raw: func(ctx context.Context) (harness.RemoteClient, error) {
			return arms.rawClient(ctx, addrs)
		},
		Adapter: func(ctx context.Context) (harness.RemoteClient, error) {
			return arms.store(ctx, addrs)
		},
		// What this arm can count is how many times its transport dialled, not
		// how many connections it holds, and the two are different figures. A
		// client over the cluster dials a member when a key routes there; any
		// client redials when a server closes an idle connection. Either makes
		// one arm's count rise without a word about the pools, which a campaign
		// produced on both topologies with the arms disagreeing in each
		// direction. The cell rests on the round trips, which this client can
		// be asked, and on the counts of portable operations.
		Seam: harness.RemoteSeam{
			OneProtocol:          true,
			RoundTripsObserved:   true,
			ConnectionsMayDiffer: true,
		},
	}
}

// benchAddresses returns the endpoints of the deployment the cell runs against,
// or skips.
//
// The skip is here rather than in each cell, so that a cell cannot reach a
// backend without passing through it. Three conditions skip and they are three
// different things. A short run is the bench smoke of `make verify`, which
// compiles every benchmark in the tree and runs each for ten iterations. A cell
// of several goroutines has its preparation repeated by the iteration ramp and
// cannot populate this backend inside the guard that gives, which is this
// checkpoint's own finding rather than a property of the machine. And the stack
// not being meant to be up is the ordinary case on a machine with no container.
// None of the three is a failure.
//
// The fourth condition was the cluster topology, and it has gone: the stack
// defines the three-member service the shape's other topology names, so a
// cluster cell dials it.
func benchAddresses(b *testing.B, p harness.RemoteParams) []string {
	b.Helper()
	if testing.Short() {
		b.Skip("a short run does not start a backend, and every cell here needs one")
	}
	if p.Parallel > 1 {
		b.Skip("the iteration ramp runs the preparation of a parallel cell again on every step, and a preparation " +
			"here writes the shape's keyspace one key at a time through a backend that persists every write before " +
			"it answers, which does not fit the budget a repeated setup has; the suite registers the cells of one " +
			"goroutine and the registry refuses the shape these would need")
	}
	services := benchServices(p.Topology)
	addrs := make([]string, 0, len(services))
	for _, svc := range services {
		addrs = append(addrs, integration.Address(b, svc))
	}
	return addrs
}

// benchServices names the services in dev/integration/compose.yml one topology
// is made of.
//
// A cluster cell takes all three members rather than one of them, because half
// of what a cluster topology prices is the client's: a client holding one
// member's address pays the quorum cost of a linearizable read and none of the
// cost of choosing between endpoints, and a row named for a cluster that was
// taken through a single address would be a standalone row with a longer
// server behind it.
func benchServices(topology string) []integration.Service {
	if topology == harness.RemoteCluster {
		return []integration.Service{integration.EtcdC1, integration.EtcdC2, integration.EtcdC3}
	}
	return []integration.Service{benchService}
}

// benchService is the standalone service in dev/integration/compose.yml these
// cells run against.
//
// The newer of the two etcd versions in the support window, because an overhead
// is the adapter's cost over its own client and a reader comparing this driver
// with another wants the version a new deployment would run. The older one is
// reached by an operator who points the service's address variable at it, which
// is the same run against a different server rather than a second registration.
const benchService = integration.Etcd37
