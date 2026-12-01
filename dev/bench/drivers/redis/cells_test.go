package redisbench

import (
	"context"
	"testing"

	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/integration"
)

// B-RD-01, the Redis client comparison.
//
// Section 34 states the sweep: Get, Set, MGET at ten and at a hundred, and a
// pipeline, against the raw client, over loopback, on a standalone node and on
// a three-node cluster, at hit and at miss, at 64 B and 1 KiB, at one,
// thirty-two and two hundred and fifty-six goroutines. That is the shape the
// harness owns, so nothing here builds any part of it: the sweep, the
// interleaving of the two arms inside one run, the equivalence gate and the
// overhead arithmetic are the harness package's, which is where they belong so
// that two drivers' rows are rows about the same cells.
//
// What this suite adds is a second subject. Every other driver's suite has one
// client and one adapter; this one has two of each, because criterion 38 asks which
// client library a caller with no existing one should prefer, and that question
// is a client against a client as much as an adapter against an adapter. The
// four run interleaved inside one process and one invocation, since the benchmark policy
// concluded that this machine cannot gate on a difference between runs.
//
// Every cell here needs a Redis. They skip when the integration stack is not
// meant to be up, so that an ordinary verify with no container running passes,
// and they skip under -short, which is what the bench smoke of `make verify`
// runs them with.

// benchDriver is the stem of the driver name a row carries, with the client
// library appended.
//
// The library is part of the driver name rather than a separate axis because
// the shape's axes are the ones every driver sweeps, and no other driver in
// this repository ships over two client libraries. A reader comparing the two
// compares two columns of one table.
const benchDriver = "redis"

// driverName is what a row of one library's cells is named.
func driverName(lib library) string { return benchDriver + "-" + string(lib) }

// benchTopologies is the arrangement these cells run against.
//
// Section 34's sweep names two, a standalone node and a three-node cluster,
// and the stack publishes both: dev/integration/compose.yml defines the three
// nodes and the job that joins them, and [integration.RedisCluster1] and the
// two beside it are the services this suite resolves them through. So both
// halves of the sweep run, and what a cluster cell differs in is the
// arrangement rather than whether anybody built the arm for it: the client is
// told it is speaking to a cluster, so it learns which node owns which slot,
// and a batch is grouped by slot before it is sent, because one command reaches
// one node.
//
// This half of the sweep skipped until now, and the reason it printed was that
// the cluster was not in the compose file. That reason was read back from the
// file rather than trusted, which is what [clusterNodes] and the test beside it
// are for: a skip nobody can check is a sweep that stays half-run because its
// excuse was true once.
func benchTopologies() []string {
	return []string{harness.RemoteStandalone, harness.RemoteCluster}
}

// clusterNodes are the services of dev/integration/compose.yml a cluster cell
// opens, which are the three nodes section 34's sweep names.
//
// They are read from the integration package rather than written as addresses
// here, so that a suite claiming to reach a cluster reaches the one the stack
// defines and a node whose port moved moves here with it.
func clusterNodes() []integration.Service {
	return []integration.Service{integration.RedisCluster1, integration.RedisCluster2, integration.RedisCluster3}
}

// benchCells returns every cell of the suite, in the order the benchmark runs
// them.
//
// The libraries are the outer loop, so one library's whole sweep runs before
// the other's. That is the arrangement the overhead arithmetic wants, since a
// cell's two arms have to be adjacent in time; the comparison between the
// libraries is then between two cells of the same shape inside one run, which
// is what the benchmark policy permits.
func benchCells() []harness.RemoteParams {
	out := make([]harness.RemoteParams, 0,
		len(libraries())*harness.RemoteCellCount(len(benchTopologies()), len(harness.RemoteParallelism())))
	for _, lib := range libraries() {
		out = append(out, harness.RemoteCells(driverName(lib), benchTopologies())...)
	}
	return out
}

// BenchmarkRedisOverhead runs the raw-client-versus-adapter shape for both
// client libraries.
//
// The clients are opened through one cache for the whole family rather than by
// each cell, and [armCache] says why: a client opened per call of a cell's body
// is a client opened again for every step of every iteration ramp and every
// repeat, and what pays for that is the machine's ephemeral ports. The cache is
// closed when the family ends, which is where the sockets go back.
func BenchmarkRedisOverhead(b *testing.B) {
	arms := newArmCache()
	b.Cleanup(func() {
		if err := arms.close(); err != nil {
			b.Error("releasing the family's clients: ", err)
		}
	})
	for _, p := range benchCells() {
		b.Run(p.Name(), func(b *testing.B) {
			servers := benchServers(b, p.Topology)
			harness.RunRemoteCell(b, p, benchFixture(arms, libraryOf(p), servers))
		})
	}
}

// benchFixture returns the two arms of one cell.
//
// Both come from the family's cache rather than from a constructor here, so a
// cell of a column the family has already opened is handed the client that is
// already open. The framework calls a cell's body several times over and this
// suite has a cell for every operation, value size and width on each of four
// columns, so the difference between opening a client here and asking for one
// is the difference between a pool per call and a pool per column.
//
// Both reach the same server and both speak through the same client library,
// because the overhead a row reports is the adapter's over its own client. An
// adapter measured against the other library's client would report a figure
// that is partly the difference between two libraries, which is what the other
// column of the table is for.
//
// The seam the fixture declares is what the cell is allowed to assert on. Both
// arms of every cell here count the bytes their own sockets carried, through
// the dialler both clients are built with, and both speak one protocol, since
// an adapter and the client it is built on send RESP to the same server. So the
// byte figure is an agreement between two arms rather than one formula read
// twice, and the cell fails rather than reports when they disagree about it.
//
// The round trip figure is the opposite case and the fixture says so by leaving
// it out. Neither client library reports how many times it waited, and the
// dialler that sees the sockets cannot tell a wait from a write on a
// multiplexed connection, so a handle here writes one wait at the call site of
// each portable operation. Two arms doing that report one an operation
// whatever either of them sent, which is this repository's arithmetic read
// twice rather than an agreement between two clients, so the column is printed
// under a name that says it is a model and the cell asserts nothing about it.
func benchFixture(arms *armCache, lib library, servers serverSet) harness.RemoteFixture {
	return harness.RemoteFixture{
		Raw: func(ctx context.Context) (harness.RemoteClient, error) {
			return arms.rawClient(ctx, lib, servers)
		},
		Adapter: func(ctx context.Context) (harness.RemoteClient, error) {
			return arms.store(ctx, lib, servers)
		},
		Seam: harness.RemoteSeam{WireBytesObserved: true, OneProtocol: true},
	}
}

// libraryOf recovers the client library from a cell's driver name.
//
// The name carries it because a row has to say which library produced it, and
// reading it back here is what keeps the fixture and the row from naming two
// different libraries.
func libraryOf(p harness.RemoteParams) library {
	for _, lib := range libraries() {
		if p.Driver == driverName(lib) {
			return lib
		}
	}
	return ""
}

// serverSet is the backend one cell's two arms open.
//
// It carries the addresses and whether they are the nodes of a cluster, because
// the second decides more than which servers are dialled. A client that has not
// been told it is on a cluster sends every command to whichever node it
// happens to hold, and a batch whose keys are spread over the slots is then one
// command that reaches none of them; a client that has been told learns the
// slot map and a batch becomes one command per node. Both arms of a cell are
// given the same value, which is what keeps the topology out of the difference
// the row reports.
type serverSet struct {
	// Addrs are the addresses of the servers, which is one for a standalone
	// node and the three nodes for the cluster.
	Addrs []string
	// Cluster reports whether those addresses are the nodes of a cluster.
	Cluster bool
}

// seeds are the addresses a client of this set is built with.
//
// A cluster client is given one node rather than all three, and the reason is
// the figure the cell holds its two arms to. A client handed several seeds
// dials them together and keeps whichever answers first, so how many
// connections the arm opened depends on a race between three sockets, and two
// arms doing the same work then report different connection counts and the cell
// refuses the pair. One seed is the same discovery: the node answers with the
// slot map, the client connects to the three owners, and the count is the same
// on both arms of every cell.
func (s serverSet) seeds() []string {
	if s.Cluster {
		return s.Addrs[:1]
	}
	return s.Addrs
}

// benchServers returns the servers the cells run against, or skips.
//
// The skip is here rather than in each cell, so that a cell cannot reach a
// backend without passing through it. Two conditions skip and they are not the
// same condition: a short run is the bench smoke of `make verify`, which
// compiles every benchmark in the tree and runs each for ten iterations, and a
// stack that is not meant to be up is the ordinary case on a machine with no
// container, which the integration package's own skip makes.
//
// The cluster no longer skips. It is in dev/integration/compose.yml, the
// integration package names its three nodes, and the arms below open a client
// that knows it is one, so what used to be a reason is now a topology.
func benchServers(tb testing.TB, topology string) serverSet {
	tb.Helper()
	if testing.Short() {
		tb.Skip("a short run does not start a backend, and every cell here needs one")
	}
	services := benchServices(topology)
	addrs := make([]string, 0, len(services))
	for _, svc := range services {
		addrs = append(addrs, integration.Address(tb, svc))
	}
	return serverSet{Addrs: addrs, Cluster: topology == harness.RemoteCluster}
}

// benchServices names the services in dev/integration/compose.yml one topology
// is made of.
//
// A cluster cell takes all three nodes rather than one of them, because a
// client holding one node's address learns the slot map from that node and a
// row named for a cluster that was taken through a single address would be a
// standalone row with a longer server behind it.
func benchServices(topology string) []integration.Service {
	if topology == harness.RemoteCluster {
		return clusterNodes()
	}
	return []integration.Service{integration.Redis8}
}
