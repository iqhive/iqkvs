package memcachedbench

import (
	"context"
	"testing"

	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/integration"
	"github.com/iqhive/iqkvs/driver/memcached"
)

// B-MC-01, the memcached driver's cells.
//
// Two families, and they measure different things about the same store. The
// overhead family is the raw-client-versus-adapter shape every Tier 1 driver
// owes, run once per value of Config.Protocol, and it reports what the store
// surface costs over the maintained client and the four figures of section
// 10 on both arms. The tail family reports the ninety-ninth percentile,
// which section 32 and the memcached protocol choice both ask for and which the shape does not
// report: the shape's rows are a mean per operation, and a decision about
// which protocol to make the default reads the tail as well as the mean,
// because a protocol that is quick on average and stalls one caller in a
// hundred is not the one to open by default.
//
// Neither family builds any part of the shape again. The sweep, the
// interleaving of the two arms inside one run, the equivalence gate and the
// overhead arithmetic are the harness package's, which is where they belong so
// that two drivers' rows are rows about the same cells.
//
// Every cell here needs a memcached. They skip when the integration stack is
// not meant to be up, so that an ordinary verify with no container running
// passes, and they skip under -short, which is what the bench smoke of `make
// verify` runs them with.

// benchDriver is the driver name a row carries, with the protocol appended.
//
// The protocol is part of the driver rather than a separate axis because the
// shape's axes are the ones every driver sweeps, and no other driver in this
// repository has four wire implementations. A reader comparing memcached with
// Redis compares one of these columns with that driver's one.
const benchDriver = "memcached"

// benchTopologies is the arrangement these cells run against.
//
// One server, and there is no second value for this backend. memcached servers
// do not know about each other: several of them are several caches with a
// client-side rule deciding which holds a key, which is not a cluster in the
// sense the shape's other value means, and naming it one would put a word in
// the rows that is not true of the deployment.
func benchTopologies() []string { return []string{harness.RemoteStandalone} }

// benchProtocols returns the values of Config.Protocol the cells sweep, in the
// order the mapping document lists them.
//
// It is written here rather than read from the driver, and the reason is the
// difference between a suite and a test: a protocol added to the driver must
// appear in a registration's cell count before a campaign can be projected with
// it, so a list that grew by itself would make the projection disagree with the
// registration on the day the driver changed rather than on the day somebody
// looked. TestTheProtocolsSweptAreTheOnesTheDriverHas fails when the two
// disagree, which is the day somebody looks.
func benchProtocols() []memcached.Protocol {
	return []memcached.Protocol{
		memcached.ProtocolAdapter,
		memcached.ProtocolText,
		memcached.ProtocolBinary,
		memcached.ProtocolMeta,
	}
}

// benchCells returns every cell of the overhead family, in the order the
// benchmark runs them.
func benchCells() []harness.RemoteParams {
	protocols := benchProtocols()
	out := make([]harness.RemoteParams, 0,
		len(protocols)*harness.RemoteCellCount(len(benchTopologies()), len(harness.RemoteParallelism())))
	for _, protocol := range protocols {
		out = append(out, harness.RemoteCells(benchDriver+"-"+string(protocol), benchTopologies())...)
	}
	return out
}

// BenchmarkMemcachedOverhead runs the raw-client-versus-adapter shape for every
// protocol.
//
// The clients are opened through one cache for the whole family rather than by
// each cell, and [armCache] says why: a pool opened per call of a cell's body
// is a pool opened again for every step of every iteration ramp and every
// repeat, and what pays for that is the machine's ephemeral ports. The cache is
// closed when the family ends, which is where the sockets go back.
func BenchmarkMemcachedOverhead(b *testing.B) {
	addr := benchAddress(b)
	arms := newArmCache(addr)
	b.Cleanup(func() {
		if err := arms.close(); err != nil {
			b.Error("releasing the family's clients: ", err)
		}
	})
	for _, p := range benchCells() {
		b.Run(p.Name(), func(b *testing.B) {
			harness.RunRemoteCell(b, p, benchFixture(arms, protocolOf(p), p.Parallel))
		})
	}
}

// benchFixture returns the two arms of one cell.
//
// Both reach the same server, because a comparison between an arm against one
// server and an arm against another is a comparison of the servers.
//
// Both are also opened at the width of the cell, which is what decides how many
// connections each of them keeps and opens before it is timed. A pool is a
// property of a client rather than of a cell, so the cell is what has to say
// how wide it should be: the shape's parallelism is the number of goroutines
// that will share the pool, and the head of arms_test.go says what an arm whose
// pool is narrower than that does to the machine and to the row.
//
// Both come from the family's cache rather than from a constructor here, so a
// cell measuring a column at a width the family has already opened is handed
// the pool that is already open. The framework calls a cell's body several
// times over and the family has one cell per operation, value size and width on
// each of four columns, so the difference between opening a pool here and
// asking for one is the difference between a socket per call and a socket per
// column.
//
// The seam the fixture declares is what the cell is allowed to assert on, and
// on this backend the byte figure is not part of it. Both arms charge one model
// for their bytes, and a figure two arms compute from one formula agrees with
// itself whatever either arm did; the adapter protocol is the only one of the
// four where they would even be speaking the same wire format, which is the
// difference criterion 35 exists to price. So the column is printed as the model it is
// and the cell holds the two arms to their portable operation counts and their
// connections instead.
//
// The round trip figure is declared the same way and for the same reason. A
// handle here writes one wait at the call site of each portable operation,
// because gomemcache says nothing about what it did on the connection and this
// suite has no statistics handler to ask, so the column reads one an operation
// on both arms of every cell whatever either of them sent. The meta variant's
// batch is the plainest case: it pipelines one quiet command per key and this
// handle still charges it one wait. That is a reporting column and not an
// agreement, so the cell asserts nothing about it and the name it is printed
// under says so.
//
// What that leaves the cell able to refuse a pair on, said plainly because the
// clause it answers reads wider than it is. Section 10 has four counts. The
// request count is outside the assertion on every driver by design, since the
// pipelined cell exists so that the two arms issue the work differently. The
// bytes and the round trips are the two this fixture declares unobserved. So a
// memcached pair is refused on the connection count and on nothing else of the
// four, and the figures it is held to beside that are the keys its operations
// found and the bytes of value they moved, which are the shape's own and not
// section 10's. A reader who took the clause to mean that a memcached cell
// refuses a pair whose arms sent different traffic would be reading it wider
// than the code. TestTheSeamThisFixtureDeclaresIsRefusedOnTheConnectionCount
// decides both halves, the one refusal that exists and the two that do not, so
// that the narrowing is a check rather than a sentence.
//
// What it would take to widen it, in the order of what is possible here. The
// round trips are the nearer: every arm of this suite goes over a connection
// this package could wrap, so a handle that read its waits off the socket
// rather than charging them at the call site would observe the figure on the
// maintained client. The three protocols this driver writes are what stops it,
// because they dial through the driver's own dialler, which no configuration
// field or option reaches, so the adapter arm of three of the four columns
// cannot be wrapped from here and a pair whose arms counted two different ways
// is worse than a pair that counts neither. That is a field on the driver's
// Config and not a change to this package. The bytes are further off still: two
// of the four columns speak a different wire format from the client they are
// measured against, which is what criterion 35 exists to price, so even a driver that
// let this package count them would leave the figure comparable on the adapter
// column alone.
func benchFixture(arms *armCache, protocol memcached.Protocol, width int) harness.RemoteFixture {
	return harness.RemoteFixture{
		Raw: func(ctx context.Context) (harness.RemoteClient, error) {
			return arms.rawClient(ctx, width)
		},
		Adapter: func(ctx context.Context) (harness.RemoteClient, error) {
			return arms.store(ctx, protocol, width)
		},
		Seam: harness.RemoteSeam{OneProtocol: protocol == memcached.ProtocolAdapter},
	}
}

// protocolOf recovers the protocol from a cell's driver name.
//
// The name carries it because a row has to say which variant it measured, and
// reading it back here is what keeps the fixture and the row from naming two
// different protocols.
func protocolOf(p harness.RemoteParams) memcached.Protocol {
	for _, protocol := range benchProtocols() {
		if p.Driver == benchDriver+"-"+string(protocol) {
			return protocol
		}
	}
	return memcached.ProtocolDefault
}

// benchAddress returns the server the cells run against, or skips.
//
// It takes the interface rather than the benchmark type because the decisions
// this package makes about its arms are taken by tests as well as by cells, and
// a test that reached a backend by another route would be a test of a
// configuration no cell runs.
//
// The skip is here rather than in each cell, so that a cell cannot reach a
// backend without passing through it. Two conditions skip and they are not the
// same condition: the stack not being meant to be up is the ordinary case on a
// machine with no container, and a short run is the bench smoke of `make
// verify`, which compiles every benchmark in the tree and runs each for ten
// iterations. Neither is a failure.
func benchAddress(tb testing.TB) string {
	tb.Helper()
	if testing.Short() {
		tb.Skip("a short run does not start a backend, and every cell here needs one")
	}
	return integration.Address(tb, integration.Memcached)
}

// The tail family's shape.
//
// It is deliberately one value size and one goroutine. A tail over several
// goroutines on a machine a campaign shares is a measurement of the machine's
// scheduler as much as of the store, and the question this family answers is
// what one caller waits for at the ninety-ninth percentile, which is what the
// decision about a default protocol reads.
const (
	// tailValueLen is the value size the tail cells use, which is the smaller
	// of the shape's two.
	tailValueLen = 64
	// tailBatchKeys is how many keys the batch cell of this family reads.
	tailBatchKeys = 10
)

// tailOps returns the operations the tail family measures.
//
// Three of the shape's five: the read that finds its key, the write, and the
// batch. The miss is left out because a miss on this backend is the same path
// as a hit with a shorter reply, and the pipelined cell because at this depth
// it is the batch on every arm here, which the overhead family's request counts
// already say.
func tailOps() []harness.RemoteOp {
	return []harness.RemoteOp{harness.RemoteHit, harness.RemoteWrite, harness.RemoteBatch}
}

// BenchmarkMemcachedTail reports the latency distribution of one caller's
// operations, for the maintained client and for every protocol.
//
// The arms are rows of their own rather than a pair inside one cell, because a
// percentile is not a difference: the overhead family subtracts one arm from
// the other and this one prints five distributions a reader compares. The
// framework's own figure is the mean, and the metrics beside it are the median,
// the ninety-ninth and the ninety-ninth point nine percentiles of the same
// operations, taken from a ring the handle filled as it went.
func BenchmarkMemcachedTail(b *testing.B) {
	addr := benchAddress(b)
	for _, op := range tailOps() {
		for _, arm := range tailArms() {
			p := harness.RemoteParams{
				Driver:   arm.driver,
				Topology: harness.RemoteStandalone,
				Op:       op,
				Keys:     tailKeys(op),
				ValueLen: tailValueLen,
				Parallel: 1,
			}
			b.Run(p.Name(), func(b *testing.B) {
				runTailCell(b, p, addr, arm)
			})
		}
	}
}

// tailKeys is how many keys one operation of the tail family covers.
func tailKeys(op harness.RemoteOp) int {
	if op == harness.RemoteBatch {
		return tailBatchKeys
	}
	return 1
}

// tailArm is one of the five clients the tail family measures.
type tailArm struct {
	// driver is the name its rows carry.
	driver string
	// open returns the client, and the set it records latencies into. It takes
	// the width of the cell for the same reason the overhead family's fixture
	// does: the pool an arm keeps is decided by the goroutines that will share
	// it, and these cells run one.
	open func(ctx context.Context, addr string, width int, tails *tailSet) (harness.RemoteClient, error)
}

// tailArms returns the maintained client and the four protocols.
func tailArms() []tailArm {
	out := make([]tailArm, 0, len(benchProtocols())+1)
	out = append(out, tailArm{
		driver: benchDriver + "-raw",
		open: func(ctx context.Context, addr string, width int, tails *tailSet) (harness.RemoteClient, error) {
			return newRawArm(ctx, addr, width, tails)
		},
	})
	for _, protocol := range benchProtocols() {
		out = append(out, tailArm{
			driver: benchDriver + "-" + string(protocol),
			open: func(ctx context.Context, addr string, width int, tails *tailSet) (harness.RemoteClient, error) {
				return newAdapterArm(ctx, addr, protocol, width, tails)
			},
		})
	}
	return out
}

// runTailCell times one arm's operations one at a time and reports the
// distribution.
//
// The preparation is inside the harness's setup guard, like every other cell in
// this repository, so that a population that grew past what the budget allows
// is refused rather than silently spent. It counts its iterations with the
// framework's loop, so the preparation runs once.
func runTailCell(b *testing.B, p harness.RemoteParams, addr string, arm tailArm) {
	b.Helper()
	ctx := context.Background()

	var (
		client harness.RemoteClient
		conn   harness.RemoteConn
		keys   []string
		values [][]byte
		tails  = newTailSet()
		err    error
	)
	harness.SetupOnce(b, func() {
		if client, err = arm.open(ctx, addr, p.Parallel, tails); err != nil {
			return
		}
		b.Cleanup(func() {
			if cerr := client.Close(); cerr != nil {
				b.Error("closing the arm: ", cerr)
			}
		})
		conn = client.Conn()
		keys = tailKeySet()
		values = harness.Params{ValueLen: p.ValueLen}.Values()
		for i, key := range keys {
			if err = conn.Set(ctx, key, values[i%len(values)]); err != nil {
				return
			}
		}
	})
	if err != nil {
		b.Fatalf("preparing the %s arm: %v", arm.driver, err)
	}

	// The handle the population went through is not the one the timed region
	// uses: its ring already holds the writes, and a tail that included them
	// would be a distribution of two different operations. The ring this one
	// takes is the last the set handed out, which is what the report reads.
	timed := client.Conn()
	ring := tails.last()
	batch := make([]string, p.Keys)
	i := 0
	for b.Loop() {
		if err := tailStep(ctx, timed, p, keys, values, batch, i); err != nil {
			b.Fatalf("the %s arm: %v", arm.driver, err)
		}
		i++
	}
	reportTail(b, ring)
}

// tailStep performs one operation of the cell.
func tailStep(ctx context.Context, conn harness.RemoteConn, p harness.RemoteParams, keys []string, values [][]byte, batch []string, i int) error {
	switch p.Op {
	case harness.RemoteWrite:
		return conn.Set(ctx, keys[i%len(keys)], values[i%len(values)])
	case harness.RemoteBatch:
		for j := range batch {
			batch[j] = keys[(i+j)%len(keys)]
		}
		_, _, err := conn.GetMany(ctx, batch)
		return err
	default:
		_, _, err := conn.Get(ctx, keys[i%len(keys)])
		return err
	}
}

// tailKeySet is the population these cells read and write.
//
// It is the shape's own key length and a hundredth of its population. A tail
// cell reads one key at a time from one goroutine, so what the population
// decides is how much of the server's memory the keys are spread over rather
// than how much work the cell does, and a smaller one keeps the preparation
// well inside the setup budget on a run that crosses a socket per key.
func tailKeySet() []string {
	out := make([]string, harness.RemoteKeys/100)
	for i := range out {
		out[i] = harness.MakeKey(i, harness.RemoteKeyLen)
	}
	return out
}

// reportTail prints the distribution the timed region recorded.
//
// The percentiles are taken once, after timing, from the ring the timed handle
// filled as it went, so the sort they need is not inside the measurement. The
// sample count is printed beside them because a percentile over a handful of
// samples is a number rather than a tail, and a reader of a row with a small
// count should see that rather than infer it. A ring that wrapped reports the
// percentiles of the samples it still holds, and the count says how many those
// were.
func reportTail(b *testing.B, ring *harness.ExpiryLatencies) {
	b.Helper()
	if ring == nil || ring.Kept() == 0 {
		b.ReportMetric(0, "tail-samples")
		return
	}
	ps := ring.Percentiles(tailPercentiles()...)
	b.ReportMetric(float64(ps[0]), "p50-ns")
	b.ReportMetric(float64(ps[1]), "p99-ns")
	b.ReportMetric(float64(ps[2]), "p999-ns")
	b.ReportMetric(float64(ring.Kept()), "tail-samples")
}

// tailPercentiles returns the percentiles every tail row reports.
//
// The median says what an ordinary operation costs, and the two above it are
// what a decision about a default protocol reads: section 32 and the memcached protocol choice both
// ask for the ninety-ninth, and the one beside it is where a pool that ran out
// of connections shows up.
func tailPercentiles() []float64 { return []float64{50, 99, 99.9} }
