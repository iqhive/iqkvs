package cells

import (
	"context"
	"flag"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/suites"
	"github.com/iqhive/iqkvs/kvtest"
)

// The raw-client-versus-adapter shape, run against a stand-in.
//
// Every Tier 1 driver owes this benchmark and the shape is built once, in the
// harness package, so that two drivers' numbers are numbers about the same
// cells. What this file adds is the arms the shape is proved with before any
// network client exists: the fake store of kvtest reached through a modelled
// client seam, and the same seam under a thin wrapper that reaches it through
// this library's store surface. The first is the raw arm, the second is the
// adapter arm, and the difference between them is an overhead the harness
// computes rather than a sentence somebody wrote in a document.
//
// The seam is a model of a wire and not a wire. It charges a request for its
// command, its key and its value, charges a response for what comes back, and
// counts a round trip for each wait, so that the four figures section 10
// asks of a remote store move for reasons a reader can follow. That is
// deliberate and it is also the limit of what this file proves: the counting
// is exercised, and what a real client's connection pool, framing and
// pipelining actually cost is a measurement only a driver can take. A reader
// of these rows is reading the plumbing, not Redis.

// remoteShapeSuite is the suite that runs this family, named here so that the
// tests below read the registration rather than a spelling of their own.
const remoteShapeSuite = "remoteshape"

// remoteStandInDriver is the name the stand-in's rows carry in place of a
// driver's.
const remoteStandInDriver = "standin"

// remoteStandInTopology is the topology the stand-in runs.
//
// The shape carries the design's topology axis, a standalone server
// and a cluster, because two drivers' rows compare only if they say which
// arrangement they ran against. The stand-in has neither: a fake store is not
// a server and is not three of them, and naming it one of the two would be the
// only false word in these rows. It says so instead, and the first cells to
// carry a real value of this axis are a driver's.
const remoteStandInTopology = "none"

// remoteFraming is what the modelled seam charges one message for the framing
// around its key and its value, in bytes.
//
// A wire protocol puts a length, a type and a terminator around each of them.
// The number is a model rather than a measurement of any protocol: what the
// wire byte figure is for is to move with the work, so that an adapter sending
// more or larger messages than the client it wraps is visible in a column
// rather than in a stopwatch.
const remoteFraming = 16

// remoteWire is the modelled client seam.
//
// One of these belongs to one goroutine. It counts without synchronisation
// because nothing else touches it, which is the rule about a shared counter on
// a measured path, and the shape sums what each goroutine counted once that
// goroutine is finished.
type remoteWire struct {
	fake   *kvtest.Fake
	counts harness.RemoteCounts
	dst    []iqkvs.GetResult
}

// newRemoteWire returns a seam over the fake.
//
// It counts no connection of its own. A connection is a property of a client
// rather than of one goroutine's handle, so the shape asks the client, and a
// handle that answered with a literal one would make the comparison between the
// two arms pass whatever either of them did.
func newRemoteWire(f *kvtest.Fake) *remoteWire {
	return &remoteWire{fake: f}
}

// charge adds what one message carrying this key and this value costs on the
// wire, in both directions.
func (w *remoteWire) charge(key string, value int) {
	w.counts.WireBytes += uint64(2*remoteFraming + len(key) + value)
}

// get is one request and one wait.
func (w *remoteWire) get(ctx context.Context, key string) ([]byte, bool, error) {
	v, found, err := w.fake.Get(ctx, key)
	w.counts.Requests++
	w.counts.RoundTrips++
	w.charge(key, len(v))
	return v, found, err
}

// set is one request and one wait.
func (w *remoteWire) set(ctx context.Context, key string, value []byte) error {
	err := w.fake.Set(ctx, key, value)
	w.counts.Requests++
	w.counts.RoundTrips++
	w.charge(key, len(value))
	return err
}

// mget is one request carrying every key, and one wait.
func (w *remoteWire) mget(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	out, err := w.fake.GetMany(ctx, keys, dst)
	w.counts.Requests++
	w.counts.RoundTrips++
	for i, k := range keys {
		n := 0
		if i < len(out) {
			n = len(out[i].Value)
		}
		w.charge(k, n)
	}
	return out, err
}

// pipeline is one request per key and one wait for all of them, which is what
// a pipelining client buys and what the pair of batch and pipelined cells is
// for.
func (w *remoteWire) pipeline(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	out := dst
	for _, k := range keys {
		v, found, err := w.fake.Get(ctx, k)
		if err != nil {
			return out, err
		}
		w.counts.Requests++
		w.charge(k, len(v))
		out = append(out, iqkvs.GetResult{Key: k, Value: v, Found: found})
	}
	w.counts.RoundTrips++
	return out, nil
}

// remoteRawConn is the raw arm's handle: the seam, driven directly, as a
// driver would drive its native client.
type remoteRawConn struct{ wire *remoteWire }

func (c *remoteRawConn) Get(ctx context.Context, key string) (int, bool, error) {
	v, found, err := c.wire.get(ctx, key)
	return len(v), found, err
}

func (c *remoteRawConn) Set(ctx context.Context, key string, value []byte) error {
	return c.wire.set(ctx, key, value)
}

func (c *remoteRawConn) GetMany(ctx context.Context, keys []string) (int, int, error) {
	out, err := c.wire.mget(ctx, keys, c.wire.dst[:0])
	c.wire.dst = out
	return remoteTally(out, err)
}

func (c *remoteRawConn) Pipeline(ctx context.Context, keys []string) (int, int, error) {
	out, err := c.wire.pipeline(ctx, keys, c.wire.dst[:0])
	c.wire.dst = out
	return remoteTally(out, err)
}

func (c *remoteRawConn) Counts() harness.RemoteCounts { return c.wire.counts }

// remoteStore is the thin wrapper that makes the seam a store.
//
// It answers the three operations the shape drives through the seam and
// inherits the rest of the surface from the fake, which is what a driver's
// store does with its client: the reads and the writes go through the client,
// and everything else is the driver's own. It is what makes the adapter arm an
// arm rather than a second copy of the raw one, because a caller of this store
// reaches the seam through the library's types and its batch result shape
// rather than through the seam's own.
type remoteStore struct {
	iqkvs.Store
	wire *remoteWire
}

func (s *remoteStore) Get(ctx context.Context, key string) ([]byte, bool, error) {
	return s.wire.get(ctx, key)
}

func (s *remoteStore) Set(ctx context.Context, key string, value []byte) error {
	return s.wire.set(ctx, key, value)
}

func (s *remoteStore) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	return s.wire.mget(ctx, keys, dst)
}

// remoteAdapterConn is the adapter arm's handle: the same seam, reached
// through the store surface.
type remoteAdapterConn struct {
	store *remoteStore
	dst   []iqkvs.GetResult
}

func (c *remoteAdapterConn) Get(ctx context.Context, key string) (int, bool, error) {
	v, found, err := c.store.Get(ctx, key)
	return len(v), found, err
}

func (c *remoteAdapterConn) Set(ctx context.Context, key string, value []byte) error {
	return c.store.Set(ctx, key, value)
}

func (c *remoteAdapterConn) GetMany(ctx context.Context, keys []string) (int, int, error) {
	out, err := c.store.GetMany(ctx, keys, c.dst[:0])
	c.dst = out
	return remoteTally(out, err)
}

// Pipeline is the store surface's answer to a run of reads issued together,
// which is the batch.
//
// A driver's adapter arm has the same answer unless its store exposes
// something else, and that is the comparison the pipelined cell makes: a
// client that pipelines sends one request per key and waits once, and a caller
// of this library sends one request and waits once. The rows say which, in the
// request count, and neither arm is doing less work than the other, which is
// why the cell is a comparison and not a disagreement.
func (c *remoteAdapterConn) Pipeline(ctx context.Context, keys []string) (int, int, error) {
	return c.GetMany(ctx, keys)
}

func (c *remoteAdapterConn) Counts() harness.RemoteCounts { return c.store.wire.counts }

// remoteTally reduces a batch result to the two figures the shape holds both
// arms to: how many keys were found and how many bytes of value came back.
func remoteTally(out []iqkvs.GetResult, err error) (int, int, error) {
	if err != nil {
		return 0, 0, err
	}
	found, bytes := 0, 0
	for i := range out {
		if out[i].Err != nil {
			return 0, 0, out[i].Err
		}
		if out[i].Found {
			found++
			bytes += len(out[i].Value)
		}
	}
	return found, bytes, nil
}

// remoteRawClient hands each goroutine its own seam over the shared fake.
type remoteRawClient struct {
	fake *kvtest.Fake
	// handed is how many seams this client has opened, which is what it has
	// to say about its own connections.
	handed uint64
}

func (c *remoteRawClient) Conn() harness.RemoteConn {
	c.handed++
	return &remoteRawConn{wire: newRemoteWire(c.fake)}
}

// Transport answers with the connections this client opened.
//
// A seam is what this stand-in has instead of a socket, so the count is the
// number of them handed out, the one the preparation populated through
// included. The byte figure is left at zero because the seams charge their own
// model for it, which the fixture declares as a model rather than as an
// observation.
func (c *remoteRawClient) Transport() harness.RemoteTransport {
	return harness.RemoteTransport{Connections: c.handed}
}

// Close releases nothing. The fake belongs to the cell rather than to an arm,
// because both arms of one cell talk to one backend and the ramp opens each
// arm again on every step; an arm that closed the store would close it under
// the arm that runs next.
func (c *remoteRawClient) Close() error { return nil }

// remoteAdapterClient hands each goroutine a store of its own over its own
// seam.
//
// A driver's store is shared and its client pools connections behind it. The
// stand-in gives each goroutine its own thin store over its own seam instead,
// because the seam's counters are per goroutine by construction and a shared
// one on the measured path is what section 9 forbids. The fake beneath them
// is the one store they all talk to.
type remoteAdapterClient struct {
	fake *kvtest.Fake
	// handed is how many stores this client has opened, for the reason
	// [remoteRawClient.handed] gives.
	handed uint64
}

func (c *remoteAdapterClient) Conn() harness.RemoteConn {
	c.handed++
	wire := newRemoteWire(c.fake)
	return &remoteAdapterConn{store: &remoteStore{Store: c.fake, wire: wire}}
}

// Transport answers with the connections this client opened, which is what
// [remoteRawClient.Transport] answers with and for the same reasons.
func (c *remoteAdapterClient) Transport() harness.RemoteTransport {
	return harness.RemoteTransport{Connections: c.handed}
}

func (c *remoteAdapterClient) Close() error { return nil }

// remoteStandIn builds the two arms of one cell over one fake store.
//
// The fake is closed when the cell is over rather than when an arm is, for the
// reason [remoteRawClient.Close] gives.
func remoteStandIn(b *testing.B) harness.RemoteFixture {
	b.Helper()
	fake := kvtest.NewFake(kvtest.FakeOptions{})
	b.Cleanup(func() {
		if err := fake.Close(); err != nil {
			b.Error("closing the stand-in store: ", err)
		}
	})
	return harness.RemoteFixture{
		Raw: func(context.Context) (harness.RemoteClient, error) {
			return &remoteRawClient{fake: fake}, nil
		},
		Adapter: func(context.Context) (harness.RemoteClient, error) {
			return &remoteAdapterClient{fake: fake}, nil
		},
		// The two figures a fixture declares get opposite answers here, and
		// where each is counted is the whole of the difference.
		//
		// Neither arm observes a socket, because there is no socket: both
		// charge one model in this file for the bytes the work would cost. A
		// figure two arms compute from one formula agrees with itself whatever
		// either did, so the fixture says so, the cell asserts nothing about
		// it, and the column it is printed in is named for the model it is.
		//
		// The round trips are counted underneath the store surface instead, in
		// [remoteWire], which both arms reach: the raw arm drives it directly
		// and the adapter arm reaches it through the wrapper being measured, so
		// a wrapper that turned one portable call into two calls on the wire
		// would count two here and the cell would refuse the pair. That is what
		// the shape asks a fixture before it asserts on the column, so this one
		// answers yes, and the apparatus's own family exercises the assertion
		// the etcd suite relies on rather than only the two that cannot make it.
		Seam: harness.RemoteSeam{RoundTripsObserved: true},
	}
}

// remoteShapeCells returns the cells this family runs.
//
// It is the shape's own sweep over the stand-in's single topology, so that
// what runs here is what a driver's suite will run and not a rehearsal of it.
func remoteShapeCells() []harness.RemoteParams {
	return harness.RemoteCells(remoteStandInDriver, []string{remoteStandInTopology})
}

// BenchmarkRemoteShape runs the raw-client-versus-adapter shape over the
// stand-in arms.
//
// It registers no benchmark identifier. The identifiers the design
// gives the remote comparisons belong to the drivers that will run them, and a
// suite claiming one for a fake would be a decision pointed at a
// measurement of nothing.
func BenchmarkRemoteShape(b *testing.B) {
	for _, p := range remoteShapeCells() {
		b.Run(p.Name(), func(b *testing.B) {
			harness.RunRemoteCell(b, p, remoteStandIn(b))
		})
	}
}

// remotePinBenchTime holds the framework's iteration count for the duration of
// a test, so that a test may run the shape end to end without waiting for a
// measurement. The previous value is restored and no test here runs in
// parallel with another.
func remotePinBenchTime(t *testing.T, spec string) {
	t.Helper()
	f := flag.Lookup("test.benchtime")
	if f == nil {
		t.Skip("the framework's bench time flag is not registered, so a benchmark cannot be bounded here")
	}
	prev := f.Value.String()
	if err := f.Value.Set(spec); err != nil {
		t.Fatalf("setting the bench time to %s: %v", spec, err)
	}
	t.Cleanup(func() {
		if err := f.Value.Set(prev); err != nil {
			t.Errorf("restoring the bench time to %s: %v", prev, err)
		}
	})
}

// TestRemoteShapeSuiteStatesTheCellsItRuns holds the registration to the cells
// this file would actually run, and to the shape of their executions.
//
// The registry cannot count a cell: the cells are built in this test package,
// which it cannot import, so the number in the registration is what the suite
// is projected from and this is the only thing that can hold it true.
func TestRemoteShapeSuiteStatesTheCellsItRuns(t *testing.T) {
	s := mustSuite(t, remoteShapeSuite)
	names := remoteShapeLeafNames()
	if s.Cells != len(names) {
		t.Errorf("the %s suite states %d cells and the family runs %d", s.Name, s.Cells, len(names))
	}
	for _, name := range names {
		if !s.Selects(name) {
			t.Errorf("the %s suite does not select %s", s.Name, name)
		}
	}
	if s.Selects("BenchmarkReadMostly/engine=readmostly/ratio=10:1") {
		t.Errorf("the %s suite selects a cell of another family", s.Name)
	}

	serial, parallel := 0, 0
	for _, p := range remoteShapeCells() {
		if p.Parallel == 1 {
			serial += 2
			continue
		}
		parallel += 2
	}
	shaped := map[int]int{}
	for _, sh := range s.Shapes {
		shaped[sh.Setups] += sh.Cells
	}
	if shaped[1] != serial {
		t.Errorf("the registration shapes %d cells as preparing once and the family runs %d on one goroutine", shaped[1], serial)
	}
	if shaped[harness.RampRuns] != parallel {
		t.Errorf("the registration shapes %d cells as preparing once per ramp step and the family runs %d in parallel",
			shaped[harness.RampRuns], parallel)
	}
}

// remoteShapeLeafNames returns the names of the benchmarks this family runs,
// which is one per arm of every cell, as go test writes them.
func remoteShapeLeafNames() []string {
	cells := remoteShapeCells()
	out := make([]string, 0, 2*len(cells))
	for _, p := range cells {
		for _, arm := range []string{harness.RemoteRawArm, harness.RemoteAdapterArm} {
			out = append(out, "BenchmarkRemoteShape/"+p.Name()+"/arm="+arm)
		}
	}
	return out
}

// TestRemoteShapeCellNamesAreUnique is what makes a row attributable: two
// cells with one name are two measurements nobody can tell apart, and the
// shape's names have to stay unique once the arm is appended to them.
func TestRemoteShapeCellNamesAreUnique(t *testing.T) {
	seen := map[string]bool{}
	for _, name := range remoteShapeLeafNames() {
		if seen[name] {
			t.Errorf("two benchmarks are named %s", name)
		}
		seen[name] = true
	}
	if len(seen) != 2*len(remoteShapeCells()) {
		t.Errorf("the family runs %d benchmarks over %d cells", len(seen), len(remoteShapeCells()))
	}
}

// TestTheStandInCountsAllFourRemoteFigures drives each operation of the sweep
// through both arms and holds what each counted at the seam.
//
// This is the check the plan's reader asked for. Three of the four figures are
// structurally zero against a fake store driven directly, so an arm that
// simply called the fake would prove that the columns are printed and nothing
// about counting; the seam is what makes them move, and this is what says they
// move for the reason each column claims.
func TestTheStandInCountsAllFourRemoteFigures(t *testing.T) {
	ctx := context.Background()
	fake := kvtest.NewFake(kvtest.FakeOptions{})
	t.Cleanup(func() {
		if err := fake.Close(); err != nil {
			t.Error(err)
		}
	})
	keys := make([]string, 16)
	value := make([]byte, 64)
	for i := range keys {
		keys[i] = harness.MakeKey(i, harness.RemoteKeyLen)
		if err := fake.Set(ctx, keys[i], value); err != nil {
			t.Fatal(err)
		}
	}
	arms := []struct {
		name   string
		client harness.RemoteClient
		// pipelineRequests is how many requests that arm's pipelined read
		// sends: one per key where the client pipelines, one where the caller
		// has the batch and nothing else.
		pipelineRequests uint64
	}{
		{harness.RemoteRawArm, &remoteRawClient{fake: fake}, uint64(len(keys))},
		{harness.RemoteAdapterArm, &remoteAdapterClient{fake: fake}, 1},
	}
	for _, arm := range arms {
		t.Run(arm.name, func(t *testing.T) {
			if got := arm.client.Transport().Connections; got != 0 {
				t.Errorf("a client that has opened nothing reports %d connections", got)
			}
			c := arm.client.Conn()
			if got := c.Counts().Connections; got != 0 {
				t.Errorf("a handle counted %d connections, and a connection is the client's to count", got)
			}
			if got := arm.client.Transport().Connections; got != 1 {
				t.Errorf("a client that has opened one seam reports %d connections", got)
			}
			n, found, err := c.Get(ctx, keys[0])
			if err != nil || !found || n != len(value) {
				t.Fatalf("a read of a present key gave %d bytes, found=%t, err=%v", n, found, err)
			}
			if err := c.Set(ctx, keys[0], value); err != nil {
				t.Fatal(err)
			}
			batchBefore := c.Counts()
			gotFound, gotBytes, err := c.GetMany(ctx, keys)
			if err != nil || gotFound != len(keys) || gotBytes != len(keys)*len(value) {
				t.Fatalf("a batch of %d gave found=%d, bytes=%d, err=%v", len(keys), gotFound, gotBytes, err)
			}
			batch := remoteDelta(batchBefore, c.Counts())
			if batch.Requests != 1 || batch.RoundTrips != 1 {
				t.Errorf("a batch sent %d requests over %d round trips", batch.Requests, batch.RoundTrips)
			}
			pipeBefore := c.Counts()
			if _, _, err := c.Pipeline(ctx, keys); err != nil {
				t.Fatal(err)
			}
			pipe := remoteDelta(pipeBefore, c.Counts())
			if pipe.Requests != arm.pipelineRequests {
				t.Errorf("a pipelined read of %d keys sent %d requests and this arm sends %d",
					len(keys), pipe.Requests, arm.pipelineRequests)
			}
			if pipe.RoundTrips != 1 {
				t.Errorf("a pipelined read waited %d times, and waiting once is what pipelining buys", pipe.RoundTrips)
			}
			// The connection figure is the client's rather than the handle's,
			// so what a handle is held to here is the three it counts itself.
			counted := c.Counts()
			counted.Connections = arm.client.Transport().Connections
			if uncounted := counted.Uncounted(); len(uncounted) != 0 {
				t.Errorf("the %s arm counted no %v", arm.name, uncounted)
			}
			if batch.WireBytes == 0 || pipe.WireBytes == 0 {
				t.Errorf("a batch put %d bytes on the wire and a pipelined read %d", batch.WireBytes, pipe.WireBytes)
			}
		})
	}
}

// remoteDelta is what happened between two readings of a handle's counts.
func remoteDelta(before, after harness.RemoteCounts) harness.RemoteCounts {
	return harness.RemoteCounts{
		Requests:    after.Requests - before.Requests,
		RoundTrips:  after.RoundTrips - before.RoundTrips,
		WireBytes:   after.WireBytes - before.WireBytes,
		Connections: after.Connections - before.Connections,
	}
}

// TestTheShapeComputesAnOverheadOverTheStandIn runs one cell of the family end
// to end at a pinned iteration count.
//
// This is the checkpoint's green clause as a test: the shape runs with the
// fake as the raw arm and a thin wrapper over it as the adapter arm, and the
// harness computes an overhead and all four remote figures with no network
// client anywhere in the tree. The timings are whatever a few iterations
// against a map produce and are not a measurement of anything; what is checked
// is that the arithmetic happened and that the two arms were held to the same
// work.
func TestTheShapeComputesAnOverheadOverTheStandIn(t *testing.T) {
	remotePinBenchTime(t, "100x")
	for _, op := range []harness.RemoteOp{
		harness.RemoteHit, harness.RemoteMiss, harness.RemoteWrite,
		harness.RemoteBatch, harness.RemotePipeline,
	} {
		t.Run(string(op), func(t *testing.T) {
			p := remoteCellOf(t, op)
			var ov harness.RemoteOverhead
			testing.Benchmark(func(b *testing.B) { ov = harness.RunRemoteCell(b, p, remoteStandIn(b)) })
			if !ov.Complete() {
				t.Fatalf("the %s cell produced no comparison: %v", op, ov.Refused)
			}
			if err := ov.SameWork(); err != nil {
				t.Errorf("the arms of the %s cell are not comparable: %v", op, err)
			}
			for _, arm := range []struct {
				name string
				res  harness.RemoteArmResult
			}{{harness.RemoteRawArm, ov.Raw}, {harness.RemoteAdapterArm, ov.Adapter}} {
				if got := arm.res.Counts.Uncounted(); len(got) != 0 {
					t.Errorf("the %s arm of the %s cell counted no %v", arm.name, op, got)
				}
				if arm.res.RoundTripsPerOp() <= 0 || arm.res.WireBytesPerOp() <= 0 || arm.res.RequestsPerOp() <= 0 {
					t.Errorf("the %s arm of the %s cell reports %v requests, %v round trips and %v wire bytes an operation",
						arm.name, op, arm.res.RequestsPerOp(), arm.res.RoundTripsPerOp(), arm.res.WireBytesPerOp())
				}
			}
			if ov.Raw.NsPerOp() <= 0 || ov.Adapter.NsPerOp() <= 0 {
				t.Fatalf("an arm of the %s cell took no time", op)
			}
			// The deltas against section 3's target are computed and
			// reported rather than asserted. What is checked here is that each
			// is the delta it claims to be, because a budget column that did
			// not move with the overhead would be a number nobody could act
			// on.
			if got, want := ov.NanosecondsAgainstBudget(), ov.Nanoseconds()-harness.RemoteBudgetNanoseconds; got != want {
				t.Errorf("the nanoseconds against the target are %v and the overhead less the target is %v", got, want)
			}
			if got, want := ov.AllocsAgainstBudget(), ov.Allocs()-harness.RemoteBudgetAllocs; got != want {
				t.Errorf("the allocations against the target are %v and the overhead less the target is %v", got, want)
			}
			if got, want := ov.ThroughputAgainstBudget(), ov.ThroughputLoss()-harness.RemoteBudgetThroughput; got != want {
				t.Errorf("the throughput against the target is %v and the loss less the target is %v", got, want)
			}
		})
	}
}

// remoteCellOf returns the cell of the family that runs the given operation on
// one goroutine at the smaller value size, which is the cheapest cell of the
// sweep and the one the tests above run.
func remoteCellOf(t *testing.T, op harness.RemoteOp) harness.RemoteParams {
	t.Helper()
	for _, p := range remoteShapeCells() {
		if p.Op == op && p.Parallel == 1 && p.ValueLen == harness.RemoteValueLens()[0] {
			return p
		}
	}
	t.Fatalf("the family has no %s cell on one goroutine", op)
	return harness.RemoteParams{}
}

// TestTheStandInPreparationFitsTheSetupBudget runs the costliest cells of the
// family and holds what their preparations actually took to the guard and to
// what the registration charges one.
//
// This is the one place the projection of this suite meets a measurement.
// Every other term of the budget is arithmetic; a preparation is a property of
// the machine, and one that outgrew the guard would fail every parallel cell
// of the family part way through a campaign rather than here.
//
// The figure is the harness's own, taken around the preparation the shape
// runs, rather than a copy of that preparation written here. A test that wrote
// its own population loop would be holding the registration to a model of the
// preparation, and a step added to the real one would not appear in it.
func TestTheStandInPreparationFitsTheSetupBudget(t *testing.T) {
	remotePinBenchTime(t, "1x")
	worst, ran := time.Duration(0), 0
	for _, p := range remoteCostliestCells(t) {
		if p.Parallel > 1 && runtime.NumCPU() < harness.MaxProcs {
			t.Logf("the %s cell wants %d processors and this machine has %d, so its preparation is not timed here",
				p.Name(), harness.MaxProcs, runtime.NumCPU())
			continue
		}
		var ov harness.RemoteOverhead
		testing.Benchmark(func(b *testing.B) { ov = harness.RunRemoteCell(b, p, remoteStandIn(b)) })
		if !ov.Complete() {
			t.Fatalf("the %s cell produced no comparison: %v", p.Name(), ov.Refused)
		}
		for _, arm := range []struct {
			name string
			took time.Duration
		}{{harness.RemoteRawArm, ov.Raw.Setup}, {harness.RemoteAdapterArm, ov.Adapter.Setup}} {
			if arm.took <= 0 {
				t.Fatalf("the %s arm of %s reports a preparation of %v", arm.name, p.Name(), arm.took)
			}
			t.Logf("the %s arm of %s prepared in %v", arm.name, p.Name(), arm.took.Round(time.Microsecond))
			worst = max(worst, arm.took)
			ran++
		}
	}
	if ran == 0 {
		t.Fatal("no cell's preparation was timed, so the registration's charge rests on nothing")
	}
	// Everything above holds under the race detector: the preparations ran
	// and each reported a duration. What does not hold is the comparison
	// below, which is a statement about the plain build the campaign runs,
	// and the detector instruments every operation the population makes, so
	// asserting it here fails on the detector's cost rather than on the
	// setup's. This test did exactly that on a loaded host, reporting 26 ms
	// against a 25 ms charge, while the same preparation passes it in a plain
	// build. The package's rule for a wall-clock setup test is in
	// race_test.go and four other tests here follow it; this one stops short
	// of the budget rather than skipping whole, so the half that is not a
	// timing still runs where make verify runs it, and harness.Setup holds the
	// budget at run time either way.
	if cellsRaceDetector || testing.CoverMode() != "" {
		t.Logf("the slowest preparation took %v; the budget comparison is not asserted under the race detector or in a coverage build", worst)
		return
	}
	if budget := harness.SetupsBudget(harness.RampRuns); worst > budget {
		t.Errorf("the slowest preparation took %v and the guard allows a cell the ramp repeats %v", worst, budget)
	}
	s := mustSuite(t, remoteShapeSuite)
	for _, sh := range s.Shapes {
		if sh.Setup > 0 && worst > sh.Setup {
			t.Errorf("the slowest preparation took %v and the registration charges a setup %v", worst, sh.Setup)
		}
	}
}

// remoteCostliestCells returns the cells whose preparation is the largest one
// the family runs: the batch at its larger size, because that cell builds the
// ring of key slices as well as the population, at the larger of the two value
// sizes, on one goroutine and on as many as the sweep names.
//
// The widest cell is what the registration's charge has to cover, because it
// takes one connection per goroutine and its preparation is the one the
// iteration ramp repeats.
func remoteCostliestCells(t *testing.T) []harness.RemoteParams {
	t.Helper()
	values := harness.RemoteValueLens()
	sizes := harness.RemoteBatchSizes()
	parallel := harness.RemoteParallelism()
	want := map[int]bool{1: true, parallel[len(parallel)-1]: true}
	var out []harness.RemoteParams
	for _, p := range remoteShapeCells() {
		if p.Op != harness.RemoteBatch || p.Keys != sizes[len(sizes)-1] {
			continue
		}
		if p.ValueLen != values[len(values)-1] || !want[p.Parallel] {
			continue
		}
		out = append(out, p)
	}
	if len(out) != len(want) {
		t.Fatalf("the family has %d of the %d cells whose preparation is the costliest", len(out), len(want))
	}
	return out
}

// TestTheRemoteShapeSuiteIsOutOfTheCampaignForTheReasonItStates holds the one
// thing about this registration a reader might otherwise correct.
//
// The suite measures a fake against a wrapper over the same fake. No decision
// record's criterion is computed from it and it claims no identifier, so it is
// evidence about the apparatus rather than a measurement a release rests on,
// and the campaign's ceiling belongs to the measurements decisions rest on.
// The first cells of this shape that a campaign runs are a driver's.
func TestTheRemoteShapeSuiteIsOutOfTheCampaignForTheReasonItStates(t *testing.T) {
	s := mustSuite(t, remoteShapeSuite)
	if !s.OnDemand {
		t.Error("the stand-in suite is in the campaign, and the campaign is for measurements a decision rests on")
	}
	if len(s.Provides) != 0 {
		t.Errorf("the stand-in suite claims %v, and the identifiers of the remote comparisons belong to the drivers", s.Provides)
	}
	if len(s.Criteria) != 0 {
		t.Errorf("the stand-in suite informs criteria %v, and a fake decides nothing", s.Criteria)
	}
	for _, s := range suites.CampaignSuites() {
		if s.Name == remoteShapeSuite {
			t.Error("the campaign runs the stand-in suite")
		}
	}
	if !strings.Contains(s.Description, remoteStandInDriver) {
		t.Errorf("the suite's description does not say it runs the stand-in: %q", s.Description)
	}
}

// TestTheRemoteShapeNamesCarryTheStandInsOwnAxes is what stops a stand-in row
// being read as a driver's.
//
// The topology is the one that matters. The shape carries the design's
// axis so that a driver's standalone rows and its cluster rows are different
// cells; the stand-in has neither arrangement and says so, and a reader who
// finds the word standalone in one of these rows has found a claim nobody
// should believe.
func TestTheRemoteShapeNamesCarryTheStandInsOwnAxes(t *testing.T) {
	for _, p := range remoteShapeCells() {
		if p.Driver != remoteStandInDriver {
			t.Fatalf("a cell of the family is named for driver %s", p.Driver)
		}
		if p.Topology != remoteStandInTopology {
			t.Fatalf("a cell of the family claims the %s topology", p.Topology)
		}
	}
	if remoteStandInTopology == harness.RemoteStandalone || remoteStandInTopology == harness.RemoteCluster {
		t.Errorf("the stand-in claims the %s topology, which is a backend arrangement it does not have", remoteStandInTopology)
	}
	if _, err := strconv.Atoi(remoteStandInTopology); err == nil {
		t.Error("the stand-in's topology reads as a node count")
	}
}
