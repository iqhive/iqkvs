package etcdbench

import (
	"context"
	"flag"
	"fmt"
	"net"
	"net/url"
	"strings"
	"testing"
	"time"

	"go.etcd.io/etcd/server/v3/embed"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// What this suite can decide with no container running.
//
// Every cell of the overhead sweep needs an etcd and no container is running, so
// the benchmark skips and nothing in it would ever have executed. That is the
// state a green condition nobody can demonstrate ends in, and section 8 of
// the plan asks for the opposite: that an overhead cell is shown to fail when
// its two arms are configured to talk to the backend differently, and shown to
// pass when they are not. A cluster in this process is enough for both, and the
// driver module already takes the server for its own tests, so this module takes
// it for this.
//
// What it does not do is produce a number anybody may publish. A member started
// in this process is not the pinned server the campaign measures, so nothing
// here reads a timing: what these tests decide is that the fixture builds the
// arms its cells are named for, that the two arms of a cell hold one
// conversation, and that the cell refuses them when they do not. The figures on
// a row are still owed to a run against a container.

// inProcessReady is how long a member started here is given to become
// serviceable.
//
// It is generous because it bounds a failure rather than a measurement: a member
// that has not answered in this long is not going to, and a test that waited
// longer would report the same thing later.
const inProcessReady = 30 * time.Second

// benchPinTime holds the framework's iteration count for the duration of a test,
// so that these tests may run a cell end to end without waiting for a
// measurement.
//
// The previous value is restored and no test here runs in parallel with another.
func benchPinTime(t *testing.T, spec string) {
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

// inProcessEtcd starts a one-member cluster in this process and returns the
// address to reach it at, stopped when the test ends.
//
// The ports are taken from the operating system rather than written down,
// because several of this repository's modules are tested at once and a port
// this file chose would be a port another test run is already using.
func inProcessEtcd(tb testing.TB) string {
	tb.Helper()
	client, peer := freeAddress(tb), freeAddress(tb)
	cfg := embed.NewConfig()
	cfg.Dir = tb.TempDir()
	// The member writes nothing a person reads, and a benchmark package that
	// printed a server's startup log would bury whatever the test said.
	cfg.LogLevel = "error"
	cfg.ListenClientUrls = []url.URL{mustURL(tb, client)}
	cfg.AdvertiseClientUrls = cfg.ListenClientUrls
	cfg.ListenPeerUrls = []url.URL{mustURL(tb, peer)}
	cfg.AdvertisePeerUrls = cfg.ListenPeerUrls
	cfg.InitialCluster = cfg.InitialClusterFromName(cfg.Name)

	server, err := embed.StartEtcd(cfg)
	if err != nil {
		tb.Fatalf("starting an etcd in this process: %v", err)
	}
	tb.Cleanup(server.Close)
	select {
	case <-server.Server.ReadyNotify():
	case <-time.After(inProcessReady):
		tb.Fatal("the etcd started here did not become serviceable")
	}
	return strings.TrimPrefix(client, "http://")
}

// freeAddress returns an address on the loopback interface that nothing is
// listening on.
func freeAddress(tb testing.TB) string {
	tb.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("taking a port for an etcd in this process: %v", err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		tb.Fatalf("releasing the port again: %v", err)
	}
	return "http://" + addr
}

// mustURL parses an address the line above produced, which cannot fail for any
// reason a test can act on.
func mustURL(tb testing.TB, raw string) url.URL {
	tb.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		tb.Fatalf("parsing %s: %v", raw, err)
	}
	return *u
}

// inProcessCells returns the cheapest cell of each operation.
//
// One goroutine and the smaller value size, because what these tests decide is
// which conversation an arm holds rather than what it costs. The standalone
// topology, because the other is the cluster nothing has built, and it is the
// same fixture either way.
func inProcessCells() []harness.RemoteParams {
	var out []harness.RemoteParams
	for _, p := range registeredCells() {
		if p.ValueLen == harness.RemoteValueLens()[0] && p.Topology == harness.RemoteStandalone {
			out = append(out, p)
		}
	}
	return out
}

// TestTheAdapterArmBorrowsTheClientItIsMeasuredAgainst decides the pairing
// section 8 asks for.
//
// The adapter arm is a store over a client this suite built, through the
// constructor the driver offers for a client the caller owns, so that the client
// the adapter is measured over is the client it is measured against in the same
// configuration. A store that had opened a client of its own would be measured
// over a configuration nothing here chose, and the difference between the two
// configurations would be inside the overhead.
func TestTheAdapterArmBorrowsTheClientItIsMeasuredAgainst(t *testing.T) {
	addr := inProcessEtcd(t)
	arm, err := newAdapterArm(t.Context(), []string{addr})
	if err != nil {
		t.Fatalf("opening the adapter arm: %v", err)
	}
	t.Cleanup(func() {
		if err := arm.Close(); err != nil {
			t.Errorf("closing the adapter arm: %v", err)
		}
	})
	store, ok := arm.(*adapterArm).store.(interface{ Descriptor() iqkvs.Descriptor })
	if !ok {
		t.Fatal("the adapter arm holds a store that describes nothing")
	}
	if store.Descriptor().Probed {
		t.Error("the adapter arm's store probed a cluster it borrowed a client to reach, which is traffic the cell did not ask for")
	}
	if got := arm.Transport().Connections; got == 0 {
		t.Error("the adapter arm reports no connection, so the figure the cell compares is one nobody counted")
	}
}

// TestThePipelineSendsOneRequestPerKeyAndWaitsOnce decides the one row of the
// sweep whose two arms are meant to differ, and the counting the rest of the
// suite rests on.
//
// The pipelined cell exists so that a client sending one request per key meets a
// caller of this library sending one batch, so its two arms hold one
// conversation in the only sense the shape asserts: they wait for the cluster
// the same number of times and differ in how many requests that wait covered.
// This is where both halves of that are read off the handles directly, without a
// cell around them, which is also what puts the fan-out and the statistics
// handler in front of the race detector: every other test here runs a whole
// cell, and a cell prepares under a wall-clock guard the detector breaks.
func TestThePipelineSendsOneRequestPerKeyAndWaitsOnce(t *testing.T) {
	addr := inProcessEtcd(t)
	ctx := t.Context()
	keys := make([]string, harness.RemoteBatchSizes()[0])
	for i := range keys {
		keys[i] = harness.MakeKey(i, harness.RemoteKeyLen)
	}
	value := make([]byte, harness.RemoteValueLens()[0])

	raw, err := newRawArm(ctx, []string{addr})
	if err != nil {
		t.Fatalf("opening the raw arm: %v", err)
	}
	t.Cleanup(func() {
		if err := raw.Close(); err != nil {
			t.Errorf("closing the raw arm: %v", err)
		}
	})
	adapter, err := newAdapterArm(ctx, []string{addr})
	if err != nil {
		t.Fatalf("opening the adapter arm: %v", err)
	}
	t.Cleanup(func() {
		if err := adapter.Close(); err != nil {
			t.Errorf("closing the adapter arm: %v", err)
		}
	})

	// One population, through one arm, because both arms reach one cluster
	// under one prefix and the keys are the same keys. A handle of its own, so
	// that what the writes counted is not in what the read below reports.
	writer := raw.Conn()
	for _, key := range keys {
		if err := writer.Set(ctx, key, value); err != nil {
			t.Fatalf("writing %s: %v", key, err)
		}
	}

	for _, arm := range []struct {
		name     string
		conn     harness.RemoteConn
		requests uint64
	}{
		{harness.RemoteRawArm, raw.Conn(), uint64(len(keys))},
		{harness.RemoteAdapterArm, adapter.Conn(), 1},
	} {
		t.Run(arm.name, func(t *testing.T) {
			found, bytes, err := arm.conn.Pipeline(ctx, keys)
			if err != nil {
				t.Fatalf("reading the keys back: %v", err)
			}
			if found != len(keys) || bytes != len(keys)*len(value) {
				t.Fatalf("the arm found %d keys and %d bytes, and the population holds %d keys of %d bytes",
					found, bytes, len(keys), len(value))
			}
			counts := arm.conn.Counts()
			if counts.Requests != arm.requests {
				t.Errorf("the arm sent %d requests for %d keys, and this one sends %d",
					counts.Requests, len(keys), arm.requests)
			}
			if counts.RoundTrips != 1 {
				t.Errorf("the arm waited for the cluster %d times, and a run of requests sent together is one wait",
					counts.RoundTrips)
			}
		})
	}
}

// TestTheArmsOfACellHoldOneConversation runs the cheapest cell of every
// operation against an in-process cluster and decides that the shape's assertion
// passes over the arms this suite actually builds.
//
// It is the half of section 8's condition that says the gate is not wired
// shut: an assertion nothing passes is as useless as one nothing fails. No
// timing is read, because a member in this process is not the machine the
// campaign measures.
func TestTheArmsOfACellHoldOneConversation(t *testing.T) {
	skipUnderTheRaceDetector(t)
	benchPinTime(t, "20x")
	addr := inProcessEtcd(t)
	// One cache for every cell here rather than one for each, which is the
	// arrangement the family runs in: a cell of a deployment the cache has
	// already opened is measured on the client the cell before it was measured
	// on.
	arms := benchArms(t)
	for _, p := range inProcessCells() {
		t.Run(p.Name(), func(t *testing.T) {
			var ov harness.RemoteOverhead
			testing.Benchmark(func(b *testing.B) {
				ov = harness.RunRemoteCell(b, p, benchFixture(arms, []string{addr}))
			})
			if !ov.Complete() {
				t.Fatalf("the cell produced no comparison: %v", ov.Refused)
			}
			if err := ov.SameConversation(); err != nil {
				t.Errorf("the two arms of the cell did not hold one conversation: %v", err)
			}
			for _, arm := range []struct {
				name string
				res  harness.RemoteArmResult
			}{{harness.RemoteRawArm, ov.Raw}, {harness.RemoteAdapterArm, ov.Adapter}} {
				if got := arm.res.Counts.Uncounted(); len(got) != 0 {
					t.Errorf("the %s arm counted no %v at the seam", arm.name, got)
				}
			}
		})
	}
}

// TestACellRefusesArmsConfiguredDifferently drives the assertion from the
// failing side, which is what section 8 asks to be shown.
//
// The adapter arm is opened with a limit on how many range requests one
// transaction carries and the raw arm is left alone, so the two arms do the same
// work, return the same values and hold a different conversation with the
// cluster: one transaction against two. Nothing about the answer changes, which
// is the point. A cell that reported the pair anyway would publish an overhead
// that is partly the cost of a configuration only one arm had.
//
// It is also what decides that the request counting of this suite is worth its
// cost. A handle that counted one request where its caller called once would see
// nothing here, because the caller called GetMany once either way; what makes
// the divergence visible is that both arms count where the transport begins a
// request, and the figure that carries it is the round trip.
func TestACellRefusesArmsConfiguredDifferently(t *testing.T) {
	skipUnderTheRaceDetector(t)
	benchPinTime(t, "20x")
	addr := inProcessEtcd(t)
	p := batchCell(t)
	f := benchFixture(benchArms(t), []string{addr})
	f.Adapter = func(ctx context.Context) (harness.RemoteClient, error) {
		return newAdapterArmChunkedAt(ctx, []string{addr}, p.Keys/2)
	}
	var ov harness.RemoteOverhead
	testing.Benchmark(func(b *testing.B) { ov = harness.RunRemoteCell(b, p, f) })
	if ov.Refused == nil {
		t.Fatal("a cell whose arms held two conversations was published as a comparison")
	}
	if !strings.Contains(ov.Refused.Error(), "waited for the backend") {
		t.Errorf("the cell was refused as %q, which does not name the figure that diverged", ov.Refused)
	}
	if ov.Complete() {
		t.Error("a refused cell reported itself complete")
	}
}

// batchCell returns the smaller batch cell, which is the cheapest cell whose
// conversation a transaction limit changes.
func batchCell(t *testing.T) harness.RemoteParams {
	t.Helper()
	for _, p := range inProcessCells() {
		if p.Op == harness.RemoteBatch && p.Keys == harness.RemoteBatchSizes()[0] {
			return p
		}
	}
	t.Fatalf("the sweep has no batch cell of %d keys", harness.RemoteBatchSizes()[0])
	return harness.RemoteParams{}
}

// skipUnderTheRaceDetector skips a test that runs a whole cell when the binary
// was built with the detector, for the reason race_test.go gives.
func skipUnderTheRaceDetector(t *testing.T) {
	t.Helper()
	if etcdRaceDetector {
		t.Skip(fmt.Sprint("the harness holds a cell's preparation to a wall-clock budget and the race detector ",
			"multiplies what every write into the cluster in this process costs, so this would fail on the detector ",
			"rather than on the preparation"))
	}
}

// What the family's cache is decided on, which is three rules and an order.
//
// The cache exists so that a client is opened once for the cells of a
// deployment rather than once for every call the framework makes, and
// [armCache] says what that saves the machine. What it must not do is change
// what a cell reports, and there are three ways it could. The shape opens an
// arm's connections before the timer and refuses an arm whose count moves while
// the timer runs, so a client somebody else has already used still has to
// satisfy that. The equivalence gate holds an adapter call against the raw call
// the framework made in the same place, so an arm the cache hands out has to be
// refused by it in the same way, which is what
// TestACellRefusesArmsConfiguredDifferently above now drives over a cached raw
// arm. And a cell's figures are what its own handles counted, less what the
// preparation put in them, so a shared client's counters must not carry the
// previous cell's work into this one.
//
// The first and the third are decided below. The third is the one nothing
// downstream would show, so it is decided by running one cell twice and
// comparing every figure the shape holds a cell to.

// TestTheFamilyOpensOneClientPerDeploymentRatherThanOnePerCell decides the
// property the cache exists for.
//
// The framework calls a cell's body again for every repeat, and this suite has a
// cell for every operation, value size and key count on each of two topologies.
// A family that opened a client for each of those calls pays a socket, a
// handshake and a health check every time, on a backend where each of those is a
// round trip to a member that commits before it answers. So the cells of one
// deployment are measured on one client, and this decides it by asking the
// fixture for the cells the sweep actually has and comparing what comes back.
//
// It also decides the other half, which is that the family does not hold both
// topologies' clients at once. The move is made by hand here rather than by
// asking for the other topology, because this process has one member and the
// other topology is three containers: what the sweep does when it leaves a
// deployment is call the same method this calls.
func TestTheFamilyOpensOneClientPerDeploymentRatherThanOnePerCell(t *testing.T) {
	addr := inProcessEtcd(t)
	ctx := t.Context()
	arms := benchArms(t)
	addrs := []string{addr}

	var raw, store harness.RemoteClient
	cells := 0
	for _, p := range inProcessCells() {
		cells++
		f := benchFixture(arms, addrs)
		gotRaw, err := f.Raw(ctx)
		if err != nil {
			t.Fatalf("opening the raw arm of %s: %v", p.Name(), err)
		}
		gotStore, err := f.Adapter(ctx)
		if err != nil {
			t.Fatalf("opening the adapter arm of %s: %v", p.Name(), err)
		}
		if raw == nil {
			raw, store = gotRaw, gotStore
			continue
		}
		if gotRaw != raw {
			t.Fatalf("%s was handed a second client, so the family opens one per cell", p.Name())
		}
		if gotStore != store {
			t.Fatalf("%s was handed a second store, so the family opens one per cell", p.Name())
		}
		// What the shape does at the end of every call it makes, which must
		// leave the client the next cell is about to be measured on open.
		if err := gotRaw.Close(); err != nil {
			t.Fatalf("the shape closing the raw arm of %s: %v", p.Name(), err)
		}
		if err := gotStore.Close(); err != nil {
			t.Fatalf("the shape closing the adapter arm of %s: %v", p.Name(), err)
		}
	}
	if cells < 2 {
		t.Fatalf("the sweep has %d cell(s) here, which is too few to decide that two of them share a client", cells)
	}
	if _, _, err := raw.Conn().Get(ctx, benchPrefix); err != nil {
		t.Errorf("the client the family keeps could not be read after the cells closed their arms: %v", err)
	}

	if err := arms.reach([]string{addr, addr}); err != nil {
		t.Fatalf("leaving the deployment the cells ran against: %v", err)
	}
	if _, _, err := raw.Conn().Get(ctx, benchPrefix); err == nil {
		t.Error("the client of the deployment the sweep has left still answers, so the family holds both topologies at once")
	}
}

// driftingArm is a kept arm whose client reports one more connection from a
// stated reading of its transport onwards.
//
// It is how a cached arm is shown breaking the first of the shape's rules about
// connections, which is that they are opened and proved before the timer starts
// and that the count does not move while it runs. The arm underneath is one the
// family keeps, so what the cell refuses is a cached arm rather than a stand-in
// of one.
//
// The reading it starts to rise from is the shape's own order: the shape reads
// the transport once before it works the handles, once after each round until
// the count settles, once more before it starts the timer and once after the
// loop. [readingsBeforeTheLoop] is that order counted, the test asserts how many
// readings actually happened, and a shape that read the transport a different
// number of times therefore fails this test rather than passing it quietly.
type driftingArm struct {
	client harness.RemoteClient
	// readings is how many times the shape has read the transport, and after is
	// the reading from which the count starts to rise.
	readings int
	after    int
}

// Conn returns the handle the arm underneath gives, since what drifts here is
// the transport and not the work.
func (a *driftingArm) Conn() harness.RemoteConn { return a.client.Conn() }

// Transport answers with what the client opened until the stated reading, and
// with one more connection on each reading after it.
//
// One more on each rather than one more from then on, because the two halves of
// the rule are decided by two different shapes of drift: a count that rises on
// every reading never settles and is refused before the timer starts, and a
// count that rises once after it has settled is refused for having moved while
// the timer ran. A constant increment would settle and decide only the second.
func (a *driftingArm) Transport() harness.RemoteTransport {
	t := a.client.Transport()
	a.readings++
	if a.readings > a.after {
		t.Connections += uint64(a.readings - a.after)
	}
	return t
}

// Close does what the arm underneath does, which for a kept arm is nothing.
func (a *driftingArm) Close() error { return a.client.Close() }

// readingsBeforeTheLoop is how many times the shape reads an arm's transport
// before it starts the timer, for an arm whose connection count has settled.
//
// One before it works the handles, one after the round that settles it, and one
// on the way into the timed region.
const readingsBeforeTheLoop = 3

// TestACachedArmIsRefusedWhenItsConnectionsMove drives the first of the three
// rules from the failing side.
//
// A cached client is one several cells have used, so the question the shape asks
// of it is exactly the question it asks of a client opened for the cell: were
// the connections open before the timer started, and did the count hold while it
// ran. Both halves are driven here over an arm the family keeps, so that a cache
// which put a client beyond either check would fail this rather than publish a
// row whose connection figure is about how long the arm ran.
//
// This suite's fixture declares that the two arms of a cell may hold different
// numbers of connections, and that waiver is about the comparison between the
// arms rather than about either arm's own count. These two refusals are the half
// of the rule the waiver does not touch, which is what makes driving them worth
// the lines.
func TestACachedArmIsRefusedWhenItsConnectionsMove(t *testing.T) {
	skipUnderTheRaceDetector(t)
	benchPinTime(t, "20x")
	addr := inProcessEtcd(t)
	p := inProcessCellOf(t, harness.RemoteHit)

	for _, c := range []struct {
		name  string
		after int
		want  string
	}{
		{"before the timer starts", 0, "opens them for the work rather than for its callers"},
		{"while the timer runs", readingsBeforeTheLoop, "dialled inside the measurement"},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := benchFixture(benchArms(t), []string{addr})
			kept := f.Raw
			var drifting *driftingArm
			f.Raw = func(ctx context.Context) (harness.RemoteClient, error) {
				arm, err := kept(ctx)
				if err != nil {
					return nil, err
				}
				drifting = &driftingArm{client: arm, after: c.after}
				return drifting, nil
			}
			var ov harness.RemoteOverhead
			testing.Benchmark(func(b *testing.B) { ov = harness.RunRemoteCell(b, p, f) })
			if ov.Refused == nil {
				t.Fatal("a cached arm whose connection count moved was published as a measurement")
			}
			if !strings.Contains(ov.Refused.Error(), c.want) {
				t.Errorf("the cell was refused as %q, which does not say that the arm's connections moved", ov.Refused)
			}
			if drifting == nil {
				t.Fatal("the fixture never opened the raw arm, so nothing was decided")
			}
			if drifting.readings != readingsBeforeTheLoop+1 {
				t.Errorf("the shape read the arm's transport %d times and this test is written against %d; "+
					"the order the shape reads it in has moved and the reading this arm drifts from is no longer the right one",
					drifting.readings, readingsBeforeTheLoop+1)
			}
		})
	}
}

// TestACellsFiguresDoNotDependOnWhichCellRanBefore decides the third rule, which
// is the one nothing downstream would show.
//
// A cell's figures are what its own handles counted less what the preparation
// put in them, and its connection count is a total taken where the transport
// dialled. All three of those readings are taken from a client the family may
// have handed to another cell first, so a cache that let any of the previous
// cell's work through would make a row depend on the order the sweep ran in.
// Nothing in a table would say so and no gate would catch it, which is why it is
// decided here by running one cell twice: once on clients the cache opens for
// it, and once on clients another cell of the same deployment has already been
// measured on. Every figure the shape holds a cell to has to be the same both
// times.
//
// The timing is not one of them and is not compared. What is compared is the
// work and the counting: the operations the loop ran, the keys they found, the
// bytes of value they moved, and the four figures of section 10 this suite
// counts, which are deterministic for a cell whose trace, keyspace and iteration
// count are all fixed.
func TestACellsFiguresDoNotDependOnWhichCellRanBefore(t *testing.T) {
	skipUnderTheRaceDetector(t)
	benchPinTime(t, "20x")
	addr := inProcessEtcd(t)
	subject := inProcessCellOf(t, harness.RemoteHit)
	before := inProcessCellOf(t, harness.RemoteWrite)

	alone := runInProcessCell(t, benchArms(t), addr, subject)
	shared := benchArms(t)
	runInProcessCell(t, shared, addr, before)
	after := runInProcessCell(t, shared, addr, subject)

	for _, arm := range []struct {
		name         string
		alone, after harness.RemoteArmResult
	}{
		{harness.RemoteRawArm, alone.Raw, after.Raw},
		{harness.RemoteAdapterArm, alone.Adapter, after.Adapter},
	} {
		t.Run(arm.name, func(t *testing.T) {
			compareArmFigures(t, before.Op, arm.alone, arm.after)
		})
	}
}

// runInProcessCell runs one cell through the cache it is given and answers with
// what the two arms reported, failing the test when the cell produced no
// comparison.
func runInProcessCell(t *testing.T, arms *armCache, addr string, p harness.RemoteParams) harness.RemoteOverhead {
	t.Helper()
	var ov harness.RemoteOverhead
	testing.Benchmark(func(b *testing.B) {
		ov = harness.RunRemoteCell(b, p, benchFixture(arms, []string{addr}))
	})
	if !ov.Complete() {
		t.Fatalf("the cell %s produced no comparison: %v", p.Name(), ov.Refused)
	}
	return ov
}

// compareArmFigures fails the test when two runs of one cell reported different
// work or different counting, naming the cell that ran in between.
func compareArmFigures(t *testing.T, ran harness.RemoteOp, alone, after harness.RemoteArmResult) {
	t.Helper()
	for _, figure := range []struct {
		name         string
		alone, after uint64
	}{
		{"operations", uint64(alone.Ops), uint64(after.Ops)},
		{"keys found", uint64(alone.Found), uint64(after.Found)},
		{"bytes of value", uint64(alone.Bytes), uint64(after.Bytes)},
		{"requests", alone.Counts.Requests, after.Counts.Requests},
		{"round trips", alone.Counts.RoundTrips, after.Counts.RoundTrips},
		{"bytes charged to the model", alone.Counts.WireBytes, after.Counts.WireBytes},
		// The connections are deliberately not among them, and the reason is
		// the one the fixture already states by setting ConnectionsMayDiffer:
		// what this arm can count is how many times its transport dialled, and
		// this client's count at construction is not deterministic. A cell that
		// opened its own clients drew that number per cell; a cell handed a
		// family's clients publishes the number the family drew. Holding two
		// runs of one cell to the same connection count therefore fails on the
		// draw rather than on the cell, which it did about one run in ten.
		//
		// What is lost by leaving it out is nothing this test was for: the work
		// a cell did, and the counting of that work, are the six figures above.
	} {
		if figure.alone != figure.after {
			t.Errorf("the cell reported %d %s on clients opened for it and %d on clients a %s cell had been measured on, "+
				"so its figures depend on which cell the family ran before it",
				figure.alone, figure.name, figure.after, ran)
		}
	}
}

// inProcessCellOf returns the cheapest cell of one operation.
func inProcessCellOf(t *testing.T, op harness.RemoteOp) harness.RemoteParams {
	t.Helper()
	for _, p := range inProcessCells() {
		if p.Op == op {
			return p
		}
	}
	t.Fatalf("the sweep has no %s cell", op)
	return harness.RemoteParams{}
}
