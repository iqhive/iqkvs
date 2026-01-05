package redisbench

import (
	"context"
	"flag"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/driver/goredis"
	"github.com/iqhive/iqkvs/driver/redis"
)

// What this suite can decide with no container running.
//
// Every cell of B-RD-01 needs a Redis and no container is running, so the
// benchmark skips and nothing in it has ever executed. That is the state a
// green condition nobody can demonstrate ends in, and the plan's section 8
// asks for the opposite: that an overhead cell is shown to fail when its two
// arms are configured to talk to the backend differently, and shown to pass
// when they are not. An in-process Redis is enough for both, and it is already
// in this module for the cross-driver checks.
//
// What it does not do is produce a number anybody may publish. An emulator in
// this process is not the pinned server the campaign measures, so nothing here
// reads a timing: what these tests decide is that the fixture builds the arms
// its cells are named for, that the two arms of a cell hold one conversation,
// and that the cell refuses them when they do not. The figures on a row are
// still owed to a run against a container.

// benchPinTime holds the framework's iteration count for the duration of a
// test, so that these tests may run a cell end to end without waiting for a
// measurement.
//
// The previous value is restored and no test here runs in parallel with
// another.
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

// inProcessRedis starts an in-process Redis and returns the address to reach it
// at, closed when the test ends.
func inProcessRedis(tb testing.TB) string {
	tb.Helper()
	return miniredis.RunT(tb).Addr()
}

// standaloneAt is one address as the fixture takes its servers.
//
// The tests here open one emulator, and the fixture takes the set a cell's
// arms dial because the other half of the sweep dials three. It is written as
// a function so that a test cannot pass a single address as a cluster by
// forgetting a field.
func standaloneAt(addr string) serverSet { return serverSet{Addrs: []string{addr}} }

// inProcessCells returns the cheapest cell of each operation, for each client
// library.
//
// One goroutine and the smaller value size, because what these tests decide is
// which conversation an arm holds rather than what it costs, and a parallel
// cell needs more processors than a test may assume. The standalone topology,
// because the emulator in this process answers as one node whatever it is
// asked: a cluster cell driven against it would be a cluster of one, which
// decides nothing about the half of the sweep that is about which node owns a
// key. The cluster arms are decided against the stack instead, in
// cluster_test.go.
func inProcessCells() []harness.RemoteParams {
	var out []harness.RemoteParams
	for _, p := range benchCells() {
		if p.Parallel == 1 && p.ValueLen == harness.RemoteValueLens()[0] && p.Topology == harness.RemoteStandalone {
			out = append(out, p)
		}
	}
	return out
}

// TestTheFixtureBuildsTheLibraryEachCellNames decides the correspondence
// between a row's name and the code that produced it.
//
// criterion 38 is which of two client libraries a caller should prefer,
// and a cell whose name and fixture disagreed would publish one library's
// numbers under the other's name, which is the one error in this comparison
// that no reader of the table can detect. Counting the cells cannot decide it,
// because the count is the same either way: the fixture has to be opened and
// the arms it returns have to be the library the cell's name carries.
func TestTheFixtureBuildsTheLibraryEachCellNames(t *testing.T) {
	addr := inProcessRedis(t)
	ctx := t.Context()

	named := map[library]int{}
	for _, p := range benchCells() {
		lib := libraryOf(p)
		if lib == "" {
			t.Errorf("the cell %s names no client library this suite has", p.Name())
			continue
		}
		named[lib]++
	}
	if len(named) == 0 {
		t.Fatal("no cell names a client library, so there is no fixture to decide")
	}

	for lib := range named {
		t.Run(string(lib), func(t *testing.T) {
			f := benchFixture(benchArms(t), lib, standaloneAt(addr))
			raw, err := f.Raw(ctx)
			if err != nil {
				t.Fatalf("opening the raw arm of %s: %v", lib, err)
			}
			if got := rawArmLibrary(raw); got != lib {
				t.Errorf("the cells named %s are measured against the raw arm of %s", lib, got)
			}

			adapter, err := f.Adapter(ctx)
			if err != nil {
				t.Fatalf("opening the adapter arm of %s: %v", lib, err)
			}
			if got := adapterArmLibrary(adapter); got != lib {
				t.Errorf("the cells named %s are measured on the adapter over %s", lib, got)
			}
		})
	}
}

// rawArmLibrary reports which client library a raw arm was built from, read
// from the arm itself rather than from anything it was told.
//
// A label an arm carries would be decided by whoever set the label, which is
// the mistake this test exists to catch, so the answer comes from the concrete
// type the constructor returned.
func rawArmLibrary(c harness.RemoteClient) library {
	switch armBehind(c).(type) {
	case *rueidisRawArm:
		return rueidisLibrary
	case *goredisRawArm:
		return goredisLibrary
	default:
		return ""
	}
}

// adapterArmLibrary reports which driver an adapter arm was built from, read
// from the store it holds for the reason [rawArmLibrary] gives.
func adapterArmLibrary(c harness.RemoteClient) library {
	arm, ok := armBehind(c).(*adapterArm)
	if !ok {
		return ""
	}
	switch arm.store.(type) {
	case *redis.Store:
		return rueidisLibrary
	case *goredis.Store:
		return goredisLibrary
	default:
		return ""
	}
}

// TestTheAdapterArmBorrowsTheClientItIsMeasuredAgainst decides the pairing
// section 8 asks for.
//
// The adapter arm is a store over a client this suite built, through the
// constructor each driver offers for a client the caller owns, so that the
// client the adapter is measured over is the client it is measured against in
// the same configuration. A store that had opened a client of its own would be
// measured over a configuration nothing here chose, and the difference between
// the two configurations would be inside the overhead.
func TestTheAdapterArmBorrowsTheClientItIsMeasuredAgainst(t *testing.T) {
	addr := inProcessRedis(t)
	for _, lib := range libraries() {
		t.Run(string(lib), func(t *testing.T) {
			arm, err := newAdapterArm(t.Context(), lib, standaloneAt(addr))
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
				t.Error("the adapter arm's store probed a server it borrowed a client to reach, which is traffic the cell did not ask for")
			}
			if got := arm.Transport().Connections; got == 0 {
				t.Error("the adapter arm reports no connection, so the figure the cell compares is one nobody counted")
			}
		})
	}
}

// TestTheArmsOfACellHoldOneConversation runs the cheapest cell of every
// operation against an in-process Redis and decides that the shape's assertion
// passes over the arms this suite actually builds.
//
// It is the half of section 8's green clause that says the gate is not wired
// shut: an assertion nothing passes is as useless as one nothing fails. No
// timing is read, because an emulator in this process is not the machine the
// campaign measures.
func TestTheArmsOfACellHoldOneConversation(t *testing.T) {
	benchPinTime(t, "20x")
	addr := inProcessRedis(t)
	// One cache for every cell here rather than one for each, which is the
	// arrangement the family runs in: a cell of a column the cache has already
	// opened is measured on the client the cell before it was measured on.
	arms := benchArms(t)
	for _, p := range inProcessCells() {
		t.Run(p.Name(), func(t *testing.T) {
			var ov harness.RemoteOverhead
			testing.Benchmark(func(b *testing.B) {
				ov = harness.RunRemoteCell(b, p, benchFixture(arms, libraryOf(p), standaloneAt(addr)))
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
// The adapter arm is opened with a limit on how many keys one request carries
// and the raw arm is left alone, so the two arms do the same work, return the
// same values and hold a different conversation with the server: one batch
// against several. Nothing about the answer changes, which is the point. A cell
// that reported the pair anyway would publish an overhead that is partly the
// cost of a configuration only one arm had.
func TestACellRefusesArmsConfiguredDifferently(t *testing.T) {
	// Long enough for the difference to exceed what the arms' connections can
	// explain, which is what the gate tolerates. Twenty iterations could not:
	// two arms holding different conversations differ by a command's framing
	// on each operation, and a pool of sixteen is allowed more than that in
	// handshakes alone.
	benchPinTime(t, "2000x")
	addr := inProcessRedis(t)
	for _, lib := range libraries() {
		t.Run(string(lib), func(t *testing.T) {
			p := batchCellOf(t, lib)
			f := benchFixture(benchArms(t), lib, standaloneAt(addr))
			f.Adapter = func(ctx context.Context) (harness.RemoteClient, error) {
				return newAdapterArmChunkedAt(ctx, lib, standaloneAt(addr), p.Keys/2)
			}
			var ov harness.RemoteOverhead
			testing.Benchmark(func(b *testing.B) { ov = harness.RunRemoteCell(b, p, f) })
			if ov.Refused == nil {
				t.Fatal("a cell whose arms held two conversations was published as a comparison")
			}
			if !strings.Contains(ov.Refused.Error(), "bytes on the wire") {
				t.Errorf("the cell was refused as %q, which does not name the figure that diverged", ov.Refused)
			}
			if ov.Complete() {
				t.Error("a refused cell reported itself complete")
			}
		})
	}
}

// batchCellOf returns the smaller batch cell of one library, which is the
// cheapest cell whose conversation a request limit changes.
func batchCellOf(t *testing.T, lib library) harness.RemoteParams {
	t.Helper()
	for _, p := range inProcessCells() {
		if libraryOf(p) == lib && p.Op == harness.RemoteBatch && p.Keys == harness.RemoteBatchSizes()[0] {
			return p
		}
	}
	t.Fatalf("the sweep has no batch cell of %d keys for %s", harness.RemoteBatchSizes()[0], lib)
	return harness.RemoteParams{}
}

// What the family's cache is decided on, which is three rules and an order.
//
// The cache exists so that a client is opened once for the cells of a column
// rather than once for every call the framework makes, and [armCache] says what
// that saves the machine. What it must not do is change what a cell reports,
// and there are three ways it could. The shape opens an arm's connections
// before the timer and refuses an arm whose count moves while the timer runs,
// so a client somebody else has already used still has to satisfy that. The
// equivalence gate holds an adapter call against the raw call the framework made
// in the same place, so an arm the cache hands out has to be refused by it in
// the same way. And a cell's figures are what its own handles counted, less what
// the preparation put in them, so a shared client's counters must not carry the
// previous cell's work into this one.
//
// The first two are decided from the failing side below, because a refusal
// nobody drives is a refusal nobody has seen. The third is decided by running
// one cell twice, once on clients opened for it and once on clients another cell
// has been measured on, and comparing every figure the shape holds a cell to. A
// difference there would be the worst defect this change could introduce, since
// it would show in no row and in no gate.

// TestTheFamilyOpensOneClientPerColumnRatherThanOnePerCell decides the property
// that keeps this suite inside the machine's ephemeral ports.
//
// The framework calls a cell's body again for every step of an iteration ramp
// and again for every repeat, and this suite has a cell for every operation,
// value size and width on each of four columns. A family that opened a client
// for each of those calls asks the machine for a pool over and over, and the
// kernel holds every closed socket for its recycling delay. So the cells of one
// column are measured on one client, and this decides it by asking the fixture
// for the cells the sweep actually has and comparing what comes back.
//
// It also decides the other half, which is that the family does not hold every
// column's client at once: a server accepts a bounded number of connections, and
// the clients of a column are released when the sweep reaches the next.
func TestTheFamilyOpensOneClientPerColumnRatherThanOnePerCell(t *testing.T) {
	addr := inProcessRedis(t)
	ctx := t.Context()
	arms := benchArms(t)
	servers := standaloneAt(addr)
	lib := libraries()[0]

	var raw, store harness.RemoteClient
	cells := 0
	for _, p := range inProcessCells() {
		if libraryOf(p) != lib {
			continue
		}
		cells++
		f := benchFixture(arms, lib, servers)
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
			t.Fatalf("%s was handed a second client of %s, so the family opens one per cell", p.Name(), lib)
		}
		if gotStore != store {
			t.Fatalf("%s was handed a second store over %s, so the family opens one per cell", p.Name(), lib)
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
		t.Fatalf("the sweep has %d cell(s) on one column here, which is too few to decide that two of them share a client", cells)
	}
	if _, _, err := raw.Conn().Get(ctx, harness.MakeKey(0, harness.RemoteKeyLen)); err != nil {
		t.Errorf("the client the family keeps could not be read after the cells closed their arms: %v", err)
	}

	if _, err := arms.rawClient(ctx, libraries()[1], servers); err != nil {
		t.Fatalf("opening the client of the next column: %v", err)
	}
	if _, _, err := raw.Conn().Get(ctx, harness.MakeKey(0, harness.RemoteKeyLen)); err == nil {
		t.Error("the client of the column the sweep has left still answers, so the family holds every column's client at once")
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
// A cached client is one several cells have used, so the question the shape
// asks of it is exactly the question it asks of a client opened for the cell:
// were the connections open before the timer started, and did the count hold
// while it ran. Both halves are driven here over an arm the family keeps, so
// that a cache which put a client beyond either check would fail this rather
// than publish a row whose connection figure is about how long the arm ran.
func TestACachedArmIsRefusedWhenItsConnectionsMove(t *testing.T) {
	benchPinTime(t, "20x")
	addr := inProcessRedis(t)
	lib := libraries()[0]
	p := inProcessCellOf(t, lib, harness.RemoteHit)

	for _, c := range []struct {
		name  string
		after int
		want  string
	}{
		{"before the timer starts", 0, "opens them for the work rather than for its callers"},
		{"while the timer runs", readingsBeforeTheLoop, "dialled inside the measurement"},
	} {
		t.Run(c.name, func(t *testing.T) {
			arms := benchArms(t)
			f := benchFixture(arms, lib, standaloneAt(addr))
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
// put in them, and its connection count is a total taken where the client
// dialled. All three of those readings are taken from a client the family may
// have handed to another cell first, so a cache that let any of the previous
// cell's work through would make a row depend on the order the sweep ran in.
// Nothing in a table would say so and no gate would catch it, which is why it is
// decided here by running one cell twice: once on clients the cache opens for
// it, and once on clients another cell of the same column has already been
// measured on. Every figure the shape holds a cell to has to be the same both
// times.
//
// The timing is not one of them and is not compared. What is compared is the
// work and the counting: the operations the loop ran, the keys they found, the
// bytes of value they moved, and the four figures of section 10 this suite
// counts, which are deterministic for a cell whose trace, keyspace and iteration
// count are all fixed.
func TestACellsFiguresDoNotDependOnWhichCellRanBefore(t *testing.T) {
	benchPinTime(t, "20x")
	addr := inProcessRedis(t)
	for _, lib := range libraries() {
		t.Run(string(lib), func(t *testing.T) {
			subject := inProcessCellOf(t, lib, harness.RemoteHit)
			before := inProcessCellOf(t, lib, harness.RemoteWrite)

			alone := runInProcessCell(t, benchArms(t), lib, addr, subject)
			shared := benchArms(t)
			runInProcessCell(t, shared, lib, addr, before)
			after := runInProcessCell(t, shared, lib, addr, subject)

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
		})
	}
}

// runInProcessCell runs one cell through the cache it is given and answers with
// what the two arms reported, failing the test when the cell produced no
// comparison.
func runInProcessCell(t *testing.T, arms *armCache, lib library, addr string, p harness.RemoteParams) harness.RemoteOverhead {
	t.Helper()
	var ov harness.RemoteOverhead
	testing.Benchmark(func(b *testing.B) {
		ov = harness.RunRemoteCell(b, p, benchFixture(arms, lib, standaloneAt(addr)))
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
		{"bytes on the wire", alone.Counts.WireBytes, after.Counts.WireBytes},
		{"connections", alone.Counts.Connections, after.Counts.Connections},
	} {
		if figure.alone != figure.after {
			t.Errorf("the cell reported %d %s on clients opened for it and %d on clients a %s cell had been measured on, "+
				"so its figures depend on which cell the family ran before it",
				figure.alone, figure.name, figure.after, ran)
		}
	}
}

// inProcessCellOf returns the cheapest cell of one library and one operation.
func inProcessCellOf(t *testing.T, lib library, op harness.RemoteOp) harness.RemoteParams {
	t.Helper()
	for _, p := range inProcessCells() {
		if libraryOf(p) == lib && p.Op == op {
			return p
		}
	}
	t.Fatalf("the sweep has no %s cell for %s", op, lib)
	return harness.RemoteParams{}
}
