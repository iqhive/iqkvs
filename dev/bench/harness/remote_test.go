package harness

import (
	"context"
	"errors"
	"flag"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// The tests of the raw-client-versus-adapter shape.
//
// They divide in two. The arithmetic and the refusals are decided by functions
// over fabricated inputs, because a benchmark's arithmetic checked only by
// running a benchmark is checked by nothing a reader can see. The shape itself
// is then run end to end against a store in this file, at a pinned iteration
// count, so that the claim that it computes an overhead and four seam figures
// is a test rather than a sentence.

// remoteTestStore is the backend both arms of this file's stand-in talk to.
//
// It is a map behind a mutex. What it is does not matter: the shape has no
// opinion about the backend, and what these tests are about is the plumbing
// above it.
type remoteTestStore struct {
	mu   sync.Mutex
	data map[string][]byte
}

func newRemoteTestStore() *remoteTestStore {
	return &remoteTestStore{data: map[string][]byte{}}
}

func (s *remoteTestStore) get(key string) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.data[key]
	return v, ok
}

func (s *remoteTestStore) set(key string, value []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[key] = value
}

// remoteTestFraming is what the stand-in charges one request and one response
// for the framing around the key and the value.
//
// It is a model of a wire and not a wire. It exists so that the seam figures
// move for reasons a reader can follow, because a seam that counted nothing
// would leave the four figures at zero and prove only that they are printed.
const remoteTestFraming = 16

// remoteTestFault names a step at which a fabricated arm's client stops
// answering.
//
// It is the second half of the fabrication and it reaches refusals the first
// half cannot: what the fields of [remoteTestArm] fabricate is a client that
// answered wrongly, and what these fabricate is one that could not answer, a
// backend that refuses the connection, refuses a write, or stops answering
// reads before or after the arm's timed region. Each of those is a separate
// refusal of the shape and each names the step it happened at, which is what
// a test reads.
type remoteTestFault string

const (
	// remoteFaultNone is a client that answers, which every passing test uses.
	remoteFaultNone remoteTestFault = ""
	// remoteFaultOpen refuses the connection.
	remoteFaultOpen remoteTestFault = "open"
	// remoteFaultPopulate refuses the writes the population makes, which fall
	// on the handles the goroutines take rather than on the one the
	// preparation samples with, because the shape populates through the
	// handles the cell will run on.
	remoteFaultPopulate remoteTestFault = "populate"
	// remoteFaultSample refuses the reads of the sample taken before the timed
	// region.
	remoteFaultSample remoteTestFault = "sample"
	// remoteFaultResample answers the first sample and refuses the second,
	// which is the reading the arm takes after its timed region.
	remoteFaultResample remoteTestFault = "resample"
	// remoteFaultWarm refuses the operations the shape performs on every
	// handle to open the arm's connections, which happen before the timed
	// region and on the handles the goroutines take.
	remoteFaultWarm remoteTestFault = "warm"
	// remoteFaultLoop refuses the operations of the timed region itself, and
	// falls on the handles the goroutines take rather than on the one the
	// preparation samples with. It answers the rounds that open the arm's
	// connections, because the step it names is the one after them.
	remoteFaultLoop remoteTestFault = "loop"
)

// remoteTestWarmSteps is how many reads the shape performs on each of an arm's
// handles before its timed region.
//
// The shape works every handle until the arm's connection count settles, and
// the count this stand-in's client reports is the number of handles it has
// handed out, which no operation changes. The first round therefore settles it
// and each handle answers one read before the timed region, which is what tells
// the fault that falls inside the region from the one that falls before it.
//
// Reads rather than operations, because the population now runs through these
// same handles and its writes come first. A fault placed by a count of every
// operation would land somewhere in the thousand keys instead of at the step it
// names.
const remoteTestWarmSteps = 1

// remoteTestFaultMessage is what every fabricated fault answers with. One
// message for all of them, because what a test reads is the step the shape
// names around the error rather than the error the client gave.
const remoteTestFaultMessage = "the fabricated backend stopped answering"

// remoteTestConn is one goroutine's handle on the stand-in's client.
type remoteTestConn struct {
	store  *remoteTestStore
	counts RemoteCounts
	arm    remoteTestArm
	// reads is how many keys this handle has read, which is what the
	// fabrication that forgets counts against.
	reads int
	// ops is how many of the cell's operations this handle has performed, a
	// pipelined read of many keys counting as one. It is what separates the
	// operations that open the arm's connections from the ones the timed
	// region performs, which read the same keys through the same handle.
	ops int
	// forgetful makes this handle answer that nothing is there once it has
	// read the sample the arm takes before its timed region.
	forgetful bool
	// fails is the fault this handle carries, which is the arm's fault when
	// this is the handle the step it names runs on and none otherwise.
	fails remoteTestFault
}

// stopsReading reports whether this handle's fault falls on the read it is
// about to answer.
func (c *remoteTestConn) stopsReading() bool {
	switch c.fails {
	case remoteFaultSample, remoteFaultWarm:
		return true
	case remoteFaultLoop:
		// The rounds that open the arm's connections are answered, because
		// this fault is the one that falls inside the timed region and an arm
		// refused before it would be refused by the other one. Counted in
		// reads, so that the population's writes through this handle do not
		// move the step this fault falls at.
		return c.reads > remoteTestWarmSteps
	case remoteFaultResample:
		// The sample is taken twice and reads the same keys both times, so the
		// reads of the second one are the ones past the length of the first.
		return c.reads > 2*RemoteWitnessKeys
	default:
		return false
	}
}

// spend adds what this arm's fabrication makes one operation cost beyond the
// operation itself.
//
// It is called by the three operations that reach the store and not by the
// pipelined read, which performs its own reads through Get and has already paid
// through them.
func (c *remoteTestConn) spend() {
	c.counts.RoundTrips += c.arm.extraRoundTrips
	c.counts.WireBytes += c.arm.extraWireBytes
}

func (c *remoteTestConn) Get(_ context.Context, key string) (int, bool, error) {
	c.ops++
	return c.read(key)
}

// read is one key read, which is what a single read of this handle is and what
// each key of its pipelined read is. It counts no operation of its own, so that
// a pipelined read of many keys is one operation of the cell.
func (c *remoteTestConn) read(key string) (int, bool, error) {
	v, found := c.store.get(key)
	c.reads++
	c.counts.Requests++
	c.counts.RoundTrips++
	c.counts.WireBytes += uint64(2*remoteTestFraming + len(key) + len(v))
	c.spend()
	if c.stopsReading() {
		return 0, false, errors.New(remoteTestFaultMessage)
	}
	if c.forgetful && c.reads > 2*RemoteWitnessKeys {
		return 0, false, nil
	}
	if c.arm.findsEverything {
		return len(v) + c.arm.extra, true, nil
	}
	return len(v) + c.arm.extra, found, nil
}

func (c *remoteTestConn) Set(_ context.Context, key string, value []byte) error {
	c.ops++
	c.store.set(key, value)
	c.counts.Requests++
	c.counts.RoundTrips++
	c.counts.WireBytes += uint64(2*remoteTestFraming + len(key) + len(value))
	c.spend()
	// The population is what a handle writes before it has read anything, and
	// the timed region of a write cell is what it writes afterwards, so the two
	// faults that fall on writes are told apart by whether the rounds that open
	// the connections have run. The fault that names those rounds is not here
	// at all: they are reads.
	if (c.fails == remoteFaultPopulate && c.reads == 0) ||
		(c.fails == remoteFaultLoop && c.reads > 0) {
		return errors.New(remoteTestFaultMessage)
	}
	return nil
}

func (c *remoteTestConn) GetMany(_ context.Context, keys []string) (int, int, error) {
	c.ops++
	if c.fails == remoteFaultWarm || (c.fails == remoteFaultLoop && c.ops > remoteTestWarmSteps) {
		return 0, 0, errors.New(remoteTestFaultMessage)
	}
	found, bytes := 0, 0
	for _, k := range keys {
		v, ok := c.store.get(k)
		if ok {
			found++
			bytes += len(v)
		}
		c.counts.WireBytes += uint64(len(k) + len(v))
	}
	c.counts.Requests++
	c.counts.RoundTrips++
	c.counts.WireBytes += 2 * remoteTestFraming
	c.spend()
	return found, bytes + c.arm.extra*len(keys), nil
}

func (c *remoteTestConn) Pipeline(_ context.Context, keys []string) (int, int, error) {
	c.ops++
	found, bytes := 0, 0
	for _, k := range keys {
		n, ok, err := c.read(k)
		if err != nil {
			return 0, 0, err
		}
		if ok {
			found++
			bytes += n
		}
		// A pipelined run sends one request per key and waits once, so the
		// round trip the single read counted is given back.
		c.counts.RoundTrips--
	}
	c.counts.RoundTrips++
	return found, bytes, nil
}

func (c *remoteTestConn) Counts() RemoteCounts { return c.counts }

// remoteTestArm is how a test fabricates an arm that did something other than
// the cell's work.
//
// Each field breaks one of the things the shape refuses a cell for, and each
// is a way a real driver's arm can go wrong: an adapter that returns a
// different number of bytes from the client it wraps, one that reports a key
// it does not have, and a store that changed under an arm while the arm was
// being timed. The zero value is an arm that does the cell's work, which is
// what every passing test uses.
type remoteTestArm struct {
	// extra is added to the byte count every read reports.
	extra int
	// findsEverything makes every read answer that the key was there, which
	// leaves the timed region's own work untouched and makes the arm's sample
	// disagree with the other arm's on the keys neither store holds.
	findsEverything bool
	// forgetsAfterSampling makes the first handle the arm takes, which is the
	// one it samples with either side of its timed region, answer that nothing
	// is there once the first sample is taken.
	forgetsAfterSampling bool
	// fails is the step at which this arm's client stops answering, for the
	// refusals no wrong answer can reach.
	fails remoteTestFault
	// extraRoundTrips is how many further times each operation waits for the
	// backend, which is an adapter that turns one operation into two exchanges
	// and is the first thing the conversation gate is for.
	extraRoundTrips uint64
	// extraWireBytes is how many further bytes each operation puts on the
	// wire, which is an arm whose protocol spells the same work differently.
	extraWireBytes uint64
	// extraConnections is how many further connections this arm's client
	// opened, which is a pool configured differently from the other arm's.
	extraConnections uint64
	// silentTransport is a client that will not say how many connections it
	// used, which is the answer a client library with no pool statistics gives
	// and which leaves the figure uncounted rather than fabricated.
	silentTransport bool
}

// remoteTestClient hands out one handle per goroutine and counts each as a
// connection.
type remoteTestClient struct {
	store *remoteTestStore
	arm   remoteTestArm
	// handed is how many handles this client has given out. The first is the
	// one an arm prepares and samples with, which is the only one the
	// forgetting fabrication touches: a handle that forgot inside the timed
	// region would fail the cell's own operation instead, which is a different
	// refusal from the one that fabrication is for.
	handed int
}

func (c *remoteTestClient) Conn() RemoteConn {
	c.handed++
	// The first handle is the one the preparation samples with and the rest are
	// the cell's own, which the population, the opening rounds and the timed
	// region all run on, so each fault falls on the handles that run the step
	// it names and on no others.
	fails := remoteFaultNone
	switch {
	case c.arm.fails == remoteFaultLoop || c.arm.fails == remoteFaultWarm || c.arm.fails == remoteFaultPopulate:
		// All three fall on the handles the goroutines work through rather than
		// on the one the preparation samples with: the population is written
		// through the cell's own handles, and the rounds and the loop run on
		// them.
		if c.handed > 1 {
			fails = c.arm.fails
		}
	case c.handed == 1:
		fails = c.arm.fails
	}
	return &remoteTestConn{
		store:     c.store,
		arm:       c.arm,
		forgetful: c.arm.forgetsAfterSampling && c.handed == 1,
		fails:     fails,
	}
}

// Transport answers with what this client knows about its own connections.
//
// A handle of this stand-in is a connection, so the count is the number handed
// out, the preparation's included, and it is answered by the client rather than
// by a handle for the reason the shape gives: a handle that answered with a
// literal would satisfy the comparison between the two arms whatever either arm
// did. The byte count is left at zero, because this stand-in charges its bytes
// through the handles' own model instead.
func (c *remoteTestClient) Transport() RemoteTransport {
	if c.arm.silentTransport {
		return RemoteTransport{}
	}
	return RemoteTransport{Connections: uint64(c.handed) + c.arm.extraConnections}
}

func (c *remoteTestClient) Close() error { return nil }

// remoteTestFixture returns a fixture whose two arms do the cell's work.
func remoteTestFixture() RemoteFixture {
	return remoteTestFixtureOf(remoteTestArm{}, remoteTestArm{})
}

// remoteTestFixtureOf returns a fixture whose two arms share one store and
// behave as each argument says.
//
// The seam is declared as two arms observing one protocol and learning their
// round trips, which is what this stand-in is: each arm counts what crossed its
// own seam rather than reading a figure the other arm also computed, and a
// fabricated arm can put more bytes on that seam, or wait again, for the same
// work. Declaring both is what lets those two halves of the conversation gate be
// driven from the failing side here, which a fixture declaring a model would
// not, and the cases that pass a modelled fixture are how the other side of
// each declaration is driven.
func remoteTestFixtureOf(raw, adapter remoteTestArm) RemoteFixture {
	store := newRemoteTestStore()
	open := func(arm remoteTestArm) func(context.Context) (RemoteClient, error) {
		return func(context.Context) (RemoteClient, error) {
			if arm.fails == remoteFaultOpen {
				return nil, errors.New(remoteTestFaultMessage)
			}
			return &remoteTestClient{store: store, arm: arm}, nil
		}
	}
	return RemoteFixture{
		Raw:     open(raw),
		Adapter: open(adapter),
		Seam:    RemoteSeam{WireBytesObserved: true, OneProtocol: true, RoundTripsObserved: true},
	}
}

// remoteOneHandleClient answers every call with the same handle, which is the
// arrangement section 9 forbids: one set of counters written by every
// goroutine of the cell while the cell is being timed.
type remoteOneHandleClient struct{ conn RemoteConn }

func (c *remoteOneHandleClient) Conn() RemoteConn { return c.conn }

// Transport answers with one connection, because what this client is for is
// the handle rule rather than the seam figures.
func (c *remoteOneHandleClient) Transport() RemoteTransport {
	return RemoteTransport{Connections: 1}
}

func (c *remoteOneHandleClient) Close() error { return nil }

// remotePinBenchTime holds the framework's iteration count for the duration of
// a test, so that a test may run the shape end to end without waiting for a
// measurement.
//
// testing.Benchmark takes the count from the flag, and a test is the only
// place a benchmark of this repository is ever run without the runner, so this
// is where the count comes from. The previous value is restored, and no test
// here runs in parallel with another.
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

// TestRemoteCellsAreTheSweepTheDesignWritesOut holds the cell list to
// the sweep the design writes out for the remote adapter comparison.
//
// It is the one thing about this shape that must not drift, because the reason
// the shape exists is that two drivers' numbers compare only if the cells are
// the same cells.
func TestRemoteCellsAreTheSweepTheDesignWritesOut(t *testing.T) {
	topologies := []string{RemoteStandalone, RemoteCluster}
	cells := RemoteCells("d", topologies)

	ops := map[RemoteOp][]int{}
	vals := map[int]bool{}
	pars := map[int]bool{}
	tops := map[string]bool{}
	for _, c := range cells {
		ops[c.Op] = append(ops[c.Op], c.Keys)
		vals[c.ValueLen] = true
		pars[c.Parallel] = true
		tops[c.Topology] = true
		if c.Driver != "d" {
			t.Errorf("a cell of driver d is named for driver %s", c.Driver)
		}
		if err := c.Check(); err != nil {
			t.Errorf("cell %s: %v", c.Name(), err)
		}
	}
	for _, op := range []RemoteOp{RemoteHit, RemoteMiss, RemoteWrite, RemoteBatch, RemotePipeline} {
		if len(ops[op]) == 0 {
			t.Errorf("the sweep has no %s cell", op)
		}
	}
	sizes := map[int]bool{}
	for _, n := range ops[RemoteBatch] {
		sizes[n] = true
	}
	for _, want := range RemoteBatchSizes() {
		if !sizes[want] {
			t.Errorf("the sweep has no batch of %d keys", want)
		}
	}
	if len(sizes) != len(RemoteBatchSizes()) {
		t.Errorf("the sweep batches at %d sizes and the shape names %d", len(sizes), len(RemoteBatchSizes()))
	}
	for _, want := range RemoteValueLens() {
		if !vals[want] {
			t.Errorf("the sweep has no cell at %d byte values", want)
		}
	}
	for _, want := range RemoteParallelism() {
		if !pars[want] {
			t.Errorf("the sweep has no cell at %d goroutines", want)
		}
	}
	for _, want := range topologies {
		if !tops[want] {
			t.Errorf("the sweep has no cell on the %s topology", want)
		}
	}
	// The topology axis is the one a reader of the plan's review is owed: the
	// design's sweep runs a standalone server and a cluster, and a
	// shape that dropped the axis would compare a driver's standalone numbers
	// with another driver's cluster numbers and call the difference an
	// adapter's cost.
	single := RemoteCells("d", []string{RemoteStandalone})
	if len(cells) != 2*len(single) {
		t.Errorf("the sweep over two topologies has %d cells and over one has %d", len(cells), len(single))
	}
	// The three single-key operations, a cell for each batch size, and the
	// pipelined run.
	operations := 3 + len(RemoteBatchSizes()) + 1
	if want := len(topologies) * operations * len(RemoteValueLens()) * len(RemoteParallelism()); len(cells) != want {
		t.Errorf("the sweep has %d cells and the axes multiply to %d", len(cells), want)
	}
}

// TestRemoteCellNamesAreUniqueAndCarryEveryAxis is what makes a row
// attributable: two cells with one name are two measurements a reader cannot
// tell apart, and an axis missing from the name is a difference between rows
// that nothing in the row explains.
func TestRemoteCellNamesAreUniqueAndCarryEveryAxis(t *testing.T) {
	seen := map[string]bool{}
	for _, c := range RemoteCells("d", []string{RemoteStandalone, RemoteCluster}) {
		name := c.Name()
		if seen[name] {
			t.Errorf("two cells are named %s", name)
		}
		seen[name] = true
		for _, part := range []string{
			"driver=" + c.Driver,
			"topology=" + c.Topology,
			"op=" + string(c.Op),
		} {
			if !strings.Contains(name, part) {
				t.Errorf("cell %s does not carry %s", name, part)
			}
		}
		if !strings.Contains(name, "/keys=") || !strings.Contains(name, "/val=") || !strings.Contains(name, "/p=") {
			t.Errorf("cell %s does not carry its keys, value size and goroutine count", name)
		}
	}
}

// TestRemoteParamsCheckRefusesWhatTheShapeCannotRun drives the check with each
// thing it exists to refuse.
//
// The goroutine count is the one that matters at run time. The parallel loop
// starts one goroutine per processor times the parallelism it is given, so a
// count that is not a multiple of the processor cap cannot be reached, and a
// cell that asked for one would run a different number of goroutines from the
// number in its name.
func TestRemoteParamsCheckRefusesWhatTheShapeCannotRun(t *testing.T) {
	ok := RemoteParams{Driver: "d", Topology: RemoteStandalone, Op: RemoteHit, Keys: 1, ValueLen: 64, Parallel: 1}
	if err := ok.Check(); err != nil {
		t.Fatalf("a cell of the sweep was refused: %v", err)
	}
	cases := []struct {
		name   string
		mutate func(p *RemoteParams)
		want   string
	}{
		{"no driver", func(p *RemoteParams) { p.Driver = "" }, "driver"},
		{"no topology", func(p *RemoteParams) { p.Topology = "" }, "topology"},
		{"an operation the shape has no cell for", func(p *RemoteParams) { p.Op = "scan" }, "not an operation"},
		{"a single read over several keys", func(p *RemoteParams) { p.Keys = 4 }, "covers one"},
		{"a batch of one", func(p *RemoteParams) { p.Op, p.Keys = RemoteBatch, 1 }, "between two"},
		{"a batch larger than the population", func(p *RemoteParams) { p.Op, p.Keys = RemoteBatch, RemoteKeys+1 }, "between two"},
		{"no goroutines", func(p *RemoteParams) { p.Parallel = 0 }, "runs 0 goroutines"},
		{"goroutines the parallel loop cannot start", func(p *RemoteParams) { p.Parallel = MaxProcs + 1 }, "not a multiple"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := ok
			c.mutate(&p)
			err := p.Check()
			if err == nil {
				t.Fatalf("%s was accepted", c.name)
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Errorf("the refusal of %s says %q, which does not mention %q", c.name, err, c.want)
			}
		})
	}
}

// TestRemoteCountsNameWhatWasNotCounted holds the rule that a zero is an arm
// that did not count rather than an arm that used no connection.
func TestRemoteCountsNameWhatWasNotCounted(t *testing.T) {
	full := RemoteCounts{Requests: 1, RoundTrips: 1, WireBytes: 1, Connections: 1}
	if got := full.Uncounted(); len(got) != 0 {
		t.Errorf("every figure was counted and %v was reported uncounted", got)
	}
	cases := []struct {
		name  string
		blank func(c *RemoteCounts)
		want  string
	}{
		{"requests", func(c *RemoteCounts) { c.Requests = 0 }, "requests"},
		{"round trips", func(c *RemoteCounts) { c.RoundTrips = 0 }, "round trips"},
		{"wire bytes", func(c *RemoteCounts) { c.WireBytes = 0 }, "wire bytes"},
		{"connections", func(c *RemoteCounts) { c.Connections = 0 }, "connections"},
	}
	for _, c := range cases {
		got := full
		c.blank(&got)
		names := got.Uncounted()
		if len(names) != 1 || names[0] != c.want {
			t.Errorf("with no %s counted the figures reported uncounted are %v", c.name, names)
		}
	}
	sum := RemoteCounts{Requests: 1, RoundTrips: 2, WireBytes: 3, Connections: 4}.
		Add(RemoteCounts{Requests: 10, RoundTrips: 20, WireBytes: 30, Connections: 40})
	if (sum != RemoteCounts{Requests: 11, RoundTrips: 22, WireBytes: 33, Connections: 44}) {
		t.Errorf("summing two goroutines' counts gave %+v", sum)
	}
}

// TestRemoteWitnessFindsEveryWayTwoSamplesCanDiffer drives the comparison the
// equivalent-semantics rule of section 9 rests on.
func TestRemoteWitnessFindsEveryWayTwoSamplesCanDiffer(t *testing.T) {
	base := RemoteWitness{{Key: "a", Found: true, Bytes: 64}, {Key: "b", Found: false}}
	if err := base.Disagreement(RemoteWitness{{Key: "a", Found: true, Bytes: 64}, {Key: "b", Found: false}}); err != nil {
		t.Errorf("two identical samples disagreed: %v", err)
	}
	cases := []struct {
		name  string
		other RemoteWitness
		want  string
	}{
		{"a shorter sample", base[:1], "steps"},
		{"a key that was found on one side", RemoteWitness{{Key: "a", Found: true, Bytes: 64}, {Key: "b", Found: true}}, "found=false"},
		{"a value of a different length", RemoteWitness{{Key: "a", Found: true, Bytes: 65}, {Key: "b", Found: false}}, "65 bytes"},
	}
	for _, c := range cases {
		err := base.Disagreement(c.other)
		if err == nil {
			t.Errorf("%s was not reported", c.name)
			continue
		}
		if !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s was reported as %q, which does not mention %q", c.name, err, c.want)
		}
	}
}

// TestRemoteWorkRefusesAnArmThatDidOtherWork holds each half of the rule that
// makes two arms comparable, including the one the plan's review asked for:
// an arm against which three of the four seam figures are structurally zero
// has not counted at the seam, and the shape says so rather than printing
// zeroes.
func TestRemoteWorkRefusesAnArmThatDidOtherWork(t *testing.T) {
	p := RemoteParams{Driver: "d", Topology: RemoteStandalone, Op: RemoteHit, Keys: 1, ValueLen: 64, Parallel: 1}
	full := RemoteCounts{Requests: 10, RoundTrips: 10, WireBytes: 1000, Connections: 1}
	ok := RemoteArmResult{Ops: 10, Found: 10, Bytes: 640, Counts: full}
	if err := ok.Work(p, RemoteSeam{}); err != nil {
		t.Fatalf("an arm that did the cell's work was refused: %v", err)
	}

	// A cell whose backend is in this process counts none of the four, and is
	// asked for none of them: the same arm with every seam figure at zero is
	// accepted once the seam says there is no wire, and refused otherwise.
	noWire := RemoteArmResult{Ops: 10, Found: 10, Bytes: 640}
	if err := noWire.Work(p, RemoteSeam{NoWire: true}); err != nil {
		t.Errorf("an embedded arm was asked for a figure it has no seam to count: %v", err)
	}
	if err := noWire.Work(p, RemoteSeam{}); err == nil {
		t.Error("an arm over a wire was accepted having counted nothing at the seam")
	}
	cases := []struct {
		name string
		arm  RemoteArmResult
		want string
	}{
		{"no operations", RemoteArmResult{Counts: full}, "no operations"},
		{"fewer bytes than the cell moves", RemoteArmResult{Ops: 10, Found: 10, Bytes: 320, Counts: full}, "bytes an operation"},
		{"fewer keys than the cell finds", RemoteArmResult{Ops: 10, Found: 5, Bytes: 640, Counts: full}, "keys over"},
		{
			"a seam that counted nothing",
			RemoteArmResult{Ops: 10, Found: 10, Bytes: 640, Counts: RemoteCounts{Requests: 10, RoundTrips: 10, Connections: 1}},
			"wire bytes",
		},
	}
	for _, c := range cases {
		err := c.arm.Work(p, RemoteSeam{})
		if err == nil {
			t.Errorf("%s was accepted", c.name)
			continue
		}
		if !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s was refused with %q, which does not mention %q", c.name, err, c.want)
		}
	}
}

// TestRemoteOverheadIsComputedFromTheTwoArms decides the arithmetic the shape
// reports, on figures chosen so that each answer can be read off by hand.
//
// The throughput loss is the one worth stating twice: it is the time added as
// a share of the adapter's own time per operation, because throughput is the
// reciprocal of that time, and the same figure taken against the raw client's
// time would report more than the whole of a throughput that was halved.
func TestRemoteOverheadIsComputedFromTheTwoArms(t *testing.T) {
	o := RemoteOverhead{
		Params: RemoteParams{Driver: "d", Topology: RemoteStandalone, Op: RemoteHit, Keys: 1, ValueLen: 64, Parallel: 1},
		Raw: RemoteArmResult{
			Ops: 1000, Elapsed: 800 * time.Microsecond, Allocs: 1000,
			Counts: RemoteCounts{Requests: 1000, RoundTrips: 1000, WireBytes: 1, Connections: 1},
		},
		Adapter: RemoteArmResult{
			Ops: 1000, Elapsed: 1000 * time.Microsecond, Allocs: 3000,
			Counts: RemoteCounts{Requests: 1000, RoundTrips: 2000, WireBytes: 1, Connections: 1},
		},
	}
	if !o.Complete() {
		t.Fatal("both arms ran and the overhead reports itself incomplete")
	}
	checks := []struct {
		name string
		got  float64
		want float64
	}{
		{"the nanoseconds added", o.Nanoseconds(), 200},
		{"the share of throughput lost", o.ThroughputLoss(), 20},
		{"the allocations added", o.Allocs(), 2},
		{"the round trips added", o.RoundTrips(), 1},
		{"the nanoseconds against the target", o.NanosecondsAgainstBudget(), 0},
		{"the throughput against the target", o.ThroughputAgainstBudget(), 15},
		{"the allocations against the target", o.AllocsAgainstBudget(), 1},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("%s is %v and the arithmetic says %v", c.name, c.got, c.want)
		}
	}
	half := RemoteOverhead{Params: o.Params, Raw: o.Raw}
	if half.Complete() {
		t.Error("an overhead with one arm reports itself complete")
	}
	if half.Nanoseconds() != -o.Raw.NsPerOp() || half.ThroughputLoss() != 0 {
		t.Error("an overhead with one arm invents a figure rather than answering zero")
	}
}

// remoteIncomparableConn is a handle of a type a map cannot hold, which is the
// case [remoteHandlesAreOwn] says it cannot decide.
//
// It exists because that branch is otherwise a line no run reaches: every
// handle in this file is a pointer, and a check that tried to hold a value
// like this one in a map would end the run rather than report anything. The
// slice is what makes the type one a map cannot hold, and the handle answers
// for its length, so that the field is read rather than only declared.
type remoteIncomparableConn struct{ requests []int }

func (remoteIncomparableConn) Get(context.Context, string) (int, bool, error) { return 0, false, nil }

func (remoteIncomparableConn) Set(context.Context, string, []byte) error { return nil }

func (remoteIncomparableConn) GetMany(context.Context, []string) (int, int, error) { return 0, 0, nil }

func (remoteIncomparableConn) Pipeline(context.Context, []string) (int, int, error) { return 0, 0, nil }

func (c remoteIncomparableConn) Counts() RemoteCounts {
	return RemoteCounts{Requests: uint64(len(c.requests))}
}

// TestRemoteHandlesAreOwnDecidesWhatItCanAndSaysSoOtherwise drives the half of
// section 9's rule about a shared counter that a program can decide.
//
// The preparation's handle is in the check for the reason the arm's own figures
// need it: an arm that samples and populates with the handle a goroutine then
// counts into reports the preparation's requests inside the timed region's
// figures. The last case is the one the check cannot decide, and what is
// asserted there is that it says nothing rather than that it ends the run.
func TestRemoteHandlesAreOwnDecidesWhatItCanAndSaysSoOtherwise(t *testing.T) {
	client := &remoteTestClient{store: newRemoteTestStore()}
	control := client.Conn()
	first, second := client.Conn(), client.Conn()
	for _, c := range []struct {
		name    string
		control RemoteConn
		conns   []RemoteConn
		want    string
	}{
		{
			name:    "a handle of its own for each goroutine and the preparation",
			control: control, conns: []RemoteConn{first, second},
		},
		{
			name:    "one handle for two goroutines",
			control: control, conns: []RemoteConn{first, first},
			want: "gave goroutine 0 and goroutine 1 the same handle",
		},
		{
			name:    "the preparation's handle given to a goroutine",
			control: control, conns: []RemoteConn{control, second},
			want: "gave the preparation and goroutine 0 the same handle",
		},
		{
			name:    "handles of a type that cannot be compared",
			control: remoteIncomparableConn{}, conns: []RemoteConn{remoteIncomparableConn{}, remoteIncomparableConn{}},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := remoteHandlesAreOwn(c.control, c.conns)
			if c.want == "" {
				if err != nil {
					t.Fatalf("%s was refused: %v", c.name, err)
				}
				return
			}
			if err == nil {
				t.Fatalf("%s was accepted, and the four figures are counted for one goroutine at a time or for none", c.name)
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Errorf("%s was refused as %q, which does not mention %q", c.name, err, c.want)
			}
		})
	}
}

// TestRemoteCellsNeedTheProcessorsTheirWidthIsNamedFor drives the decision a
// cell makes about the machine it is on.
//
// It is taken as a function of the processor count rather than asserted by
// running a cell, because a machine either has the processors or does not and
// a test on one of them can drive only one side of it. This machine is the
// side that runs the cells; the other side is the one that would produce a row
// named for a width it did not run, and it is decided here.
func TestRemoteCellsNeedTheProcessorsTheirWidthIsNamedFor(t *testing.T) {
	one := RemoteParams{Driver: "d", Topology: RemoteStandalone, Op: RemoteHit, Keys: 1, ValueLen: 64, Parallel: 1}
	wide := one
	wide.Parallel = 2 * MaxProcs
	for _, c := range []struct {
		name string
		p    RemoteParams
		cpus int
		want bool
	}{
		{"a cell of one goroutine on a single processor", one, 1, false},
		{"a parallel cell on fewer processors than a benchmark may take", wide, MaxProcs - 1, true},
		{"a parallel cell on exactly that many", wide, MaxProcs, false},
		{"a parallel cell on more of them", wide, 4 * MaxProcs, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := remoteNeedsMoreProcessors(c.p, c.cpus); got != c.want {
				t.Errorf("a cell of %d goroutines on %d processors needs more processors: %t, and it does: %t",
					c.p.Parallel, c.cpus, got, c.want)
			}
		})
	}
}

// TestRunRemoteCellRunsBothArmsInOneCall is the shape run end to end, which is
// the claim that it computes an overhead and all four seam figures before any
// network client exists.
//
// It runs at a pinned iteration count, so it is a check of the plumbing and
// not a measurement: the timings it produces are whatever a handful of
// iterations on a map behind a mutex produce.
func TestRunRemoteCellRunsBothArmsInOneCall(t *testing.T) {
	remotePinBenchTime(t, "50x")
	p := RemoteParams{Driver: "d", Topology: RemoteStandalone, Op: RemoteBatch, Keys: 10, ValueLen: 64, Parallel: 1}
	var ov RemoteOverhead
	testing.Benchmark(func(b *testing.B) { ov = RunRemoteCell(b, p, remoteTestFixture()) })

	if !ov.Complete() {
		t.Fatal("the cell produced no comparison: ", ov.Refused)
	}
	if err := ov.SameWork(); err != nil {
		t.Errorf("the two arms of a stand-in that answers identically are not comparable: %v", err)
	}
	for _, arm := range []struct {
		name string
		res  RemoteArmResult
	}{{RemoteRawArm, ov.Raw}, {RemoteAdapterArm, ov.Adapter}} {
		if got := arm.res.Counts.Uncounted(); len(got) != 0 {
			t.Errorf("the %s arm counted no %v at the seam", arm.name, got)
		}
		if arm.res.Ops < 50 {
			t.Errorf("the %s arm performed %d operations of the 50 the count pinned", arm.name, arm.res.Ops)
		}
		if len(arm.res.Before) == 0 || len(arm.res.After) == 0 {
			t.Errorf("the %s arm took no sample either side of its timed region", arm.name)
		}
		// One for the goroutine the cell runs and one the preparation
		// populated and sampled through, which is what this stand-in calls a
		// connection and what its client reports having handed out.
		if arm.res.Counts.Connections != 2 {
			t.Errorf("the %s arm used %d connections for one goroutine and its preparation", arm.name, arm.res.Counts.Connections)
		}
	}
	if ov.Raw.RequestsPerOp() != 1 {
		t.Errorf("a batch is one request and the raw arm sent %v of them", ov.Raw.RequestsPerOp())
	}
	if ov.Raw.WireBytesPerOp() <= 0 || ov.Raw.ValueBytesPerOp() != float64(p.PayloadPerOp()) {
		t.Errorf("the raw arm reports %v wire bytes and %v value bytes an operation",
			ov.Raw.WireBytesPerOp(), ov.Raw.ValueBytesPerOp())
	}
}

// TestRunRemoteCellRefusesTheCellsItCannotCompare drives every refusal the
// shape makes, each with the fabricated arm that makes it.
//
// A gate that has only ever been run against inputs it passes on is
// indistinguishable from a gate wired to nothing, so each is driven from the
// failing side, through the same entry point a benchmark calls, and the reason
// the cell recorded is read rather than the fact that it stopped. The reason
// is what separates these: to a test that asked only whether the cell produced
// a comparison every case below looks the same, and a cell that stopped for a
// reason other than the one the fabrication makes would leave the gate the
// case exists for proving nothing.
func TestRunRemoteCellRefusesTheCellsItCannotCompare(t *testing.T) {
	remotePinBenchTime(t, "50x")
	hit := RemoteParams{Driver: "d", Topology: RemoteStandalone, Op: RemoteHit, Keys: 1, ValueLen: 64, Parallel: 1}
	shared := newRemoteTestStore()
	cases := []struct {
		name string
		// cell is the cell to run, and the hit cell when it is left out.
		cell    RemoteParams
		fixture RemoteFixture
		// by is where the refusal has to come from, which is what ties a case
		// to one gate rather than to any of them. Several of these are caught
		// in more than one place, and a case satisfied by a refusal from
		// somewhere else would leave the gate it exists for unexercised. It is
		// empty for the refusals the cell makes before either arm is opened,
		// which name no arm.
		by string
		// unwanted is what the refusal must not say, for a case whose gate
		// answers with the same words as another one. The fabricated backend
		// answers every fault with one message, so a case that asked only for
		// that message would be satisfied by a refusal from the step before
		// the one it is for.
		unwanted string
		// rawRecorded is whether the cell accepted the raw arm before it
		// refused, which is the other half of the rule that an arm the cell
		// did not accept is left at its zero value: a case that asserted only
		// the zero values would be passed by a cell that recorded nothing at
		// all.
		rawRecorded bool
		want        string
	}{
		{
			// The parameters name no driver, which the cell refuses before it
			// opens anything. The reason has to reach the caller even so, and
			// a fatal call here would end the goroutine before the caller
			// could be given it.
			name:    "a cell whose parameters the shape cannot run",
			cell:    RemoteParams{Topology: RemoteStandalone, Op: RemoteHit, Keys: 1, ValueLen: 64, Parallel: 1},
			fixture: remoteTestFixture(),
			want:    "names the driver and the topology",
		},
		{
			// One arm is not a comparison, and a cell that timed it would be
			// reporting an overhead over nothing.
			name:    "a fixture that carries one arm",
			fixture: RemoteFixture{Raw: remoteTestFixture().Raw},
			want:    "the shape needs both arms",
		},
		{
			// The backend refused the connection, which is the first thing
			// that goes wrong against a real one and the one refusal a
			// fabricated answer cannot reach.
			name:    "an arm whose client could not be opened",
			fixture: remoteTestFixtureOf(remoteTestArm{fails: remoteFaultOpen}, remoteTestArm{}),
			by:      "the " + RemoteRawArm + " arm: ",
			want:    "opening the arm",
		},
		{
			// The population failed, so the cell would have measured reads
			// against a store that holds nothing.
			name:    "an arm that could not populate its keyspace",
			fixture: remoteTestFixtureOf(remoteTestArm{fails: remoteFaultPopulate}, remoteTestArm{}),
			by:      "the " + RemoteRawArm + " arm: ",
			want:    "populating through the arm",
		},
		{
			// The sample section 9 asks for could not be taken, so there is
			// nothing to verify the timed region against.
			name:    "an arm that could not be sampled before its timed region",
			fixture: remoteTestFixtureOf(remoteTestArm{fails: remoteFaultSample}, remoteTestArm{}),
			by:      "the " + RemoteRawArm + " arm: ",
			want:    "sampling the arm before the timed region",
		},
		{
			// The second half of the same rule: the arm answered the first
			// sample and could not answer the second.
			name:    "an arm that could not be sampled after its timed region",
			fixture: remoteTestFixtureOf(remoteTestArm{fails: remoteFaultResample}, remoteTestArm{}),
			by:      "the " + RemoteRawArm + " arm: ",
			want:    "sampling the arm after the timed region",
		},
		{
			// The operations that open the arm's connections failed, which is
			// before the timed region and is the step that makes a lazily
			// dialling client dial where the cell can see it.
			name:    "an arm that could not answer the operations that open its connections",
			fixture: remoteTestFixtureOf(remoteTestArm{fails: remoteFaultWarm}, remoteTestArm{}),
			by:      "the " + RemoteRawArm + " arm: ",
			want:    "opening the arm's connections before its timed region",
		},
		{
			// The operation the cell measures failed while it was being
			// measured, which is a timing of a failure rather than of the
			// work. The arm answers the rounds before it, so this is the loop
			// and not the step above.
			name:     "an arm whose operation failed inside its timed region",
			fixture:  remoteTestFixtureOf(remoteTestArm{fails: remoteFaultLoop}, remoteTestArm{}),
			by:       "the " + RemoteRawArm + " arm: ",
			want:     remoteTestFaultMessage,
			unwanted: "opening the arm's connections",
		},
		{
			// The arm moved a different number of bytes from the one the cell
			// says it moves, which each arm is held to on its own.
			name:        "an arm that answered with values of another length",
			fixture:     remoteTestFixtureOf(remoteTestArm{}, remoteTestArm{extra: 1}),
			by:          "the " + RemoteAdapterArm + " arm: ",
			rawRecorded: true,
			want:        "bytes an operation",
		},
		{
			// The two arms did the cell's work and saw different stores while
			// doing it, which only the comparison between them can see. It is
			// the equivalent-semantics rule of section 9, and nothing else
			// in this shape can refuse it.
			name:        "two arms that saw different stores",
			fixture:     remoteTestFixtureOf(remoteTestArm{}, remoteTestArm{findsEverything: true}),
			by:          "the two arms are not comparable: ",
			rawRecorded: true,
			want:        "the arms saw different stores before their timed regions",
		},
		{
			// The store the arm was reading changed under it while it was
			// being timed, which is the other half of the verified-sample rule
			// and is per arm rather than between arms.
			name:    "an arm whose store changed under it",
			fixture: remoteTestFixtureOf(remoteTestArm{forgetsAfterSampling: true}, remoteTestArm{}),
			by:      "the " + RemoteRawArm + " arm: ",
			want:    "answered differently after its timed region",
		},
		{
			// One handle for the whole arm, which is the shared counter on a
			// measured path that section 9 forbids.
			name: "an arm that gave every goroutine one handle",
			fixture: RemoteFixture{
				Raw: func(context.Context) (RemoteClient, error) {
					return &remoteOneHandleClient{conn: (&remoteTestClient{store: shared}).Conn()}, nil
				},
				Adapter: func(context.Context) (RemoteClient, error) {
					return &remoteTestClient{store: shared}, nil
				},
			},
			by:   "the " + RemoteRawArm + " arm: ",
			want: "the same handle",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cell := c.cell
			if cell.Driver == "" && cell.Topology == "" {
				cell = hit
			}
			var ov RemoteOverhead
			testing.Benchmark(func(b *testing.B) { ov = RunRemoteCell(b, cell, c.fixture) })
			if ov.Complete() {
				t.Fatalf("%s produced a comparison", c.name)
			}
			if ov.Refused == nil {
				t.Fatalf("%s was refused without a reason, which is a refusal nothing outside the benchmark can read", c.name)
			}
			if !strings.Contains(ov.Refused.Error(), c.want) {
				t.Errorf("%s was refused as %q, which does not mention %q", c.name, ov.Refused, c.want)
			}
			if c.unwanted != "" && strings.Contains(ov.Refused.Error(), c.unwanted) {
				t.Errorf("%s was refused as %q, which is the gate before the one this case is for", c.name, ov.Refused)
			}
			if !strings.HasPrefix(ov.Refused.Error(), c.by) {
				t.Errorf("%s was refused as %q, and the gate this case is for refuses with %q",
					c.name, ov.Refused, c.by)
			}
			// The arms the cell did not accept, which is the adapter arm in
			// every case here and the raw arm in all but the two the adapter
			// side refused.
			if !reflect.DeepEqual(ov.Adapter, RemoteArmResult{}) {
				t.Errorf("%s left the %s arm recorded, and an arm the cell did not accept is left at its zero value",
					c.name, RemoteAdapterArm)
			}
			rawIsZero := reflect.DeepEqual(ov.Raw, RemoteArmResult{})
			if c.rawRecorded && rawIsZero {
				t.Errorf("%s left the %s arm at its zero value, and the cell accepted that arm", c.name, RemoteRawArm)
			}
			if !c.rawRecorded && !rawIsZero {
				t.Errorf("%s left the %s arm recorded, and an arm the cell did not accept is left at its zero value",
					c.name, RemoteRawArm)
			}
		})
	}
}

// TestARefusedRawArmIsNotFollowedByTheAdapterArm holds the rule that the
// second arm is not run once the first has been refused.
//
// An adapter arm timed after a raw arm that never opened is a row with one
// half of a comparison in it, and its own equivalence gate would report the
// missing arm rather than what went wrong first, which is the reason a reader
// needs. The fixture counts the opens rather than reading the refusal, because
// what the rule is about is the arm running at all.
func TestARefusedRawArmIsNotFollowedByTheAdapterArm(t *testing.T) {
	remotePinBenchTime(t, "50x")
	p := RemoteParams{Driver: "d", Topology: RemoteStandalone, Op: RemoteHit, Keys: 1, ValueLen: 64, Parallel: 1}
	store := newRemoteTestStore()
	opened := 0
	f := RemoteFixture{
		Raw: func(context.Context) (RemoteClient, error) {
			return nil, errors.New(remoteTestFaultMessage)
		},
		Adapter: func(context.Context) (RemoteClient, error) {
			opened++
			return &remoteTestClient{store: store}, nil
		},
	}
	var ov RemoteOverhead
	testing.Benchmark(func(b *testing.B) { ov = RunRemoteCell(b, p, f) })
	if ov.Refused == nil {
		t.Fatal("a cell whose raw arm could not be opened was not refused")
	}
	if !strings.Contains(ov.Refused.Error(), "opening the arm") {
		t.Errorf("the cell was refused as %q, which does not mention the arm that could not be opened", ov.Refused)
	}
	if opened != 0 {
		t.Errorf("the %s arm was refused and the %s arm was opened %d times, which is a timing against no comparison",
			RemoteRawArm, RemoteAdapterArm, opened)
	}
}

// TestRunRemoteParallelCarriesOutAnOperationThatFailed drives the parallel
// loop's half of the rule that a refusal reaches the caller.
//
// The framework's failure methods may not be called from a goroutine it did
// not start and a panic there would end the process, so an operation that
// failed inside the parallel loop has to travel out through the merge. A test
// can only see that it did by giving the loop a step that always fails, which
// no fixture can arrange from outside.
func TestRunRemoteParallelCarriesOutAnOperationThatFailed(t *testing.T) {
	if runtime.NumCPU() < MaxProcs {
		t.Skipf("a parallel cell runs on %d processors and this machine has %d", MaxProcs, runtime.NumCPU())
	}
	remotePinBenchTime(t, "50x")
	p := RemoteParams{Driver: "d", Topology: RemoteStandalone, Op: RemoteHit, Keys: 1, ValueLen: 64, Parallel: MaxProcs}
	client := &remoteTestClient{store: newRemoteTestStore()}
	conns := make([]RemoteConn, p.Parallel)
	for i := range conns {
		conns[i] = client.Conn()
	}
	step := func(context.Context, RemoteConn, int) (int, int, error) {
		return 0, 0, errors.New(remoteTestFaultMessage)
	}
	var (
		res RemoteArmResult
		err error
	)
	testing.Benchmark(func(b *testing.B) {
		prev := runtime.GOMAXPROCS(MaxProcs)
		defer runtime.GOMAXPROCS(prev)
		err = runRemoteParallel(b, p, step, conns, make([]RemoteCounts, len(conns)), &res)
	})
	if err == nil {
		t.Fatal("a loop whose every operation failed was accepted, and the cell would report a timing of the failures")
	}
	if !strings.Contains(err.Error(), remoteTestFaultMessage) {
		t.Errorf("the loop was refused as %q, which does not carry what the operation answered", err)
	}
}

// TestSameWorkRefusesEveryWayTwoArmsCanHaveDoneDifferentWork drives the
// equivalence rule of section 9 on pairs assembled here rather than on
// pairs a cell produced.
//
// Three of its four clauses are also reachable through [RunRemoteCell] and the
// fourth is not: a cell's own per-arm gate ties each arm's second sample to
// its first, so no cell can produce two arms whose first samples agree and
// whose second samples do not. The clause is part of the rule a caller holds a
// pair to, and this is the only place it can be driven from the failing side.
func TestSameWorkRefusesEveryWayTwoArmsCanHaveDoneDifferentWork(t *testing.T) {
	p := RemoteParams{Driver: "d", Topology: RemoteStandalone, Op: RemoteHit, Keys: 1, ValueLen: 64, Parallel: 1}
	held := RemoteWitness{{Key: "a", Found: true, Bytes: p.ValueLen}, {Key: "b", Found: false}}
	gone := RemoteWitness{{Key: "a", Found: false}, {Key: "b", Found: false}}
	sound := func() RemoteArmResult { return remoteArmThatDidTheWork(p, remoteOpsThatDecideBytes, held) }
	for _, c := range []struct {
		name         string
		raw, adapter RemoteArmResult
		want         string
	}{
		{
			name: "two arms that did the cell's work and saw one store",
			raw:  sound(), adapter: sound(),
		},
		{
			name: "a raw arm that moved other bytes",
			raw:  remoteArmWith(sound(), func(r *RemoteArmResult) { r.Bytes++ }), adapter: sound(),
			want: "the raw arm: ",
		},
		{
			name: "an adapter arm that found other keys",
			raw:  sound(), adapter: remoteArmWith(sound(), func(r *RemoteArmResult) { r.Found++ }),
			want: "the adapter arm: ",
		},
		{
			name: "two arms whose first samples disagree",
			raw:  sound(), adapter: remoteArmThatDidTheWork(p, remoteOpsThatDecideBytes, gone),
			want: "the arms saw different stores before their timed regions",
		},
		{
			name: "two arms whose second samples disagree",
			raw:  sound(), adapter: remoteArmWith(sound(), func(r *RemoteArmResult) { r.After = gone }),
			want: "the arms left different stores after their timed regions",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := RemoteOverhead{Params: p, Raw: c.raw, Adapter: c.adapter}.SameWork()
			if c.want == "" {
				if err != nil {
					t.Fatalf("a comparable pair was refused: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("%s was accepted as a comparison", c.name)
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Errorf("%s was refused as %q, which does not mention %q", c.name, err, c.want)
			}
		})
	}
}

// remoteArmThatDidTheWork returns an arm result that did the cell's work and
// counted at the seam, which is what a test starts from when it fabricates one
// that did not.
// remoteOpsThatDecideBytes is how many operations a synthetic arm performs.
//
// It is above the allowance one connection's traffic is given, because below
// that the byte comparison declines to decide and a case asserting that a byte
// difference is refused would assert nothing. Every other figure these cases
// break is compared whatever the length, so the number costs them nothing.
const remoteOpsThatDecideBytes = remoteWireSlackPerConnection + 1

func remoteArmThatDidTheWork(p RemoteParams, ops int64, w RemoteWitness) RemoteArmResult {
	return RemoteArmResult{
		Ops:     ops,
		Found:   ops * int64(p.FoundPerOp()),
		Bytes:   ops * int64(p.PayloadPerOp()),
		Elapsed: time.Millisecond,
		Counts:  RemoteCounts{Requests: uint64(ops), RoundTrips: uint64(ops), WireBytes: uint64(ops), Connections: 1},
		Before:  w,
		After:   w,
	}
}

// remoteArmWith returns the arm result with one thing about it changed, which
// is how each case above breaks one clause and leaves the others whole.
func remoteArmWith(r RemoteArmResult, change func(*RemoteArmResult)) RemoteArmResult {
	change(&r)
	return r
}

// TestRunRemoteParallelRefusesALoopOfAnotherWidth drives the check that the
// parallel loop ran the goroutines the cell is named for.
//
// The framework decides how many goroutines it starts, so the failing side is
// reached by giving the loop fewer handles than the cell names rather than by
// making the framework misbehave: a goroutine with no handle of its own drains
// its loop and is not counted, which is exactly what a loop that started fewer
// goroutines looks like from here. A row whose goroutine count is not the one
// in its name is a measurement nobody can attribute, and the shape refuses it.
func TestRunRemoteParallelRefusesALoopOfAnotherWidth(t *testing.T) {
	if runtime.NumCPU() < MaxProcs {
		t.Skipf("a parallel cell runs on %d processors and this machine has %d", MaxProcs, runtime.NumCPU())
	}
	remotePinBenchTime(t, "50x")
	ctx := context.Background()
	p := RemoteParams{Driver: "d", Topology: RemoteStandalone, Op: RemoteHit, Keys: 1, ValueLen: 64, Parallel: 2 * MaxProcs}
	store := newRemoteTestStore()
	client := &remoteTestClient{store: store}
	keys, absent := remoteKeySet(), remoteAbsentKeys()
	values := Params{ValueLen: p.ValueLen}.Values()
	if err := remotePopulate(ctx, []RemoteConn{client.Conn()}, keys, values); err != nil {
		t.Fatal(err)
	}
	trace := NewTrace(Uniform, len(keys), remoteTraceLen)
	step := remoteStepper(p, keys, absent, values, remoteBatches(p, keys, trace), trace)

	for _, c := range []struct {
		name  string
		conns int
		want  string
	}{
		{"a handle for every goroutine", p.Parallel, ""},
		{"a handle for half of them", p.Parallel / 2, "the loop ran"},
	} {
		t.Run(c.name, func(t *testing.T) {
			conns := make([]RemoteConn, c.conns)
			for i := range conns {
				conns[i] = client.Conn()
			}
			var (
				res RemoteArmResult
				err error
			)
			testing.Benchmark(func(b *testing.B) {
				prev := runtime.GOMAXPROCS(MaxProcs)
				defer runtime.GOMAXPROCS(prev)
				err = runRemoteParallel(b, p, step, conns, make([]RemoteCounts, len(conns)), &res)
			})
			if c.want == "" {
				if err != nil {
					t.Fatalf("a loop given a handle for every goroutine was refused: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("a loop that ran fewer goroutines than the cell is named for was accepted")
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Errorf("the refusal says %q, which does not mention %q", err, c.want)
			}
		})
	}
}

// TestRunRemoteCellRunsTheGoroutinesItIsNamedFor runs a parallel cell, which
// is the half of the shape the single-goroutine cells do not reach: the
// processor pin, one connection per goroutine, and the counts merged once each
// goroutine has finished rather than shared on the path being measured.
func TestRunRemoteCellRunsTheGoroutinesItIsNamedFor(t *testing.T) {
	if runtime.NumCPU() < MaxProcs {
		t.Skipf("a parallel cell runs on %d processors and this machine has %d", MaxProcs, runtime.NumCPU())
	}
	remotePinBenchTime(t, "200x")
	p := RemoteParams{Driver: "d", Topology: RemoteStandalone, Op: RemoteHit, Keys: 1, ValueLen: 64, Parallel: 2 * MaxProcs}
	var ov RemoteOverhead
	testing.Benchmark(func(b *testing.B) { ov = RunRemoteCell(b, p, remoteTestFixture()) })
	if !ov.Complete() {
		t.Fatal("the parallel cell produced no comparison: ", ov.Refused)
	}
	if want := uint64(p.Parallel) + 1; ov.Raw.Counts.Connections != want {
		t.Errorf("the cell runs %d goroutines and prepares through one more, and the raw arm counted %d connections rather than %d",
			p.Parallel, ov.Raw.Counts.Connections, want)
	}
	if err := ov.SameWork(); err != nil {
		t.Errorf("the parallel arms are not comparable: %v", err)
	}
}

// TestTheRemoteStepperPerformsTheOperationItIsNamedFor holds each operation of
// the sweep to what its name says it does, counted at the seam of a stand-in
// whose answers are known.
//
// The pipelined step is the one with something to say: it issues one request
// per key and waits once, where the batch issues one request and waits once,
// and that difference is the whole reason both cells exist.
func TestTheRemoteStepperPerformsTheOperationItIsNamedFor(t *testing.T) {
	ctx := context.Background()
	store := newRemoteTestStore()
	keys, absent := remoteKeySet(), remoteAbsentKeys()
	values := Params{ValueLen: 64}.Values()
	conn := (&remoteTestClient{store: store}).Conn()
	if err := remotePopulate(ctx, []RemoteConn{conn}, keys, values); err != nil {
		t.Fatal(err)
	}
	base := RemoteParams{Driver: "d", Topology: RemoteStandalone, ValueLen: 64, Parallel: 1}
	cases := []struct {
		op         RemoteOp
		keys       int
		requests   uint64
		roundTrips uint64
	}{
		{RemoteHit, 1, 1, 1},
		{RemoteMiss, 1, 1, 1},
		{RemoteWrite, 1, 1, 1},
		{RemoteBatch, 10, 1, 1},
		{RemotePipeline, RemotePipelineDepth(), uint64(RemotePipelineDepth()), 1},
	}
	for _, c := range cases {
		t.Run(string(c.op)+"/keys="+strconv.Itoa(c.keys), func(t *testing.T) {
			p := base
			p.Op, p.Keys = c.op, c.keys
			trace := NewTrace(Uniform, len(keys), remoteTraceLen)
			step := remoteStepper(p, keys, absent, values, remoteBatches(p, keys, trace), trace)
			cell := (&remoteTestClient{store: store}).Conn()
			before := cell.Counts()
			found, bytes, err := step(ctx, cell, 0)
			if err != nil {
				t.Fatal(err)
			}
			if found != p.FoundPerOp() {
				t.Errorf("the %s step found %d keys and the cell finds %d", c.op, found, p.FoundPerOp())
			}
			if bytes != p.PayloadPerOp() {
				t.Errorf("the %s step moved %d bytes and the cell moves %d", c.op, bytes, p.PayloadPerOp())
			}
			after := cell.Counts()
			if got := after.Requests - before.Requests; got != c.requests {
				t.Errorf("the %s step sent %d requests and one of them sends %d", c.op, got, c.requests)
			}
			if got := after.RoundTrips - before.RoundTrips; got != c.roundTrips {
				t.Errorf("the %s step waited %d times and one of them waits %d", c.op, got, c.roundTrips)
			}
		})
	}
}

// TestTheRemoteBatchesAreDistinctKeys holds the rule that a batch of a hundred
// carries a hundred keys, because a backend given the same key twice may
// answer it once and the cell would then be measuring a shorter batch.
func TestTheRemoteBatchesAreDistinctKeys(t *testing.T) {
	keys := remoteKeySet()
	p := RemoteParams{Driver: "d", Topology: RemoteStandalone, Op: RemoteBatch, Keys: 100, ValueLen: 64, Parallel: 1}
	batches := remoteBatches(p, keys, NewTrace(Uniform, len(keys), remoteTraceLen))
	if len(batches) != remoteBatchRing {
		t.Fatalf("the ring holds %d batches and the shape builds %d", len(batches), remoteBatchRing)
	}
	for i, batch := range batches {
		if len(batch) != p.Keys {
			t.Fatalf("batch %d holds %d keys and the cell asks for %d", i, len(batch), p.Keys)
		}
		seen := map[string]bool{}
		for _, k := range batch {
			if seen[k] {
				t.Fatalf("batch %d asks for %s twice", i, k)
			}
			seen[k] = true
		}
	}
	single := RemoteParams{Driver: "d", Topology: RemoteStandalone, Op: RemoteHit, Keys: 1, ValueLen: 64, Parallel: 1}
	if got := remoteBatches(single, keys, NewTrace(Uniform, len(keys), remoteTraceLen)); got != nil {
		t.Errorf("a single read cell built %d batches", len(got))
	}
}

// TestTheRemoteWitnessReadsWhatIsThereAndWhatIsNot holds the sample to both
// halves of what it is for.
func TestTheRemoteWitnessReadsWhatIsThereAndWhatIsNot(t *testing.T) {
	ctx := context.Background()
	store := newRemoteTestStore()
	keys, absent := remoteKeySet(), remoteAbsentKeys()
	conn := (&remoteTestClient{store: store}).Conn()
	if err := remotePopulate(ctx, []RemoteConn{conn}, keys, Params{ValueLen: 64}.Values()); err != nil {
		t.Fatal(err)
	}
	w, err := remoteTakeWitness(ctx, conn, keys, absent)
	if err != nil {
		t.Fatal(err)
	}
	if len(w) != 2*RemoteWitnessKeys {
		t.Fatalf("the sample has %d steps and reads %d present and %d absent keys", len(w), RemoteWitnessKeys, RemoteWitnessKeys)
	}
	for i, step := range w {
		present := i < RemoteWitnessKeys
		if step.Found != present {
			t.Errorf("step %d read %s and found=%t", i, step.Key, step.Found)
		}
		if present && step.Bytes != 64 {
			t.Errorf("step %d read %s and got %d bytes", i, step.Key, step.Bytes)
		}
	}
}

// TestRemoteCellCountIsTheSweepItCounts holds the arithmetic a suite's
// registration states its cell count in to the sweep the shape actually
// builds, because a registration that counted the sweep wrongly would admit a
// suite on a projection of the wrong size.
func TestRemoteCellCountIsTheSweepItCounts(t *testing.T) {
	topologies := []string{RemoteStandalone, RemoteCluster}
	if got, want := RemoteCellCount(len(topologies), len(RemoteParallelism())), len(RemoteCells("d", topologies)); got != want {
		t.Errorf("the count says %d cells and the sweep builds %d", got, want)
	}
	one := RemoteCellCount(1, 1)
	serial := 0
	for _, c := range RemoteCells("d", topologies[:1]) {
		if c.Parallel == 1 {
			serial++
		}
	}
	if one != serial {
		t.Errorf("the count says %d cells at one goroutine count and the sweep builds %d on one goroutine", one, serial)
	}
	if got := RemoteCellCount(1, len(RemoteParallelism())-1); got != len(RemoteCells("d", topologies[:1]))-serial {
		t.Errorf("the count says %d parallel cells and the sweep builds %d", got, len(RemoteCells("d", topologies[:1]))-serial)
	}
}

// TestSameConversationRefusesEveryWayTwoArmsCanHaveHeldDifferentOnes drives
// the assertion section 8 asks every overhead cell for.
//
// Each case is one figure moved on one arm and everything else left alone, so
// that a case is satisfied by the clause it exists for rather than by any of
// them. The two that pass are the point of the assertion as much as the ones
// that fail: two arms whose iteration counts differ are compared as rates
// rather than as totals, and a byte figure the fixture says both arms computed
// from one model is a figure no comparison can be made from.
func TestSameConversationRefusesEveryWayTwoArmsCanHaveHeldDifferentOnes(t *testing.T) {
	p := RemoteParams{Driver: "d", Topology: RemoteStandalone, Op: RemoteHit, Keys: 1, ValueLen: 64, Parallel: 1}
	w := RemoteWitness{{Key: "a", Found: true, Bytes: p.ValueLen}}
	seen := RemoteSeam{WireBytesObserved: true, OneProtocol: true, RoundTripsObserved: true}
	// charged is the same pair of arms with neither of the two declarations a
	// fixture may make, which is what a driver counting at its own call sites
	// supplies and what the two accepted cases below are about.
	charged := RemoteSeam{}
	sound := func() RemoteArmResult { return remoteArmThatDidTheWork(p, remoteOpsThatDecideBytes, w) }
	// An arm that ran twice as many operations and did twice as much of
	// everything, which is what the framework's own iteration ramp produces
	// and what a comparison of totals would refuse.
	longer := func() RemoteArmResult {
		r := remoteArmThatDidTheWork(p, 20, w)
		r.Counts = RemoteCounts{Requests: 20, RoundTrips: 20, WireBytes: 20, Connections: 1}
		return r
	}
	for _, c := range []struct {
		name         string
		seam         RemoteSeam
		raw, adapter RemoteArmResult
		want         string
	}{
		{
			name: "two arms that held one conversation",
			seam: seen, raw: sound(), adapter: sound(),
		},
		{
			name: "an adapter arm that ran longer at the same rates",
			seam: seen, raw: sound(), adapter: longer(),
		},
		{
			name: "an adapter arm that waited twice for each operation",
			seam: seen, raw: sound(),
			adapter: remoteArmWith(sound(), func(r *RemoteArmResult) { r.Counts.RoundTrips *= 2 }),
			want:    "waited for the backend",
		},
		{
			name: "a raw arm that found a key on half of its operations",
			seam: seen,
			raw:  remoteArmWith(sound(), func(r *RemoteArmResult) { r.Found /= 2 }), adapter: sound(),
			want: "keys over",
		},
		{
			name: "an adapter arm that moved half the bytes of value",
			seam: seen, raw: sound(),
			adapter: remoteArmWith(sound(), func(r *RemoteArmResult) { r.Bytes /= 2 }),
			want:    "bytes of value over",
		},
		{
			name: "an adapter arm that put more bytes on one protocol",
			seam: seen, raw: sound(),
			adapter: remoteArmWith(sound(), func(r *RemoteArmResult) { r.Counts.WireBytes *= 3 }),
			want:    "bytes on the wire",
		},
		{
			name:    "the same bytes where both arms only modelled them",
			raw:     sound(),
			adapter: remoteArmWith(sound(), func(r *RemoteArmResult) { r.Counts.WireBytes *= 3 }),
		},
		{
			name: "the same round trips where both arms only charged them",
			seam: charged, raw: sound(),
			adapter: remoteArmWith(sound(), func(r *RemoteArmResult) { r.Counts.RoundTrips *= 2 }),
		},
		{
			name: "an adapter arm over a larger pool",
			seam: seen, raw: sound(),
			adapter: remoteArmWith(sound(), func(r *RemoteArmResult) { r.Counts.Connections = 8 }),
			want:    "connections",
		},
		{
			name: "an arm that performed no operation at all",
			seam: seen, raw: sound(),
			adapter: remoteArmWith(sound(), func(r *RemoteArmResult) { r.Ops = 0 }),
			want:    "waited for the backend",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := RemoteOverhead{Params: p, Raw: c.raw, Adapter: c.adapter, Seam: c.seam}.SameConversation()
			if c.want == "" {
				if err != nil {
					t.Fatalf("a pair that held one conversation was refused: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("%s was accepted as one conversation", c.name)
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Errorf("%s was refused as %q, which does not mention %q", c.name, err, c.want)
			}
		})
	}
}

// TestSameConversationComparesRatesExactly holds the comparison to arithmetic
// rather than to a rounding.
//
// The figures are chosen so that the two arms' per-operation rates are the same
// rational number and are not representable as one: three waits for every seven
// operations, counted over two iteration counts the framework could plausibly
// give two arms. A comparison made by dividing would answer whatever the two
// divisions rounded to, which is a gate whose failures nobody can read.
func TestSameConversationComparesRatesExactly(t *testing.T) {
	p := RemoteParams{Driver: "d", Topology: RemoteStandalone, Op: RemoteMiss, Keys: 1, ValueLen: 64, Parallel: 1}
	arm := func(ops int64) RemoteArmResult {
		return RemoteArmResult{
			Ops:     ops,
			Bytes:   ops * int64(p.PayloadPerOp()),
			Found:   ops * int64(p.FoundPerOp()),
			Elapsed: time.Millisecond,
			Counts:  RemoteCounts{Requests: uint64(ops), RoundTrips: uint64(ops) * 3 / 7, WireBytes: uint64(ops), Connections: 1},
		}
	}
	raw, adapter := arm(7*3001), arm(7*4999)
	// The round trips are the figure with the awkward rate, so the seam has to
	// say the arms learned them or there is nothing being compared here.
	learned := RemoteSeam{RoundTripsObserved: true}
	if err := (RemoteOverhead{Params: p, Raw: raw, Adapter: adapter, Seam: learned}).SameConversation(); err != nil {
		t.Errorf("two arms waiting three times for every seven operations disagreed: %v", err)
	}
	adapter.Counts.RoundTrips++
	if err := (RemoteOverhead{Params: p, Raw: raw, Adapter: adapter, Seam: learned}).SameConversation(); err == nil {
		t.Error("an adapter arm that waited one further time over thirty-five thousand operations was accepted")
	}
}

// TestRunRemoteCellRefusesArmsThatHeldDifferentConversations drives the
// assertion from the failing side through the entry point a benchmark calls.
//
// This is section 8's green clause as a test rather than as a procedure: a
// cell whose two arms are configured to talk to the backend differently fails
// rather than reports, and the reason it recorded names the figure that
// diverged. The last case is the other half of the same rule, which is that a
// figure neither arm observed is not one the cell may refuse a pair over.
func TestRunRemoteCellRefusesArmsThatHeldDifferentConversations(t *testing.T) {
	remotePinBenchTime(t, "50x")
	p := RemoteParams{Driver: "d", Topology: RemoteStandalone, Op: RemoteHit, Keys: 1, ValueLen: 64, Parallel: 1}
	for _, c := range []struct {
		name         string
		raw, adapter remoteTestArm
		// modelled makes the fixture declare that neither of the two figures a
		// seam may claim was learned, which is the fixture a driver charging
		// both at its own call sites supplies.
		modelled bool
		want     string
	}{
		{
			name:    "an adapter arm that waits again for every operation",
			adapter: remoteTestArm{extraRoundTrips: 1},
			want:    "waited for the backend",
		},
		{
			name: "a raw arm whose pool is larger than the adapter's",
			raw:  remoteTestArm{extraConnections: 4},
			want: "connections",
		},
		{
			// Enough per operation that one operation's worth already exceeds
			// what a connection's own traffic can explain, since this case runs
			// a real cell and does not choose how many operations it performs.
			name:    "an adapter arm that spells the same work in more bytes",
			adapter: remoteTestArm{extraWireBytes: remoteWireSlackPerConnection + 1},
			want:    "bytes on the wire",
		},
		{
			name:     "the same divergence in bytes where both arms model them",
			adapter:  remoteTestArm{extraWireBytes: remoteWireSlackPerConnection + 1},
			modelled: true,
		},
		{
			name:     "the same divergence in round trips where both arms charge them",
			adapter:  remoteTestArm{extraRoundTrips: 1},
			modelled: true,
		},
		{
			name: "a raw arm whose client will not say how many connections it used",
			raw:  remoteTestArm{silentTransport: true},
			want: "counted no connections",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := remoteTestFixtureOf(c.raw, c.adapter)
			if c.modelled {
				f.Seam = RemoteSeam{}
			}
			var ov RemoteOverhead
			testing.Benchmark(func(b *testing.B) { ov = RunRemoteCell(b, p, f) })
			if c.want == "" {
				if !ov.Complete() {
					t.Fatalf("the cell refused a pair it had nothing to compare them on: %v", ov.Refused)
				}
				return
			}
			if ov.Refused == nil {
				t.Fatalf("%s was published as a comparison", c.name)
			}
			if !strings.Contains(ov.Refused.Error(), c.want) {
				t.Errorf("%s was refused as %q, which does not mention %q", c.name, ov.Refused, c.want)
			}
			if ov.Complete() {
				t.Error("a refused cell reported itself complete")
			}
		})
	}
}

// TestTheWireByteColumnSaysWhetherTheArmsObservedIt decides that a modelled
// figure and a measured one are not printed under one name.
//
// A reader of a table cannot ask a row where its numbers came from, so the
// column name is the only place an unobserved figure can say so, and a name
// that did not move with the fixture's declaration would put a model of one
// driver beside a measurement of another under one heading.
func TestTheWireByteColumnSaysWhetherTheArmsObservedIt(t *testing.T) {
	remotePinBenchTime(t, "1x")
	arm := RemoteArmResult{
		Ops: 10, Found: 10, Bytes: 640, Elapsed: time.Millisecond,
		Counts: RemoteCounts{Requests: 10, RoundTrips: 10, WireBytes: 1000, Connections: 1},
	}
	for _, c := range []struct {
		name          string
		seam          RemoteSeam
		present, gone string
	}{
		{"observed on one protocol", RemoteSeam{WireBytesObserved: true, OneProtocol: true}, "wire-B/op", "model-wire-B/op"},
		{"observed on two protocols", RemoteSeam{WireBytesObserved: true}, "wire-B/op", "model-wire-B/op"},
		{"charged to a model", RemoteSeam{}, "model-wire-B/op", "wire-B/op"},
	} {
		t.Run(c.name, func(t *testing.T) {
			res := testing.Benchmark(func(b *testing.B) {
				for b.Loop() {
				}
				reportRemoteArm(b, arm, c.seam)
			})
			if _, ok := res.Extra[c.present]; !ok {
				t.Errorf("the row carries no %s column: %v", c.present, res.Extra)
			}
			if _, ok := res.Extra[c.gone]; ok {
				t.Errorf("the row carries a %s column as well", c.gone)
			}
			for _, column := range []string{"req/op", RemoteRoundTripMetric(c.seam, "rt/op"), "conns", "val-B/op"} {
				if _, ok := res.Extra[column]; !ok {
					t.Errorf("the row carries no %s column", column)
				}
			}
		})
	}
}

// TestTheRoundTripColumnSaysWhetherTheArmsLearnedIt decides the same question
// for the other figure a fixture may either learn or assert.
//
// It is here because a campaign published this column as a measurement when
// every arm of three of the four suites charged one wait at the call site of
// each portable operation. Two arms doing that report the same number whatever
// either of them did on the wire, the difference between them is zero on every
// row such a suite can produce, and two decisions quoted that zero as
// evidence that no adapter costs a round trip. The name is the only place a row
// can say which of the two it is, and both the arm's column and the difference
// between the arms carry it.
func TestTheRoundTripColumnSaysWhetherTheArmsLearnedIt(t *testing.T) {
	remotePinBenchTime(t, "1x")
	p := RemoteParams{Driver: "d", Topology: RemoteStandalone, Op: RemoteHit, Keys: 1, ValueLen: 64, Parallel: 1}
	w := RemoteWitness{{Key: "a", Found: true, Bytes: p.ValueLen}}
	arm := remoteArmThatDidTheWork(p, remoteOpsThatDecideBytes, w)
	for _, c := range []struct {
		name          string
		seam          RemoteSeam
		present, gone []string
	}{
		{
			name:    "learned from the client",
			seam:    RemoteSeam{RoundTripsObserved: true},
			present: []string{"rt/op", "over-rt/op"},
			gone:    []string{"model-rt/op", "model-over-rt/op"},
		},
		{
			name:    "charged at the call site",
			seam:    RemoteSeam{},
			present: []string{"model-rt/op", "model-over-rt/op"},
			gone:    []string{"rt/op", "over-rt/op"},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			res := testing.Benchmark(func(b *testing.B) {
				for b.Loop() {
				}
				reportRemoteArm(b, arm, c.seam)
				reportRemoteOverhead(b, RemoteOverhead{Params: p, Raw: arm, Adapter: arm, Seam: c.seam})
			})
			for _, column := range c.present {
				if _, ok := res.Extra[column]; !ok {
					t.Errorf("the row carries no %s column: %v", column, res.Extra)
				}
			}
			for _, column := range c.gone {
				if _, ok := res.Extra[column]; ok {
					t.Errorf("the row carries a %s column as well, so two kinds of figure share a heading", column)
				}
			}
		})
	}
}

// TestACellWhoseArmsChargeTheirRoundTripsAssertsNothingAboutThem decides that
// the gate cited as evidence is the gate that can fail.
//
// The two halves are one rule seen from both sides. Where a fixture says its
// arms learned the figure, an adapter that waits again for every operation is
// refused, which is the etcd suite and the reason its cells declare it. Where a
// fixture says its arms charged it, the same divergence is accepted, because
// the only way two such arms could differ is if one of them counted its own
// call sites wrongly, and a gate that can only catch that is not evidence about
// any adapter.
func TestACellWhoseArmsChargeTheirRoundTripsAssertsNothingAboutThem(t *testing.T) {
	p := RemoteParams{Driver: "d", Topology: RemoteStandalone, Op: RemoteHit, Keys: 1, ValueLen: 64, Parallel: 1}
	w := RemoteWitness{{Key: "a", Found: true, Bytes: p.ValueLen}}
	raw := remoteArmThatDidTheWork(p, remoteOpsThatDecideBytes, w)
	adapter := remoteArmWith(raw, func(r *RemoteArmResult) { r.Counts.RoundTrips *= 2 })
	learned := RemoteOverhead{Params: p, Raw: raw, Adapter: adapter, Seam: RemoteSeam{RoundTripsObserved: true}}
	if err := learned.SameConversation(); err == nil {
		t.Error("an adapter arm that waited twice for every operation was accepted by a cell whose arms learned the figure")
	}
	charged := RemoteOverhead{Params: p, Raw: raw, Adapter: adapter}
	if err := charged.SameConversation(); err != nil {
		t.Errorf("a cell whose arms charge their own waits refused a pair over them: %v", err)
	}
	if got := charged.RoundTrips(); got != 1 {
		t.Errorf("the difference between the two charges is %v, and the row prints it whatever it is", got)
	}
}

// TestTheOverheadRowCarriesTheRequestDifferenceItDoesNotAssertOn decides that
// the one seam figure the cell never refuses a pair over is still printed.
//
// The pipelined cell exists so that the two arms issue the same work
// differently, so a reader who wants to know how differently has to be given
// the figure somewhere, and the overhead row is where.
func TestTheOverheadRowCarriesTheRequestDifferenceItDoesNotAssertOn(t *testing.T) {
	remotePinBenchTime(t, "1x")
	p := RemoteParams{Driver: "d", Topology: RemoteStandalone, Op: RemotePipeline, Keys: 10, ValueLen: 64, Parallel: 1}
	w := RemoteWitness{{Key: "a", Found: true, Bytes: p.ValueLen}}
	raw := remoteArmThatDidTheWork(p, remoteOpsThatDecideBytes, w)
	// Ten requests an operation against one, so the difference the row carries
	// is nine an operation whatever the length of the run.
	raw.Counts.Requests = uint64(remoteOpsThatDecideBytes) * 10
	adapter := remoteArmThatDidTheWork(p, remoteOpsThatDecideBytes, w)
	adapter.Counts.Requests = uint64(remoteOpsThatDecideBytes)
	ov := RemoteOverhead{Params: p, Raw: raw, Adapter: adapter}
	if err := ov.SameConversation(); err != nil {
		t.Fatalf("a pipelined pair issuing the work differently was refused: %v", err)
	}
	if got, want := ov.Requests(), -9.0; got != want {
		t.Errorf("the adapter sent %v requests an operation fewer than the raw arm and the row says %v", want, got)
	}
	res := testing.Benchmark(func(b *testing.B) {
		for b.Loop() {
		}
		reportRemoteOverhead(b, ov)
	})
	if got, ok := res.Extra["over-req/op"]; !ok || got != -9 {
		t.Errorf("the overhead row carries %v as its request difference", res.Extra)
	}
}

// TestARowWhoseArmsPackTheWorkDifferentlyPublishesNoOverheadAndNoBudget drives
// what a pipelined row may publish.
//
// A campaign published one that carried the three budget deltas and the three
// overhead costs like any other row, and the throughput delta on it sat far
// enough inside section 3's target to read as a pass. It was not a reading of
// that target at all: the cell exists so that the raw arm writes one command per
// key where the adapter sends whatever the surface offers for a run of reads, so
// the two rows differ by the packing and a table drawn from them would be
// crediting an adapter against a client nobody asked to pipeline.
//
// So the row keeps the two seam differences, which are the figures it was
// written to produce, publishes its three costs under the packing names, and
// carries no delta against a target. Every other cell is unchanged, which is the
// other half of the case and is why the batch cell is run beside it.
func TestARowWhoseArmsPackTheWorkDifferentlyPublishesNoOverheadAndNoBudget(t *testing.T) {
	remotePinBenchTime(t, "1x")
	budget := []string{"budget-ns/op", "budget-tput%", "budget-allocs/op"}
	over := []string{"over-ns/op", "over-tput%", "over-allocs/op"}
	pack := []string{"pack-ns/op", "pack-tput%", "pack-allocs/op"}
	for _, c := range []struct {
		op            RemoteOp
		alike         bool
		present, gone []string
	}{
		{op: RemotePipeline, present: append([]string{"over-rt/op", "over-req/op"}, pack...), gone: append(append([]string{}, over...), budget...)},
		{op: RemoteBatch, alike: true, present: append(append([]string{"over-rt/op", "over-req/op"}, over...), budget...), gone: pack},
	} {
		t.Run(string(c.op), func(t *testing.T) {
			p := RemoteParams{Driver: "d", Topology: RemoteStandalone, Op: c.op, Keys: 10, ValueLen: 64, Parallel: 1}
			w := RemoteWitness{{Key: "a", Found: true, Bytes: p.ValueLen}}
			raw := remoteArmThatDidTheWork(p, remoteOpsThatDecideBytes, w)
			raw.Counts.Requests = 100
			adapter := remoteArmThatDidTheWork(p, remoteOpsThatDecideBytes, w)
			adapter.Counts.Requests = 10
			adapter.Elapsed = 2 * raw.Elapsed
			// The seam says the arms learned their round trips so that the
			// difference column keeps the name this test is about; what the
			// packing does to a column name is the question here and what the
			// counting does to it is TestTheRoundTripColumnSaysWhetherTheArmsLearnedIt's.
			ov := RemoteOverhead{Params: p, Raw: raw, Adapter: adapter, Seam: RemoteSeam{RoundTripsObserved: true}}
			if got := ov.ComparesAgainstBudget(); got != c.alike {
				t.Errorf("the %s cell says section 3's target is a judgement it can be held to: %v", c.op, got)
			}
			res := testing.Benchmark(func(b *testing.B) {
				for b.Loop() {
				}
				reportRemoteOverhead(b, ov)
			})
			for _, column := range c.present {
				if _, ok := res.Extra[column]; !ok {
					t.Errorf("the %s row carries no %s column: %v", c.op, column, res.Extra)
				}
			}
			for _, column := range c.gone {
				if _, ok := res.Extra[column]; ok {
					t.Errorf("the %s row carries a %s column of %v, which a table would read as a verdict on an adapter",
						c.op, column, res.Extra[column])
				}
			}
		})
	}
}

// TestASingleServerCellIsStillHeldToItsPool decides that the exception a
// cluster cell needs did not quietly remove the comparison everywhere.
//
// The connection count is the one seam figure whose comparison is on by
// default, because two arms against one server that end on different numbers of
// connections hold different pools. A field added to excuse a cluster cell from
// it would have been worth nothing if it had turned the comparison off for the
// cells that want it, and a default that excuses everything is the shape of
// mistake this suite has produced before.
func TestASingleServerCellIsStillHeldToItsPool(t *testing.T) {
	p := RemoteParams{Driver: "d", Topology: RemoteStandalone, Op: RemoteHit, Keys: 1, ValueLen: 64, Parallel: 1}
	w := RemoteWitness{{Key: "a", Found: true, Bytes: 64}}
	raw := remoteArmThatDidTheWork(p, remoteOpsThatDecideBytes, w)
	adapter := remoteArmThatDidTheWork(p, remoteOpsThatDecideBytes, w)
	adapter.Counts.Connections = raw.Counts.Connections + 1

	held := RemoteOverhead{Params: p, Raw: raw, Adapter: adapter, Seam: RemoteSeam{OneProtocol: true}}
	if err := held.SameConversation(); err == nil {
		t.Error("two arms against one server ended on different pools and the cell published it")
	}

	excused := held
	excused.Seam.ConnectionsMayDiffer = true
	if err := excused.SameConversation(); err != nil {
		t.Errorf("a cell whose connections may differ was refused on them: %v", err)
	}
}

// TestTheByteAllowanceIsTheConnectionsAndNotTheOperations decides the tolerance
// on the one figure of the four that is not a count of what an operation did.
//
// The numbers in the first case are a cell that was refused during a campaign:
// a cluster topology, sixteen connections, and thirty-six bytes of difference
// across fifty-five thousand operations, while the two arms published figures
// that agreed to a tenth of a byte each. That is connection traffic, a handshake
// and a topology read, and it does not scale with the iteration count, so an
// exact comparison of rates fails such a cell the longer it runs.
//
// The other two cases are what the allowance must not swallow, and the second of
// them is why the share is what it is: one extra byte on every operation is
// under one per cent of the smallest request this shape sends, so an allowance
// of a sixty-fourth would have let it through.
func TestTheByteAllowanceIsTheConnectionsAndNotTheOperations(t *testing.T) {
	for _, c := range []struct {
		name     string
		rawBytes uint64
		rawOps   int64
		adBytes  uint64
		adOps    int64
		conns    uint64
		same     bool
	}{
		// Long enough to decide: a difference of one byte on every operation
		// exceeds what sixteen connections can explain.
		{"one more byte on every operation", 21400000, 200000, 21600000, 200000, 16, false},
		{"a whole extra command on every operation", 21400000, 200000, 42800000, 200000, 16, false},
		{"a cluster cell's own connection traffic over a long run", 214000036, 2000000, 214000000, 2000000, 16, true},
		// Too short to decide, and each of these was refused by a version of
		// this function that decided anyway. The first is the framework's own
		// warm-up call; the second a hundred-operation step of the ramp over
		// three connections, refused for six hundred bytes, which is one
		// topology read.
		{"a warm-up call, where every byte is the connection's", 112, 1, 5, 1, 16, true},
		{"a short step of the ramp on a cluster", 10558, 100, 11200, 100, 3, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := remoteSameByteRate(c.rawBytes, c.rawOps, c.adBytes, c.adOps, c.conns); got != c.same {
				t.Errorf("the arms were held to be alike=%v, want %v", got, c.same)
			}
		})
	}
}

// TestThePipelinedCellIsNotHeldToOneByteCount decides the exception the
// pipelined cell is.
//
// Its raw arm writes one command per key and its adapter arm sends whatever the
// store surface offers for a run of reads, which is the comparison that cell
// exists to make. The bytes on the wire follow that packing exactly as the
// request count does, so a cell that refused the pair over them would refuse
// every pipelined row in the sweep; every other cell is still held to them.
func TestThePipelinedCellIsNotHeldToOneByteCount(t *testing.T) {
	seen := RemoteSeam{WireBytesObserved: true, OneProtocol: true}
	w := RemoteWitness{{Key: "a", Found: true, Bytes: 64}}
	for _, c := range []struct {
		op      RemoteOp
		refused bool
	}{{RemotePipeline, false}, {RemoteBatch, true}} {
		t.Run(string(c.op), func(t *testing.T) {
			p := RemoteParams{Driver: "d", Topology: RemoteStandalone, Op: c.op, Keys: 10, ValueLen: 64, Parallel: 1}
			raw := remoteArmThatDidTheWork(p, remoteOpsThatDecideBytes, w)
			adapter := remoteArmThatDidTheWork(p, remoteOpsThatDecideBytes, w)
			adapter.Counts.WireBytes *= 4
			err := RemoteOverhead{Params: p, Raw: raw, Adapter: adapter, Seam: seen}.SameConversation()
			if c.refused && err == nil {
				t.Errorf("the %s cell published two arms that put different numbers of bytes on the wire", c.op)
			}
			if !c.refused && err != nil {
				t.Errorf("the %s cell refused the pair it exists to compare: %v", c.op, err)
			}
		})
	}
}

// remoteTestHandshake is what the stand-in below charges for the bytes of
// opening one connection.
//
// It is large beside the framing an operation of a cell is charged, so that a
// handshake left inside the timed region's byte window moves the per-operation
// figure a test reads. That is what it is here for: an arm that dialled while it
// was being timed reports a byte rate that falls as the iteration ramp grows,
// and a campaign published rows of exactly that kind.
const remoteTestHandshake = 4096

// remoteDiallingClient is a client whose connections are opened by the work
// rather than by the handles it hands out.
//
// It is the client the campaign met and the one the shape had no answer for.
// Its handle accessor opens nothing, so a cell that took one handle for each
// goroutine and then started its timer had taken nothing at all: the sockets
// were dialled by the first operations instead, inside the measurement, with
// their handshakes in the cell's byte window and their dials in its time. The
// count such a client reports is then a figure about how many operations have
// run, which is how a warm-up of one operation and a measurement of thousands
// came to disagree about the width of one pool.
//
// Its two fields fabricate the three clients this repository's suites actually
// have: a pool that opens a connection for each caller and keeps it, which the
// shape's opening rounds have to make ready; one that keeps none and opens a
// connection for every operation, which they have to refuse; and one that is
// settled while they run and opens another once the timed region is under way,
// which only the readings taken either side of that region can catch.
type remoteDiallingClient struct {
	store *remoteTestStore
	// pool is the most connections this client keeps, or zero for a client
	// that keeps none and dials for every operation.
	pool int
	// after is how many reads a handle performs before its dialling starts,
	// which is what fabricates a client the opening rounds settle and the timed
	// region then does not.
	//
	// Reads rather than operations, because the writes of the population run
	// through the same handle first and a dial placed by a count of every
	// operation would land in the middle of them, where the rounds that follow
	// would settle it and the case would stop being the case it is for.
	after int

	// mu guards the count, because the goroutines of an opening round and of
	// the timed region dial into it while the shape reads it.
	mu     sync.Mutex
	opened uint64
}

// Conn returns a handle that opens nothing, which is the whole of what this
// stand-in is for.
func (c *remoteDiallingClient) Conn() RemoteConn {
	return &remoteDiallingConn{remoteTestConn: &remoteTestConn{store: c.store}, client: c}
}

// Transport answers with how many connections the client has opened since the
// arm was opened, which is the figure the shape proves before the timer starts
// and reads again after the loop.
func (c *remoteDiallingClient) Transport() RemoteTransport {
	c.mu.Lock()
	defer c.mu.Unlock()
	return RemoteTransport{Connections: c.opened}
}

func (c *remoteDiallingClient) Close() error { return nil }

// remoteDiallingConn is one goroutine's handle on such a client, which dials
// before it works when the client has nothing free for it.
type remoteDiallingConn struct {
	*remoteTestConn
	client  *remoteDiallingClient
	dialled bool
}

// dial opens the connection this operation needs, if this client opens one for
// it.
//
// The handshake is charged to this handle's own byte count, because that is
// where a handshake lands: on the socket the operation then uses, inside
// whatever window the cell happens to be counting bytes over.
func (c *remoteDiallingConn) dial() {
	if c.dialled || c.reads < c.client.after {
		return
	}
	c.client.mu.Lock()
	defer c.client.mu.Unlock()
	if c.client.pool > 0 {
		c.dialled = true
		if c.client.opened >= uint64(c.client.pool) {
			// The pool is at its width, so this caller is handed one that is
			// already open and nothing is dialled.
			return
		}
	}
	c.client.opened++
	c.counts.WireBytes += remoteTestHandshake
}

func (c *remoteDiallingConn) Get(ctx context.Context, key string) (int, bool, error) {
	c.dial()
	return c.remoteTestConn.Get(ctx, key)
}

func (c *remoteDiallingConn) Set(ctx context.Context, key string, value []byte) error {
	c.dial()
	return c.remoteTestConn.Set(ctx, key, value)
}

func (c *remoteDiallingConn) GetMany(ctx context.Context, keys []string) (int, int, error) {
	c.dial()
	return c.remoteTestConn.GetMany(ctx, keys)
}

func (c *remoteDiallingConn) Pipeline(ctx context.Context, keys []string) (int, int, error) {
	c.dial()
	return c.remoteTestConn.Pipeline(ctx, keys)
}

// remoteDiallingFixture returns a fixture whose two arms are such clients over
// one store, which is a pair that differs in nothing at all.
func remoteDiallingFixture(pool, after int) RemoteFixture {
	store := newRemoteTestStore()
	open := func(context.Context) (RemoteClient, error) {
		return &remoteDiallingClient{store: store, pool: pool, after: after}, nil
	}
	return RemoteFixture{Raw: open, Adapter: open, Seam: RemoteSeam{WireBytesObserved: true, OneProtocol: true}}
}

// TestTheRampHoldsACallAgainstTheOneMadeInTheSamePlace decides the pairing the
// two arms of a cell are compared and differenced by.
//
// It is the arithmetic behind the two defects a campaign's readers traced to
// this file: a warm-up of one operation held against a measurement of
// thousands, and every adapter row differenced against one raw sample. It is
// decided over a fabricated sequence rather than by running a cell, because
// what it is about is the framework's own sequence of calls, and a test that
// ran a cell would be asserting on whichever ramp the machine it ran on
// happened to produce.
func TestTheRampHoldsACallAgainstTheOneMadeInTheSamePlace(t *testing.T) {
	// Two repeats of three calls each: a warm-up of one operation, and two
	// steps of the iteration ramp. The second repeat is shorter, as a second
	// repeat on a busier machine is.
	first, second := &testing.B{}, &testing.B{}
	var raw remoteRamp
	for _, c := range []struct {
		b   *testing.B
		ops int64
	}{{first, 1}, {first, 100}, {first, 4000}, {second, 1}, {second, 90}, {second, 3800}} {
		raw.record(c.b, RemoteArmResult{Ops: c.ops})
	}
	if got := raw.executions(); got != 2 {
		t.Fatalf("the framework ran two repeats and the ramp holds %d", got)
	}
	for _, c := range []struct {
		name         string
		at           remoteSpot
		compare, row int64
		unpaired     bool
	}{
		{name: "the warm-up of the first repeat", at: remoteSpot{}, compare: 1, row: 4000},
		{name: "a ramp step of the first repeat", at: remoteSpot{call: 1}, compare: 100, row: 4000},
		{name: "the call the first repeat's row is printed from", at: remoteSpot{call: 2}, compare: 4000, row: 4000},
		{name: "the warm-up of the second repeat", at: remoteSpot{execution: 1}, compare: 1, row: 3800},
		{name: "the call the second repeat's row is printed from", at: remoteSpot{execution: 1, call: 2}, compare: 3800, row: 3800},
		{name: "a ramp step the other arm did not make", at: remoteSpot{call: 7}, compare: 4000, row: 4000},
		{name: "a repeat the other arm did not run", at: remoteSpot{execution: 2}, unpaired: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			compare, row, ok := raw.beside(c.at)
			if c.unpaired {
				if ok {
					t.Fatalf("%s was paired with a call the other arm never made", c.name)
				}
				return
			}
			if !ok {
				t.Fatalf("%s was left unpaired", c.name)
			}
			if compare.Ops != c.compare {
				t.Errorf("%s is compared with a call of %d operations rather than of %d", c.name, compare.Ops, c.compare)
			}
			if row.Ops != c.row {
				t.Errorf("%s is differenced against a call of %d operations rather than against the %d its repeat's row is printed from",
					c.name, row.Ops, c.row)
			}
		})
	}
}

// TestAPoolIsOpenedBeforeTheTimerAndTheArmsAreComparedAtOneWidth runs the cell
// a campaign could not run at all.
//
// Both arms are one client whose pool dials when a caller first asks it for
// work, at more goroutines than the pool is wide, which is every parallel cell
// of one of the Redis clients and of the memcached suite. The cell used to
// refuse itself: the raw arm's recorded call was its full-length one, which had
// dialled the whole pool, and the first call the framework made of the adapter
// arm was a warm-up of one operation on one goroutine, which had dialled one
// connection, so the gate reported two configurations where there is one
// client. The rounds that open an arm's connections are what make the two
// figures the same figure, and the byte rate says the handshakes are outside
// the window the cell counts.
func TestAPoolIsOpenedBeforeTheTimerAndTheArmsAreComparedAtOneWidth(t *testing.T) {
	if runtime.NumCPU() < MaxProcs {
		t.Skipf("a parallel cell runs on %d processors and this machine has %d", MaxProcs, runtime.NumCPU())
	}
	remotePinBenchTime(t, "200x")
	// Both of the cells the campaign lost, because the two arms diverged in a
	// different figure on each: the read is held to its bytes, and the
	// pipelined cell is not, so there the connection count is what the gate
	// refused the pair over.
	for _, op := range []RemoteParams{
		{Op: RemoteHit, Keys: 1},
		{Op: RemotePipeline, Keys: RemotePipelineDepth()},
	} {
		t.Run(string(op.Op), func(t *testing.T) {
			p := op
			p.Driver, p.Topology, p.ValueLen, p.Parallel = "d", RemoteStandalone, 64, 2*MaxProcs
			var ov RemoteOverhead
			testing.Benchmark(func(b *testing.B) { ov = RunRemoteCell(b, p, remoteDiallingFixture(MaxProcs, 0)) })
			if !ov.Complete() {
				t.Fatal("a cell whose two arms are one client produced no comparison: ", ov.Refused)
			}
			for _, arm := range []struct {
				name string
				res  RemoteArmResult
			}{{RemoteRawArm, ov.Raw}, {RemoteAdapterArm, ov.Adapter}} {
				if got := arm.res.Counts.Connections; got != uint64(MaxProcs) {
					t.Errorf("the %s arm ran on a pool of %d and reports %d connections", arm.name, MaxProcs, got)
				}
				// The framing every key of an operation of this cell is
				// charged, and nothing else: a handshake inside the window
				// would add a share of its bytes to every operation.
				want := float64(p.Keys * (2*remoteTestFraming + RemoteKeyLen + p.ValueLen))
				if got := arm.res.WireBytesPerOp(); got != want {
					t.Errorf("the %s arm put %v bytes on the wire for an operation that costs %v, so a handshake is inside the window",
						arm.name, got, want)
				}
			}
		})
	}
}

// TestWhatTheOpeningRoundsPerformIsNotInTheTimedRegionsFigures holds the other
// half of that rule.
//
// The rounds read through the handles the timed region then counts, so a cell
// that reported what its handles had counted would report those reads as the
// timed region's own. At the iteration counts a campaign runs that addition
// passes for noise and nobody sees it; at the count a warm-up runs it is the
// whole figure.
func TestWhatTheOpeningRoundsPerformIsNotInTheTimedRegionsFigures(t *testing.T) {
	remotePinBenchTime(t, "50x")
	p := RemoteParams{Driver: "d", Topology: RemoteStandalone, Op: RemoteHit, Keys: 1, ValueLen: 64, Parallel: 1}
	var ov RemoteOverhead
	testing.Benchmark(func(b *testing.B) { ov = RunRemoteCell(b, p, remoteDiallingFixture(MaxProcs, 0)) })
	if !ov.Complete() {
		t.Fatal("the cell produced no comparison: ", ov.Refused)
	}
	for _, arm := range []struct {
		name string
		res  RemoteArmResult
	}{{RemoteRawArm, ov.Raw}, {RemoteAdapterArm, ov.Adapter}} {
		if got := arm.res.RequestsPerOp(); got != 1 {
			t.Errorf("the %s arm reports %v requests for an operation that sends one", arm.name, got)
		}
		if got := arm.res.RoundTripsPerOp(); got != 1 {
			t.Errorf("the %s arm reports %v waits for an operation that waits once", arm.name, got)
		}
		if want, got := float64(2*remoteTestFraming+RemoteKeyLen+p.ValueLen), arm.res.WireBytesPerOp(); got != want {
			t.Errorf("the %s arm reports %v bytes an operation and the operation costs %v", arm.name, got, want)
		}
	}
}

// TestAnArmThatOpensAConnectionForEveryOperationIsRefused holds the rule that a
// suite which dials inside the timed region fails rather than publishes.
//
// This is the client that cannot be made ready: it keeps nothing, so every
// round of the shape's opening opens as many connections as the round before
// it. A cell that measured it would report a connection count that says how
// many operations ran, and the row would be the one a reader of a table cannot
// attribute. It is also the client that exhausted this machine's ephemeral
// ports during a campaign, which is the other reason it is stopped before its
// loop rather than after it.
func TestAnArmThatOpensAConnectionForEveryOperationIsRefused(t *testing.T) {
	remotePinBenchTime(t, "50x")
	p := RemoteParams{Driver: "d", Topology: RemoteStandalone, Op: RemoteHit, Keys: 1, ValueLen: 64, Parallel: 1}
	var ov RemoteOverhead
	testing.Benchmark(func(b *testing.B) { ov = RunRemoteCell(b, p, remoteDiallingFixture(0, 0)) })
	if ov.Refused == nil {
		t.Fatal("an arm that opens a connection for every operation was published")
	}
	if ov.Complete() {
		t.Error("a refused cell reported itself complete")
	}
	if !strings.Contains(ov.Refused.Error(), "for the work rather than for its callers") {
		t.Errorf("the cell was refused as %q, which does not say what the arm does", ov.Refused)
	}
	if !strings.HasPrefix(ov.Refused.Error(), "the "+RemoteRawArm+" arm: ") {
		t.Errorf("the cell was refused as %q, and the arm this is about is the first one", ov.Refused)
	}
}

// TestAnArmThatDialsInsideItsTimedRegionIsRefused holds the same rule for the
// arm the opening rounds cannot provoke.
//
// Its pool is settled while the rounds run and it opens another connection once
// the timed region is under way, which is what an idle connection replaced or a
// pool grown under load looks like from outside. Nothing before the loop can
// see it, so the count is read again after the loop and the arm is refused
// there: the dials are inside the time the row would report and the handshakes
// are inside its bytes.
func TestAnArmThatDialsInsideItsTimedRegionIsRefused(t *testing.T) {
	remotePinBenchTime(t, "50x")
	p := RemoteParams{Driver: "d", Topology: RemoteStandalone, Op: RemoteHit, Keys: 1, ValueLen: 64, Parallel: 1}
	var ov RemoteOverhead
	testing.Benchmark(func(b *testing.B) {
		ov = RunRemoteCell(b, p, remoteDiallingFixture(MaxProcs, remoteTestWarmSteps))
	})
	if ov.Refused == nil {
		t.Fatal("an arm that dialled inside its timed region was published")
	}
	if ov.Complete() {
		t.Error("a refused cell reported itself complete")
	}
	if !strings.Contains(ov.Refused.Error(), "dialled inside") {
		t.Errorf("the cell was refused as %q, which does not say where the dial was", ov.Refused)
	}
}

// TestAParallelCellStillRefusesArmsThatHeldDifferentConversations is the other
// half of the pairing: the gate has to fire where two arms really do differ,
// including on the calls the framework makes before the measured one.
//
// The cell of one goroutine reaches the gate through one call of each arm, so
// it says nothing about a ramp. This one runs the shape at a width whose
// iterations are counted with b.N, where the framework calls each arm's body
// once at an iteration count of one and again for every step of the ramp, and
// the adapter arm waits twice for every operation throughout. A gate that had
// been loosened until a warm-up could not fail it would pass this.
func TestAParallelCellStillRefusesArmsThatHeldDifferentConversations(t *testing.T) {
	if runtime.NumCPU() < MaxProcs {
		t.Skipf("a parallel cell runs on %d processors and this machine has %d", MaxProcs, runtime.NumCPU())
	}
	remotePinBenchTime(t, "200x")
	p := RemoteParams{Driver: "d", Topology: RemoteStandalone, Op: RemoteHit, Keys: 1, ValueLen: 64, Parallel: 2 * MaxProcs}
	var ov RemoteOverhead
	testing.Benchmark(func(b *testing.B) {
		ov = RunRemoteCell(b, p, remoteTestFixtureOf(remoteTestArm{}, remoteTestArm{extraRoundTrips: 1}))
	})
	if ov.Refused == nil {
		t.Fatal("a parallel cell whose adapter arm waits twice for every operation was published")
	}
	if !strings.Contains(ov.Refused.Error(), "waited for the backend") {
		t.Errorf("the cell was refused as %q, which does not name the figure that diverged", ov.Refused)
	}
	if ov.Complete() {
		t.Error("a refused cell reported itself complete")
	}
}

// remotePopulateProbeWait bounds how long one write of the population waits for
// its siblings before the probe below gives up on them.
//
// It is generous because it is never reached by a population that fans out: the
// handles arrive together and the gate opens on the last of them. What reaches
// it is a population written one key after another, which is the shape this
// file is here to refuse, and the wait is paid once because the first write to
// give up opens the gate for the rest.
const remotePopulateProbeWait = 2 * time.Second

// remotePopulateProbe records how many of an arm's handles were writing the
// population at the same moment.
//
// A count of concurrent writes taken without holding them up would say nothing:
// nothing in this process blocks, so the goroutines of a fan-out need never be
// inside a write at the same moment and a run of one could report the same
// count as a loop that fanned out not at all. So each write waits until as many
// handles as the width expects have arrived, which a population that fans out
// satisfies and a population that does not cannot.
type remotePopulateProbe struct {
	store *remoteTestStore
	// want is how many handles the population is expected to be spread over,
	// which is what the gate waits for.
	want int

	mu       sync.Mutex
	inFlight int
	peak     int
	gate     chan struct{}
	opened   bool
}

// arrive holds one write until the width has gathered, recording how many were
// held at once.
func (p *remotePopulateProbe) arrive() {
	p.mu.Lock()
	p.inFlight++
	if p.inFlight > p.peak {
		p.peak = p.inFlight
	}
	reached := p.inFlight >= p.want
	gate := p.gate
	p.mu.Unlock()
	if reached {
		p.open()
	}
	select {
	case <-gate:
	case <-time.After(remotePopulateProbeWait):
		p.open()
	}
	p.mu.Lock()
	p.inFlight--
	p.mu.Unlock()
}

// open releases every write waiting at the gate, once.
func (p *remotePopulateProbe) open() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.opened {
		p.opened = true
		close(p.gate)
	}
}

// peakInFlight is the most writes the probe held at one moment.
func (p *remotePopulateProbe) peakInFlight() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.peak
}

// remotePopulateConn is one handle on the probe, counting what it wrote.
type remotePopulateConn struct {
	probe *remotePopulateProbe
	// wrote is how many keys this handle wrote. It needs no synchronisation
	// because one goroutine writes through one handle, which is the contract
	// the population is written to.
	wrote int
}

// Get reads one key, which the population never does and the shape's other
// steps do.
func (c *remotePopulateConn) Get(_ context.Context, key string) (int, bool, error) {
	v, found := c.probe.store.get(key)
	return len(v), found, nil
}

// Set writes one key, held at the gate for as long as the probe holds it.
func (c *remotePopulateConn) Set(_ context.Context, key string, value []byte) error {
	c.probe.arrive()
	c.probe.store.set(key, value)
	c.wrote++
	return nil
}

// GetMany reads several keys, which nothing in this test asks for.
func (c *remotePopulateConn) GetMany(context.Context, []string) (int, int, error) { return 0, 0, nil }

// Pipeline reads several keys, which nothing in this test asks for.
func (c *remotePopulateConn) Pipeline(context.Context, []string) (int, int, error) { return 0, 0, nil }

// Counts answers with nothing, because what this stand-in is for is which
// handle wrote rather than what the seam counted.
func (c *remotePopulateConn) Counts() RemoteCounts { return RemoteCounts{} }

// TestThePopulationIsWrittenThroughTheHandlesTheCellWillRunOn decides the width
// the keyspace is written at.
//
// A population written one key after another is a round trip after a round trip,
// and on a backend that persists a write before it answers that is most of what
// an arm's preparation costs. A setup the iteration ramp repeats gets a sixth of
// a cell's budget, so a driver's whole goroutine axis was written and skipped on
// the arithmetic of this loop rather than on anything the backend does. The
// keyspace that comes out is the same keyspace, which is the other half of what
// is checked here: the keys, the values and the key each value went under are
// what a pass one after another would have left.
//
// The cap is checked as well as the fan-out. The connection figure the two arms
// are compared on is a property of the pool the cell ran, so the population may
// not open a handle the timed region does not then run on, and a cell of one
// goroutine still writes its keyspace through one handle.
func TestThePopulationIsWrittenThroughTheHandlesTheCellWillRunOn(t *testing.T) {
	keys := remoteKeySet()
	values := Params{ValueLen: 64}.Values()
	for _, c := range []struct {
		name    string
		handles int
		want    int
	}{
		{"a cell of one goroutine", 1, 1},
		{"a cell of the processors a benchmark may take", MaxProcs, RemotePopulateWidth},
		{"a cell wider than the population writes", 16 * MaxProcs, RemotePopulateWidth},
	} {
		t.Run(c.name, func(t *testing.T) {
			store := newRemoteTestStore()
			probe := &remotePopulateProbe{store: store, want: c.want, gate: make(chan struct{})}
			conns := make([]RemoteConn, c.handles)
			for i := range conns {
				conns[i] = &remotePopulateConn{probe: probe}
			}
			if err := remotePopulate(context.Background(), conns, keys, values); err != nil {
				t.Fatalf("populating through %d handles: %v", c.handles, err)
			}
			if got := probe.peakInFlight(); got != c.want {
				t.Errorf("a cell of %d handles wrote its population through %d of them at once, and the width is %d",
					c.handles, got, c.want)
			}
			writers := 0
			for i, conn := range conns {
				wrote := conn.(*remotePopulateConn).wrote
				if wrote > 0 {
					writers++
				}
				if i >= c.want && wrote > 0 {
					t.Errorf("handle %d wrote %d keys of the population, and a cell of %d handles writes through the first %d",
						i, wrote, c.handles, c.want)
				}
			}
			if writers != c.want {
				t.Errorf("the population was written through %d of the cell's %d handles, and the width is %d",
					writers, c.handles, c.want)
			}
			for i, k := range keys {
				v, ok := store.get(k)
				if !ok {
					t.Fatalf("the population left %s unwritten", k)
				}
				if string(v) != string(values[i%len(values)]) {
					t.Fatalf("%s holds the value of another key, so the population wrote a different keyspace from the one a pass "+
						"one after another writes", k)
				}
			}
		})
	}
}
