package harness

import (
	"context"
	"errors"
	"fmt"
	"math/bits"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// This file holds the raw-client-versus-adapter shape: the cell list every
// Tier 1 driver's benchmark is an instance of, the four remote figures counted
// at the client seam, and the arithmetic that turns two arms into an overhead.
//
// It is here rather than in a driver because the numbers only compare with
// each other if the cells are the same cells. the design writes
// one such cell list out in full for the Redis client decision, and this is
// that list generalised: a read that finds its key, a read that does not, a
// write, a batch at two sizes and a pipelined run, at two value sizes and
// three goroutine counts, over the topologies the driver runs. A driver
// supplies two clients and nothing else; it does not choose the cells, the
// order, the population or the verification, because a driver that chose any
// of them would be producing numbers that only compare with its own.
//
// Adjacent paired arms share preparation and encounter similar load,
// reducing the confounding effects of comparing separate runs.
//
// What the shape reports and does not decide. Section 3 gives a remote
// adapter a budget over the raw client, and it is a target rather than a
// gate: the shape computes the delta against it and prints it, and whether a
// delta that clears it is a result or is noise is a judgement for the reader
// of a campaign. Without retained calibration, the timing is descriptive.
// Nothing here turns that judgement into a pass. The
// one row that carries no delta at all is the pipelined cell, whose two arms
// pack one piece of work differently by construction; what the target is about
// is an adapter doing the raw client's work, and that row's costs are published
// under names of their own instead.
//
// What it does decide is that the two arms held one conversation with the
// backend. Section 8 of the plan asks every overhead cell to fail rather
// than report when they did not, and [RemoteOverhead.SameConversation] is that
// assertion: the counts of portable operations and the connections on both
// arms, and the two figures a fixture declares its arms learned rather than
// asserted, which are the bytes on the wire and the round trips.
//
// Which figures those are is the whole of what a fixture has to answer for,
// because the rule behind the assertion is one rule: a figure both arms took
// from something outside this repository is an agreement between them, and a
// figure both arms charged from their own call sites is this repository's
// arithmetic read twice, which agrees with itself whatever either arm did. An
// assertion on the second is a check that cannot fail, so the cell prints such
// a figure under a name beginning model- and asserts nothing about it.
//
// The request count is outside the assertion for a different reason, and it is
// outside it however the fixture counted: the pipelined cell exists so that the
// two arms issue the same work differently, so a cell that refused two request
// counts would refuse the row it was written for.

// RemoteOp names one operation of the shape's cell list.
type RemoteOp string

// The operations. They are the design's Redis client sweep written so
// that any remote driver can run it: a read that finds its key and a read that
// does not are separate cells because a backend answers them on different
// paths, the write is the other direction, and the batch and the pipelined run
// are the two ways a client packs several reads into fewer round trips.
const (
	// RemoteHit reads one key that the population holds.
	RemoteHit RemoteOp = "hit"
	// RemoteMiss reads one key that the population does not hold.
	RemoteMiss RemoteOp = "miss"
	// RemoteWrite writes one key.
	RemoteWrite RemoteOp = "write"
	// RemoteBatch reads several keys in one request.
	RemoteBatch RemoteOp = "batch"
	// RemotePipeline reads several keys as several requests sent together.
	RemotePipeline RemoteOp = "pipeline"
)

// The arms of the comparison, as the last part of a cell's name.
const (
	// RemoteRawArm is the native client, driven directly.
	RemoteRawArm = "raw"
	// RemoteAdapterArm is the same backend reached through this library's
	// store surface, which is what the overhead is the cost of.
	RemoteAdapterArm = "adapter"
)

// The topologies the design names for a remote sweep. A driver's suite
// declares which of them it runs; the shape only carries the axis, because a
// driver whose cells all say standalone and a driver whose cells say nothing
// cannot be told apart in a table.
const (
	// RemoteStandalone is one server.
	RemoteStandalone = "standalone"
	// RemoteCluster is the three-node cluster the design's sweep runs
	// beside the standalone server, where a batch may span nodes.
	RemoteCluster = "cluster3"
)

// RemoteKeys is how many keys one cell of the shape populates.
//
// The memory sweeps populate far more, and this is deliberately not one of
// them. A population here crosses a client seam once per key and is repeated
// by the iteration ramp on every parallel cell, so the keyspace is what the
// setup budget would be spent on rather than what the cell measures; what a
// remote cell measures is one operation against a backend, which does not need
// a million keys behind it. A driver that wants a larger keyspace measured
// wants a different benchmark from this one.
const RemoteKeys = 1000

// RemotePopulateWidth is the most handles the shape writes a cell's population
// through at once.
//
// A population here crosses the client seam once per key, and a backend that
// persists a write before it answers charges a round trip for each of them, so
// a thousand of those one after another is most of what such an arm's
// preparation costs. A setup the iteration ramp repeats has [SetupBudget] to do
// it in, which is a sixth of what a cell may spend, and that arithmetic is why
// one driver's sweep carries no cell above a single goroutine: the cells were
// dropped on the shape's own population rather than on anything the backend
// does. Writing through several handles at once spends the same round trips
// over several sockets and leaves the same keyspace behind.
//
// It is [MaxProcs] because a preparation that started more goroutines than the
// cell may run on would be preparing on processors the owner's cap says a
// benchmark does not have. What a cell actually uses is this or its own
// goroutine count, whichever is smaller, so that the population opens no handle
// the timed region does not then run on: the connection figure the two arms are
// compared on is a property of the pool the cell ran, and a preparation that
// dialled wider than the cell would put sockets in it that nothing measured.
const RemotePopulateWidth = MaxProcs

// RemoteKeyLen is the key length the shape uses, in bytes.
//
// It is the length the ratio sweeps of the memory engines use, so that a
// remote row and a memory row differ in the store they measure rather than in
// the key they measure it with.
const RemoteKeyLen = 16

// RemoteWitnessKeys is how many present and how many absent keys each arm
// reads before and after its timed region.
//
// Section 9 asks for sampled results verified before and after timing. The
// sample is small because it is a check and not a measurement: it runs twice
// per arm, outside the timed region, and it is what shows that the arm was
// answering correctly while it was being timed and that the two arms were
// answering the same.
const RemoteWitnessKeys = 8

// RemoteValueLens returns the value sizes the shape sweeps, in bytes.
//
// They are the two the design's own remote sweep names, a small value
// and a larger one, so that whatever a driver pays per byte is separable from
// whatever it pays per operation.
func RemoteValueLens() []int { return []int{64, 1024} }

// RemoteParallelism returns the goroutine counts the shape sweeps.
//
// They are the design's three. One goroutine is the latency of a single
// operation with nothing else in flight; the two larger counts are far past
// the processors a benchmark may take, which is the point, because what a
// remote client does under more callers than it has connections is the
// behaviour a pool is for.
func RemoteParallelism() []int { return []int{1, 32, 256} }

// RemoteBatchSizes returns the two batch sizes the shape sweeps.
func RemoteBatchSizes() []int { return []int{10, 100} }

// RemotePipelineDepth returns how many reads one pipelined operation issues.
//
// It is the smaller of the batch sizes, so that the pipelined cell and the
// smaller batch cell differ in how the client packs the same number of reads
// and in nothing else. That difference is the whole of what the pair is for:
// one request that carries many keys against many requests that share one
// round trip.
func RemotePipelineDepth() int { return RemoteBatchSizes()[0] }

// RemoteParams describes one cell of the shape.
//
// Every field appears in the cell's name, so that a row in a table can be
// traced to the configuration that produced it without reading any source.
type RemoteParams struct {
	// Driver names the driver being measured, which is the column a reader
	// compares across.
	Driver string
	// Topology names the backend arrangement the cell ran against.
	Topology string
	// Op is the operation one iteration performs.
	Op RemoteOp
	// Keys is how many keys one operation covers: one for a single read or
	// write, the batch size for a batch, the depth for a pipelined run. It is
	// keys per operation and not the population, which is [RemoteKeys] for
	// every cell of the shape and so is not an axis.
	Keys int
	// ValueLen is the length of a value in bytes.
	ValueLen int
	// Parallel is the number of goroutines the timed region runs.
	Parallel int
}

// Name renders the cell's parameters as a sub-benchmark path.
//
// The order is fixed so that two runs of the same cell produce the same name
// and benchstat can pair them, and every part is written as a key and a value
// so that a suite's match can select one part at its own depth.
func (p RemoteParams) Name() string {
	var b strings.Builder
	add := func(k, v string) {
		if b.Len() > 0 {
			b.WriteByte('/')
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(v)
	}
	add("driver", p.Driver)
	add("topology", p.Topology)
	add("op", string(p.Op))
	add("keys", strconv.Itoa(p.Keys))
	add("val", strconv.Itoa(p.ValueLen))
	add("p", strconv.Itoa(p.Parallel))
	return b.String()
}

// Check reports what is wrong with a cell's parameters, or nil.
//
// The goroutine count is the one that needs a rule. A parallel cell fans out
// with the framework's own parallel loop, which starts one goroutine per
// processor times the parallelism it is given, and the shape pins the
// processor count to [MaxProcs] so that a cell runs the goroutines its name
// says on the processors the owner's cap allows. A count that is not a
// multiple of that cap cannot be reached that way, and a cell that quietly
// ran a different number of goroutines from the one in its name would be a
// row nobody could attribute.
func (p RemoteParams) Check() error {
	if p.Driver == "" || p.Topology == "" {
		return errors.New("a remote cell names the driver and the topology it ran against")
	}
	switch p.Op {
	case RemoteHit, RemoteMiss, RemoteWrite:
		if p.Keys != 1 {
			return fmt.Errorf("the %s cell covers %d keys and a single operation covers one", p.Op, p.Keys)
		}
	case RemoteBatch, RemotePipeline:
		if p.Keys < 2 || p.Keys > RemoteKeys {
			return fmt.Errorf("the %s cell covers %d keys, and a batch covers between two and the %d the population holds", p.Op, p.Keys, RemoteKeys)
		}
	default:
		return fmt.Errorf("%q is not an operation of the shape", p.Op)
	}
	if p.ValueLen < 0 {
		return fmt.Errorf("the cell writes values of %d bytes", p.ValueLen)
	}
	if p.Parallel < 1 {
		return fmt.Errorf("the cell runs %d goroutines", p.Parallel)
	}
	if p.Parallel > 1 && p.Parallel%MaxProcs != 0 {
		return fmt.Errorf("the cell runs %d goroutines, which is not a multiple of the %d processors a benchmark may take, "+
			"so the parallel loop cannot start exactly that many", p.Parallel, MaxProcs)
	}
	return nil
}

// PayloadPerOp is how many bytes of value one operation of the cell moves.
//
// It is what both arms are held to. A read that found its key moved the value;
// a read that missed moved none; a write moved what it wrote; a batch and a
// pipelined run moved one value per key. An arm that moved anything else did
// not do the work the cell asked of it, whatever it measured while doing it.
func (p RemoteParams) PayloadPerOp() int {
	switch p.Op {
	case RemoteMiss:
		return 0
	case RemoteHit, RemoteWrite:
		return p.ValueLen
	default:
		return p.Keys * p.ValueLen
	}
}

// ArmsIssueTheWorkAlike reports whether both arms of the cell are expected to
// put the same conversation on the wire for one operation.
//
// Four of the five operations are: a read is a read and a batch is one request
// carrying every key, whichever side of the comparison issues it. The pipelined
// cell is the exception the shape was built around, because its raw arm writes
// one command per key where its adapter arm sends whatever the store surface
// offers for a run of reads issued together. The bytes on the wire follow that
// packing exactly as the request count does, so neither figure is one the two
// arms can be held to on that cell, and both are reported there instead.
func (p RemoteParams) ArmsIssueTheWorkAlike() bool { return p.Op != RemotePipeline }

// FoundPerOp is how many keys one operation of the cell finds.
func (p RemoteParams) FoundPerOp() int {
	switch p.Op {
	case RemoteMiss, RemoteWrite:
		return 0
	case RemoteHit:
		return 1
	default:
		return p.Keys
	}
}

// RemoteCells returns the shape's cell list for one driver over the topologies
// it runs, in the order the benchmark runs them.
//
// It is the one place the sweep is written, so that two drivers cannot run
// different cells and be compared as though they had run the same ones.
func RemoteCells(driver string, topologies []string) []RemoteParams {
	ops := remoteOperations()
	vals := RemoteValueLens()
	pars := RemoteParallelism()
	out := make([]RemoteParams, 0, len(topologies)*len(ops)*len(vals)*len(pars))
	for _, topology := range topologies {
		for _, op := range ops {
			for _, val := range vals {
				for _, par := range pars {
					p := op
					p.Driver, p.Topology, p.ValueLen, p.Parallel = driver, topology, val, par
					out = append(out, p)
				}
			}
		}
	}
	return out
}

// RemoteCellCount returns how many cells the shape sweeps over so many
// topologies and so many of its goroutine counts.
//
// A suite's registration states how many cells it runs and cannot build them,
// because the cells live in a test package the registry cannot import; this is
// the arithmetic it states that number in, so that a registration and the
// sweep cannot disagree about the size of the sweep. The goroutine counts are
// a parameter rather than the whole axis because a cell of one goroutine
// prepares once and a parallel cell has its preparation repeated by the
// iteration ramp, so a registration charges the two differently and has to say
// how many of each it has.
func RemoteCellCount(topologies, parallelisms int) int {
	return topologies * len(remoteOperations()) * len(RemoteValueLens()) * parallelisms
}

// remoteOperations returns the operations one value size and goroutine count
// sweeps, with the number of keys each covers.
func remoteOperations() []RemoteParams {
	out := []RemoteParams{
		{Op: RemoteHit, Keys: 1},
		{Op: RemoteMiss, Keys: 1},
		{Op: RemoteWrite, Keys: 1},
	}
	for _, n := range RemoteBatchSizes() {
		out = append(out, RemoteParams{Op: RemoteBatch, Keys: n})
	}
	return append(out, RemoteParams{Op: RemotePipeline, Keys: RemotePipelineDepth()})
}

// RemoteCounts are the four figures the design asks of a
// remote store, counted where they can be counted at all.
//
// No store surface reports any of them. A request count, a connection count, a
// wire byte count and a round trip count are properties of a client, and the
// library's interface deliberately says nothing about clients, so an arm
// counts them itself at the seam where it hands work to its client and gets an
// answer back. They are what the driver report's tiered obligations need and what an
// adapter that turns one operation into two requests is caught by.
//
// Each goroutine keeps its own and they are summed once it has finished, so
// that no shared counter is on the path being measured.
type RemoteCounts struct {
	// Requests is how many requests the arm sent.
	//
	// It is the one of the four the two arms are never held to each other on,
	// and the reason is the pipelined cell. That cell exists so that a client
	// writing one command per key meets a caller of this library sending one
	// batch, so a comparison that refused two different request counts would
	// refuse the row it was written for. The difference between the arms is
	// reported beside the overhead instead of asserted.
	Requests uint64
	// RoundTrips is how many times the arm waited for the backend. A
	// pipelined run of several requests is one round trip, which is the
	// difference the pipelined cell exists to show.
	//
	// Where it came from belongs to the fixture and is declared in
	// [RemoteSeam], for the reason the byte count carries the same declaration.
	// An arm that derives it from what its client's transport reports has
	// learned it, and two such arms can disagree: a store that divides one
	// batch into two transactions waits twice where the client it is measured
	// against waited once. An arm that writes one wait at the call site of each
	// portable operation has asserted it, and two such arms report one an
	// operation whatever either of them did on the wire, so the figure is
	// printed as the model it is and nothing is asserted about it.
	RoundTrips uint64
	// WireBytes is how many bytes crossed the seam in both directions, either
	// observed on the arm's own sockets or charged to a model of what a
	// message costs. Which of the two it is belongs to the fixture and is
	// declared in [RemoteSeam], because only the first is an agreement between
	// two arms: a figure both of them compute from one formula in this
	// repository agrees with itself whatever either arm did.
	WireBytes uint64
	// Connections is how many connections the arm used for the timed region.
	//
	// It is asked of the arm's client through [RemoteClient.Transport] rather
	// than counted by a handle. A pool is a property of a client, so a handle
	// that answered with a literal would be a figure that satisfied a
	// comparison between the arms by construction rather than by either of
	// them counting anything, and a client that cannot say leaves it at zero,
	// which [RemoteCounts.Uncounted] refuses.
	Connections uint64
}

// Add returns the sum of two counts, which is how a cell collects what each of
// its goroutines counted.
func (c RemoteCounts) Add(o RemoteCounts) RemoteCounts {
	return RemoteCounts{
		Requests:    c.Requests + o.Requests,
		RoundTrips:  c.RoundTrips + o.RoundTrips,
		WireBytes:   c.WireBytes + o.WireBytes,
		Connections: c.Connections + o.Connections,
	}
}

// since returns what this reading counted beyond an earlier one, which is how
// a cell takes what a handle counted while it was being timed and nothing else.
//
// A handle counts from the moment the arm made it, and the shape reads one key
// through every handle before the timer starts so that a client which dials
// when it is first asked for work dials there. Those reads are the
// preparation's, so the cell holds what each handle had counted when the
// preparation ended and reports what the handle counted after it. Without the
// subtraction the preparation's requests would be inside the figures the timed
// region reports, and a cell whose loop ran once would report them as the cost
// of one operation.
func (c RemoteCounts) since(base RemoteCounts) RemoteCounts {
	return RemoteCounts{
		Requests:    c.Requests - base.Requests,
		RoundTrips:  c.RoundTrips - base.RoundTrips,
		WireBytes:   c.WireBytes - base.WireBytes,
		Connections: c.Connections - base.Connections,
	}
}

// Uncounted names the figures that stayed at zero.
//
// Zero is never a true answer here: an arm that ran performed at least one
// request over at least one connection, waited at least once and moved at
// least the bytes of its own framing. A figure left at zero is therefore an
// arm that did not count it, and the shape says so rather than printing a zero
// that a table would read as a measurement.
// UncountedFor names the figures that stayed at zero and that this seam
// expects to have been counted.
//
// A cell with no wire counts none of the four and is not asked for any of them,
// which is what [RemoteSeam.NoWire] says. Every other cell is asked for all
// four, because zero is never a true answer over a socket.
func (c RemoteCounts) UncountedFor(s RemoteSeam) []string {
	if s.NoWire {
		return nil
	}
	return c.Uncounted()
}

func (c RemoteCounts) Uncounted() []string {
	var out []string
	if c.Requests == 0 {
		out = append(out, "requests")
	}
	if c.RoundTrips == 0 {
		out = append(out, "round trips")
	}
	if c.WireBytes == 0 {
		out = append(out, "wire bytes")
	}
	if c.Connections == 0 {
		out = append(out, "connections")
	}
	return out
}

// RemoteOutcome is what one verification step saw.
//
// It records what the two arms have to agree about rather than the value
// itself: whether the key was there and how many bytes came back. An arm whose
// store keeps a different number of bytes under the same key is an arm doing
// different work, and the cell says so rather than reporting the two timings
// side by side as though they were comparable.
type RemoteOutcome struct {
	// Key is the key that was read.
	Key string
	// Found reports whether it was there.
	Found bool
	// Bytes is how many bytes of value came back.
	Bytes int
}

// RemoteWitness is the sample an arm takes before and after its timed region.
type RemoteWitness []RemoteOutcome

// Disagreement returns what differs between two witnesses, or nil when they
// saw the same thing.
func (w RemoteWitness) Disagreement(other RemoteWitness) error {
	if len(w) != len(other) {
		return fmt.Errorf("one sample has %d steps and the other %d", len(w), len(other))
	}
	for i := range w {
		if w[i] != other[i] {
			return fmt.Errorf("at key %s one sample found=%t with %d bytes and the other found=%t with %d bytes",
				w[i].Key, w[i].Found, w[i].Bytes, other[i].Found, other[i].Bytes)
		}
	}
	return nil
}

// RemoteConn is one goroutine's handle on an arm's client.
//
// It exists because the counting has to be unshared. A cell runs up to the
// goroutine counts the sweep names, and a single set of counters behind them
// would be a shared atomic on the path the cell is measuring, which section
// 9 forbids for exactly that reason. A driver returns one of these per
// goroutine and counts into it without synchronisation; the shape sums them
// when the goroutines are done.
//
// What a handle is depends on the client. A client that pools connections
// returns a handle that borrows from the pool and counts the borrow; a client
// that dials per goroutine returns one that dials. The shape does not care
// which, and reports the count either way. A handle that opens nothing when it
// is taken is supported too, because the shape reads one key through every
// handle before it starts the timer, so that a pool which dials when a caller
// first asks it for work has dialled by then. What a driver may not do is leave
// a dial inside the timed region: an arm whose connection count moves while it
// is being timed is refused rather than published.
type RemoteConn interface {
	// Get reads one key and returns how many bytes of value came back.
	Get(ctx context.Context, key string) (bytes int, found bool, err error)
	// Set writes one key.
	Set(ctx context.Context, key string, value []byte) error
	// GetMany reads several keys in one request and returns how many were
	// found and how many bytes of value came back in total.
	GetMany(ctx context.Context, keys []string) (found, bytes int, err error)
	// Pipeline reads several keys as several requests sent together, and
	// returns the same two figures GetMany does.
	//
	// The raw arm of a driver whose client pipelines implements this with the
	// pipeline; the adapter arm implements it with whatever the store surface
	// offers for a run of reads issued together, which for most drivers is the
	// batch. The pair of cells is therefore the client's pipelining measured
	// against the surface a caller actually has, and the request counts on the
	// two rows are what say how each arm issued it.
	Pipeline(ctx context.Context, keys []string) (found, bytes int, err error)
	// Counts returns what this handle has counted at the seam.
	Counts() RemoteCounts
}

// RemoteClient is one arm's client for one cell.
type RemoteClient interface {
	// Conn returns the handle one goroutine uses.
	//
	// Every call answers with a handle of its own, counting into counters
	// nothing else writes to, and the cell refuses an arm that answers twice
	// with the same one. The preparation takes one as well, so that what the
	// samples cost is outside the figures the timed region reports; the
	// population goes through the cell's own handles and is outside them by
	// subtraction, which is what [RemoteCounts.since] is for.
	Conn() RemoteConn
	// Transport returns what the arm's client can say about its own sockets.
	//
	// It is read twice, once on either side of the timed region, and it is
	// where the two of section 10's figures that no handle can honestly
	// count come from. An arm whose client will not say answers with the zero
	// value rather than with a number it made up.
	Transport() RemoteTransport
	// Close releases whatever the arm opened.
	Close() error
}

// RemoteTransport is what an arm's client can say about its own sockets.
//
// Two of the four figures of section 10 are properties of a client rather
// than of one goroutine's handle. A connection is dialled by a pool that the
// caller of an operation never sees, and the bytes on a multiplexed socket
// belong to whichever goroutines had operations in flight together, so neither
// can be attributed to the handle that asked for the work. An arm that can read
// either of them from its client answers with it here.
//
// The zero value is a client that cannot say, and that is a supported answer
// rather than a failure to fill in a struct. A connection count left at zero is
// refused by [RemoteCounts.Uncounted], which is what the shape wants: a literal
// written into a handle would make the comparison between the two arms pass by
// construction. A byte count left at zero leaves whatever the arm's handles
// charged to their own model, and the cell then reports that figure as a model
// rather than asserting the two arms agree about it.
type RemoteTransport struct {
	// Connections is how many connections the client has opened to the backend
	// since the arm was opened, including the ones its preparation dialled,
	// because a connection dialled to populate the keyspace is one the timed
	// region then used.
	Connections uint64
	// Bytes is how many bytes have crossed those sockets in both directions
	// since the arm was opened. The cell takes the difference across the timed
	// region, because the thousand keys an arm writes to prepare are not the
	// work the cell is measuring.
	Bytes uint64
}

// RemoteSeam says what a pair of arms' seam figures are evidence of.
//
// Section 10's figures are not all the same kind of thing once two arms are
// compared. One that both arms observed on their own sockets is an agreement
// between them; one that both computed from a single formula in this repository
// is that formula read twice, and an assertion that it agrees with itself is a
// check that cannot fail. A fixture declares which it supplies, so that the
// cell asserts the first and prints the second under a name that says what it
// is.
//
// It is also where the designa's condition on the byte count
// lives: a byte figure is comparable only where both arms speak one protocol,
// since a meta or binary adapter measured against a client speaking the classic
// text protocol is two wire formats, and two protocols differ in bytes for
// reasons that are not overhead.
type RemoteSeam struct {
	// WireBytesObserved reports whether both arms counted the bytes their own
	// sockets carried, rather than charging a model for the work they did.
	WireBytesObserved bool
	// OneProtocol reports whether both arms speak one wire protocol.
	OneProtocol bool
	// RoundTripsObserved reports whether both arms took their round trip count
	// from what their client's transport did, rather than writing one wait at
	// the call site of each portable operation.
	//
	// It is the same question the byte count is asked and it has the same two
	// answers, and it is asked because the two answers make different figures.
	// An arm counting at the transport reports what the client divided the
	// call into, so a store that turns one portable operation into two waits
	// diverges from the client it is measured against and the cell refuses the
	// pair. An arm counting at the call site reports one wait for one
	// operation on both arms of every cell, so the two columns agree by
	// construction and an assertion on them is a check that cannot fail. The
	// zero value is the second, which is the answer that asserts nothing.
	RoundTripsObserved bool

	// ConnectionsMayDiffer reports whether the two arms' connection counts are
	// allowed to disagree, because what the arm can count is not the size of a
	// pool.
	//
	// It is the exception rather than the rule, so the zero value compares the
	// counts, which is what a cell over a pool wants: two arms that end on
	// different numbers of connections hold different pools, and that is the
	// difference the comparison exists to catch.
	//
	// Two things make it the wrong question, and the etcd cells meet both. A
	// client spread over a cluster dials a member when a key routes there and
	// not before, so an arm that touched two members ends with two and one that
	// touched three ends with three. And an arm that counts what its transport
	// dialled, rather than what it holds open, counts a redial: a server that
	// closes an idle connection makes the next call dial again, the count rises
	// by one on whichever arm it happened to, and nothing about the pools has
	// changed. One campaign produced both, on standalone and on cluster cells,
	// with the arms disagreeing in each direction on neighbouring rows.
	//
	// What is lost by setting it is worth saying: on such a cell the pool is
	// compared by nothing, and the cell rests on the round trips, the bytes and
	// the counts of portable operations instead.
	ConnectionsMayDiffer bool

	// NoWire reports that the backend is in this process, so there is no seam
	// to count at.
	//
	// It exists for the embedded drivers. bbolt and Pebble are libraries linked
	// into the program: a call reaches a B+tree page or an LSM table through a
	// function call, and there is no socket, no request, no wait and no
	// connection. The four figures of section 10 are not merely unobserved
	// there, which is what the two flags above are for; they do not exist, and
	// an arm that reported one would be reporting a number it invented. So a
	// cell of this kind counts none of them, asserts about none of them, and
	// publishes none of them: the table shows a dash where the other drivers
	// show a figure, which is the honest answer to "how many times did it wait
	// for the server" when there is no server.
	//
	// What such a cell still holds its arms to is everything that does not
	// depend on a wire: that both arms performed the same operations, moved the
	// same bytes of value, found the same keys, and saw the same store before
	// and after their timed regions. That is the whole of the comparison an
	// overhead row rests on, and it is unchanged.
	NoWire bool
}

// ComparesWireBytes reports whether the byte figure is an agreement between the
// two arms, which is the condition for asserting on it.
func (s RemoteSeam) ComparesWireBytes() bool {
	return !s.NoWire && s.WireBytesObserved && s.OneProtocol
}

// ComparesRoundTrips reports whether the round trip figure is an agreement
// between the two arms, which is the condition for asserting on it.
//
// The protocol does not come into it, which is the one way it differs from
// [RemoteSeam.ComparesWireBytes]. Two wire formats carry one operation in
// different numbers of bytes for reasons that are not overhead, so a byte
// comparison across them means nothing; a wait is a wait in either format, so
// two arms speaking different protocols are still comparable on how many times
// they waited.
func (s RemoteSeam) ComparesRoundTrips() bool { return !s.NoWire && s.RoundTripsObserved }

// ComparesConnections reports whether the connection count is an agreement
// between the two arms, which is the condition for asserting on it.
func (s RemoteSeam) ComparesConnections() bool { return !s.NoWire && !s.ConnectionsMayDiffer }

// RemoteFixture is what a driver supplies to the shape: the two arms, and
// nothing else.
//
// Each function opens a client against the backend the cell names. Both arms
// of one cell talk to the same backend, because a comparison between an arm
// against one server and an arm against another is a comparison of the
// servers.
type RemoteFixture struct {
	// Raw opens the arm that speaks through the native client.
	Raw func(ctx context.Context) (RemoteClient, error)
	// Adapter opens the arm that speaks through this library's store surface.
	Adapter func(ctx context.Context) (RemoteClient, error)
	// Seam says what the two arms' byte figure is evidence of, which is the
	// one of the assertions the cell makes that a driver has to answer for.
	// The zero value is a pair whose bytes are modelled, which is the answer
	// that asserts nothing and prints the figure as the model it is.
	Seam RemoteSeam
}

// RemoteArmResult is what one arm of one cell measured.
type RemoteArmResult struct {
	// Ops is how many operations the timed region performed.
	Ops int64
	// Found is how many keys those operations found in total.
	Found int64
	// Bytes is how many bytes of value they moved in total.
	Bytes int64
	// Elapsed is what the timed region took.
	Elapsed time.Duration
	// Allocs is how many objects were allocated during it, read from the
	// runtime either side of the timed region as the framework reads its own.
	// It is a figure for the process and not for the loop, so anything else
	// that allocated while the loop ran is in it; nothing else is meant to be
	// running, and a driver whose client allocates on a background goroutine
	// should read this column knowing that it counts that too.
	Allocs uint64
	// Counts is what the arm counted at the client seam.
	Counts RemoteCounts
	// Before and After are the samples taken either side of the timed region.
	Before, After RemoteWitness
	// Setup is what the arm's last preparation took: opening the client,
	// populating the keyspace through it, taking the first sample, building
	// the trace and the ring of batches, taking one connection per goroutine
	// and opening those connections.
	//
	// It is here so that what a suite's registration charges a preparation can
	// be held against the preparation this shape runs rather than against a
	// test's copy of it. The last one rather than the first, because the
	// iteration ramp runs the preparation of a parallel cell again on every
	// step and the figure a reader wants is one the guard also saw.
	Setup time.Duration
}

// NsPerOp is what one operation took, in nanoseconds.
func (r RemoteArmResult) NsPerOp() float64 { return remotePer(float64(r.Elapsed), r.Ops) }

// AllocsPerOp is how many objects one operation allocated.
func (r RemoteArmResult) AllocsPerOp() float64 { return remotePer(float64(r.Allocs), r.Ops) }

// RequestsPerOp is how many requests one operation sent.
func (r RemoteArmResult) RequestsPerOp() float64 {
	return remotePer(float64(r.Counts.Requests), r.Ops)
}

// RoundTripsPerOp is how many times one operation waited for the backend.
func (r RemoteArmResult) RoundTripsPerOp() float64 {
	return remotePer(float64(r.Counts.RoundTrips), r.Ops)
}

// WireBytesPerOp is how many bytes one operation put on the wire.
func (r RemoteArmResult) WireBytesPerOp() float64 {
	return remotePer(float64(r.Counts.WireBytes), r.Ops)
}

// ValueBytesPerOp is how many bytes of value one operation moved, which is the
// payload the wire bytes carried and the figure the two arms are held to.
func (r RemoteArmResult) ValueBytesPerOp() float64 { return remotePer(float64(r.Bytes), r.Ops) }

// remotePer divides a total by an operation count, answering zero rather than
// an infinity for an arm that performed none, because a cell that failed
// before its loop should print a figure a reader recognises as absent.
func remotePer(total float64, ops int64) float64 {
	if ops <= 0 {
		return 0
	}
	return total / float64(ops)
}

// Work reports whether an arm did the work the cell asked of it.
//
// Three things are checked and none of them is a timing. The arm moved the
// bytes the cell's operation moves and found the keys it finds, which is what
// makes two arms comparable at all; and it counted all four of the remote
// figures, because an uncounted figure printed as a zero is worse than no
// figure, and because the counting is the half of this shape that no store
// surface can be asked for.
func (r RemoteArmResult) Work(p RemoteParams, s RemoteSeam) error {
	if r.Ops <= 0 {
		return errors.New("the arm performed no operations")
	}
	if want := r.Ops * int64(p.PayloadPerOp()); r.Bytes != want {
		return fmt.Errorf("the arm moved %d bytes over %d operations and the cell moves %d bytes an operation, which is %d",
			r.Bytes, r.Ops, p.PayloadPerOp(), want)
	}
	if want := r.Ops * int64(p.FoundPerOp()); r.Found != want {
		return fmt.Errorf("the arm found %d keys over %d operations and the cell finds %d an operation, which is %d",
			r.Found, r.Ops, p.FoundPerOp(), want)
	}
	if missing := r.Counts.UncountedFor(s); len(missing) > 0 {
		return fmt.Errorf("the arm counted no %s at the client seam, and every one of the four figures of section 10 "+
			"is counted there or is not counted at all", strings.Join(missing, ", "))
	}
	return nil
}

// The budget the design gives a remote adapter over the raw
// client. It is a target and not a gate: the shape reports the delta against
// each of these and asserts none of them, because the machine that would have
// to decide such an assertion has a calibration saying it cannot.
const (
	// RemoteBudgetThroughput is the share of throughput an adapter may cost,
	// as a percentage.
	RemoteBudgetThroughput = 5.0
	// RemoteBudgetNanoseconds is what it may add to one operation.
	RemoteBudgetNanoseconds = 200.0
	// RemoteBudgetAllocs is how many allocations it may add to one operation.
	RemoteBudgetAllocs = 1.0
)

// RemoteOverhead is what the shape computes from the two arms of one cell.
//
// It is computed here rather than written into a document by hand, which is
// the difference between a budget a release is held to and a sentence in a
// file that was true once.
type RemoteOverhead struct {
	// Params is the cell both arms ran.
	Params RemoteParams
	// Raw and Adapter are what the two arms measured. An arm the cell refused
	// is left at its zero value, so that a refused pair can never be read as a
	// comparison.
	Raw, Adapter RemoteArmResult
	// Seam is what the fixture declared its two arms' byte figure to be
	// evidence of, which is what [RemoteOverhead.SameConversation] reads to
	// decide whether that figure is one it may assert on.
	Seam RemoteSeam
	// Refused is why the cell produced no comparison, when it produced none.
	//
	// A benchmark's only ordinary way to report a fault is to fail, and a
	// failure whose reason a test cannot read is a gate a test cannot tell
	// apart from one wired to nothing. This carries the reason out beside the
	// two arms, so that a refusal can be driven from the failing side by a
	// test and the gate that made it named, rather than asserted in a comment.
	// [RunRemoteCell] says which refusals reach this field and which two do
	// not.
	Refused error
}

// Complete reports whether the cell produced a comparison, which is both arms
// run and neither refused.
//
// It is what makes the rest of these figures a comparison rather than a half
// of one. An arm is recorded only once the cell has accepted it, so a pair the
// equivalence gate refused never reports itself complete.
func (o RemoteOverhead) Complete() bool {
	return o.Refused == nil && o.Raw.Ops > 0 && o.Adapter.Ops > 0
}

// Nanoseconds is what the adapter added to one operation.
func (o RemoteOverhead) Nanoseconds() float64 { return o.Adapter.NsPerOp() - o.Raw.NsPerOp() }

// ThroughputLoss is the share of the raw client's throughput the adapter
// costs, as a percentage.
//
// Throughput is the reciprocal of the time one operation takes, so the share
// lost is the time added as a fraction of the adapter's own time per
// operation, and not as a fraction of the raw client's. The two differ, and
// the second of them would report more than a hundred per cent for an adapter
// that took twice as long, which is not a share of anything.
func (o RemoteOverhead) ThroughputLoss() float64 {
	adapter, raw := o.Adapter.NsPerOp(), o.Raw.NsPerOp()
	if adapter <= 0 || raw <= 0 {
		return 0
	}
	return 100 * (adapter - raw) / adapter
}

// Allocs is what the adapter added to the allocations of one operation.
func (o RemoteOverhead) Allocs() float64 {
	return o.Adapter.AllocsPerOp() - o.Raw.AllocsPerOp()
}

// RoundTrips is what the adapter added to the round trips of one operation.
//
// It is the one of the four seam figures the overhead states on its own,
// because it is the one an adapter can make worse without being slower on a
// loopback: a surface that turns one operation into two waits costs a round
// trip on every network that is not this one. The other three are on both
// arms' rows and their difference is a subtraction away.
//
// What the difference is evidence of is the seam's question and not this
// method's. Where the fixture says both arms learned the figure the difference
// is a measurement; where it says they charged it at their own call sites the
// difference is zero on every row this shape can produce, because each arm
// charged one wait for one operation. [RemoteRoundTripMetric] is what keeps the
// second from being read as the first, since a row of a benchmark carries no
// prose and the column name is the only place it can say so.
func (o RemoteOverhead) RoundTrips() float64 {
	return o.Adapter.RoundTripsPerOp() - o.Raw.RoundTripsPerOp()
}

// Requests is what the adapter added to the requests of one operation.
//
// It is reported and never asserted, which is the difference between it and the
// other three seam figures. How an arm issues the cell's work is what the
// pipelined cell is measuring, so a pair whose request counts differ is the row
// that cell was written for rather than a pair of arms doing different work;
// [RemoteOverhead.SameConversation] says the same thing at greater length. A
// reader comparing two drivers' pipelined rows reads this column to see which
// of them packed the work into fewer requests.
func (o RemoteOverhead) Requests() float64 {
	return o.Adapter.RequestsPerOp() - o.Raw.RequestsPerOp()
}

// ComparesAgainstBudget reports whether section 3's target is a judgement
// this cell's pair can be held to at all.
//
// Four of the five operations can be: both arms issue one conversation and the
// adapter's share of it is what the target is about. The pipelined cell cannot,
// because it exists so that the raw arm writes one command per key where the
// adapter sends whatever the surface offers for a run of reads, so the
// difference between the two rows is the packing and not the adapter. A delta
// against a target reads as a verdict wherever it is printed, and a campaign
// published one on exactly that row, far enough inside the target to be quoted
// as a pass for an adapter nobody had measured against a client doing its work.
//
// It is exported because the row it governs is a row 3.6c renders: a table that
// pooled the pipelined cell into a per-driver overhead would be pooling two
// packings, and this is the question it asks before it does.
func (o RemoteOverhead) ComparesAgainstBudget() bool { return o.Params.ArmsIssueTheWorkAlike() }

// NanosecondsAgainstBudget is the overhead less what section 3 allows it.
// Negative is inside the target.
//
// It is a judgement only where [RemoteOverhead.ComparesAgainstBudget] says one
// can be made, and the row carries no budget column where it says otherwise.
func (o RemoteOverhead) NanosecondsAgainstBudget() float64 {
	return o.Nanoseconds() - RemoteBudgetNanoseconds
}

// ThroughputAgainstBudget is the throughput loss less what section 3 allows
// it, in percentage points. Negative is inside the target.
func (o RemoteOverhead) ThroughputAgainstBudget() float64 {
	return o.ThroughputLoss() - RemoteBudgetThroughput
}

// AllocsAgainstBudget is the added allocations less what section 3 allows.
// Negative is inside the target.
func (o RemoteOverhead) AllocsAgainstBudget() float64 {
	return o.Allocs() - RemoteBudgetAllocs
}

// SameWork reports whether the two arms did the same work, or why they did
// not.
//
// Section 9 admits a comparison only between equivalent semantics, and this
// is that rule mechanised: each arm moved the bytes and found the keys its
// cell defines, the samples taken either side of the two timed regions agree
// with each other, and the two arms held the same conversation with the
// backend, which [RemoteOverhead.SameConversation] is.
//
// The two sample comparisons are not independent inside [RunRemoteCell]. Each
// arm's own gate there ties that arm's second sample to its first, so two arms
// whose first samples agree cannot have second samples that disagree, and
// deleting the comparison below would change nothing about a cell this shape
// ran. It is made because this is the whole of the rule a caller holds a pair
// to and a pair a caller assembled itself has had no per-arm gate applied to
// it, which is also the only way a test can drive it from the failing side.
func (o RemoteOverhead) SameWork() error {
	if err := o.Raw.Work(o.Params, o.Seam); err != nil {
		return fmt.Errorf("the raw arm: %w", err)
	}
	if err := o.Adapter.Work(o.Params, o.Seam); err != nil {
		return fmt.Errorf("the adapter arm: %w", err)
	}
	if err := o.Raw.Before.Disagreement(o.Adapter.Before); err != nil {
		return fmt.Errorf("the arms saw different stores before their timed regions: %w", err)
	}
	if err := o.Raw.After.Disagreement(o.Adapter.After); err != nil {
		return fmt.Errorf("the arms left different stores after their timed regions: %w", err)
	}
	return o.SameConversation()
}

// SameConversation reports whether the two arms held the same conversation with
// the backend, or why they did not.
//
// This is the assertion the designa asks every overhead cell
// for, and it is narrower than counting all four of section 10's figures and
// wider than counting none. It covers the counts of portable operations and the
// connections always; the round trips where the fixture says both arms learned
// them from their clients; and the bytes on the wire where the fixture says both
// arms observed them on one protocol and the cell is one whose arms issue the
// work alike. A pair that disagrees on any of those is two measurements of two
// different conversations, and subtracting one from the other gives a number
// that is not an overhead.
//
// Two figures are outside it, for two different reasons, and the difference
// between the reasons is worth stating because only one of them is about the
// fixture. The request count is outside it however it was counted: the pipelined
// cell exists precisely so that a client writing one command per key meets a
// caller of this library sending one batch, so a cell that refused two different
// request counts would refuse the row it was written for. The round trips and
// the bytes are outside it only where the fixture says its arms charged them
// from their own call sites rather than learning them, because two arms of this
// shape charge one wait for one operation and one model for one message, and an
// assertion that this repository's arithmetic agrees with itself is a check
// nothing either arm did could fail. Both are printed beside the overhead
// instead, the charged ones under names that say what they are.
//
// Three of the figures are compared as rates rather than as totals, because the
// framework gives the two arms their own iteration counts and an arm that ran
// more operations waited, moved and found proportionately more. The connection
// count is compared as a total, because a pool compared as a rate would let an
// arm that opened twice the connections agree with one that ran half as long.
// What makes the total legitimate is enforced rather than assumed: this comment
// used to say that an arm's pool is what it is however long the arm ran, which
// is false for a client that dials when it is first asked for work, so
// [runRemoteArm] now opens an arm's connections before the timer starts, holds
// the count it proved there and refuses an arm whose count moves while it is
// being timed. The figure is therefore a property of the arm's pool and not of
// how long the arm ran, on every client rather than on the eager ones.
func (o RemoteOverhead) SameConversation() error {
	// did and of read as one sentence around each figure, so that a failure
	// names what diverged in the words the column carries.
	type figure struct {
		did, of      string
		raw, adapter uint64
	}
	var figures []figure
	if o.Seam.ComparesRoundTrips() {
		waits := figure{"waited for the backend", "times", o.Raw.Counts.RoundTrips, o.Adapter.Counts.RoundTrips}
		figures = append(figures, waits)
	}
	figures = append(figures,
		figure{"found", "keys", uint64(o.Raw.Found), uint64(o.Adapter.Found)},
		figure{"moved", "bytes of value", uint64(o.Raw.Bytes), uint64(o.Adapter.Bytes)})
	for _, f := range figures {
		if !remoteSameRate(f.raw, o.Raw.Ops, f.adapter, o.Adapter.Ops) {
			return fmt.Errorf("the raw arm %s %d %s over %d operations and the adapter arm %d %s over %d",
				f.did, f.raw, f.of, o.Raw.Ops, f.adapter, f.of, o.Adapter.Ops)
		}
	}
	if o.Seam.ComparesWireBytes() && o.Params.ArmsIssueTheWorkAlike() &&
		!remoteSameByteRate(o.Raw.Counts.WireBytes, o.Raw.Ops, o.Adapter.Counts.WireBytes, o.Adapter.Ops,
			o.Raw.Counts.Connections) {
		return fmt.Errorf("the raw arm put %d bytes on the wire over %d operations and the adapter arm %d over %d",
			o.Raw.Counts.WireBytes, o.Raw.Ops, o.Adapter.Counts.WireBytes, o.Adapter.Ops)
	}
	if o.Seam.ComparesConnections() && o.Raw.Counts.Connections != o.Adapter.Counts.Connections {
		return fmt.Errorf("the raw arm used %d connections and the adapter arm %d",
			o.Raw.Counts.Connections, o.Adapter.Counts.Connections)
	}
	return nil
}

// remoteSameRate reports whether two arms produced one figure at the same rate
// per operation.
//
// It cross-multiplies rather than dividing, so that two arms whose iteration
// counts differ are compared exactly. Two arms holding one conversation at an
// awkward rate, three waits for every seven operations over two different
// iteration counts, would agree after a division only as far as a float64
// rounds, and a gate that is right to within a rounding error is a gate nobody
// can read the failures of. The product is taken in two words, which no run of
// a benchmark can overflow.
func remoteSameRate(a uint64, aOps int64, b uint64, bOps int64) bool {
	if aOps <= 0 || bOps <= 0 {
		return false
	}
	ahi, alo := bits.Mul64(a, uint64(bOps))
	bhi, blo := bits.Mul64(b, uint64(aOps))
	return ahi == bhi && alo == blo
}

// remoteWireSlackPerConnection is how far two arms' wire-byte totals may differ
// per connection before the cell is refused.
//
// The other three figures are counts of things an operation does, so they are
// compared exactly: an arm that issued one more request per operation issued a
// different conversation. Bytes are not only that. A client puts traffic on a
// connection that belongs to the connection rather than to any operation: a
// handshake, a client library naming itself, and on a cluster a topology read
// and the occasional redirection. That traffic does not scale with the
// iteration count, so an exact comparison of rates fails the longer the arms
// run, which is the opposite of what a gate should do.
//
// A cluster cell was refused for thirty-six bytes across fifty-five thousand
// operations, a divergence in the seventh decimal place, while it published
// figures that agreed to a tenth of a byte per operation. An allowance per
// connection is the shape of the traffic being allowed for, and a kibibyte
// covers a handshake, a client naming itself and a topology read for a small
// cluster with room to spare.
//
// It was four kibibytes first, which is generous to the point of being useless:
// a suite's own test of the gate, pinned to twenty iterations, could not make
// two arms differ by that much however differently they were configured, so the
// number that was meant to tolerate a handshake was tolerating a different
// conversation. The evidence it has to cover is small: the cluster cell that
// provoked this differed by thirty-six bytes over sixteen connections, and a
// short step of a ramp over three differed by six hundred.
const remoteWireSlackPerConnection = 1 << 10

// The share that used to bound that allowance is gone, and why it went is worth
// keeping, because the two bounds could not both be satisfied.
//
// It capped the allowance at a fraction of what the rate predicted, so that an
// absolute number of bytes could not swallow a whole short cell. That is a real
// danger and the cap addressed it, but on a short run the cap falls below what
// the connections can explain: a hundred-operation step over three connections
// was refused for six hundred bytes, which is one topology read and less than a
// twentieth of what three handshakes may cost. The two requirements are
// irreconcilable there, and no choice of numbers reconciles them, because the
// question itself has no answer at that size: six hundred bytes of connection
// traffic and six bytes an operation of real difference are the same six hundred
// bytes.
//
// So the comparison now says when it cannot decide, rather than deciding
// wrongly in either direction. See [remoteSameByteRate].

// remoteSameByteRate reports whether two arms put bytes on the wire at the same
// rate per operation, within the allowance a connection's own traffic needs.
//
// It works in the adapter arm's terms: what the raw arm's rate would have put on
// the wire over the adapter arm's operations, against what the adapter arm
// actually put there. The multiplication is done in two words and the division
// brings it back to one, so nothing rounds before the comparison and the
// allowance is the only tolerance there is.
func remoteSameByteRate(a uint64, aOps int64, b uint64, bOps int64, conns uint64) bool {
	if aOps <= 0 || bOps <= 0 {
		return false
	}
	// What the two arms are allowed to differ by is what their connections can
	// explain, and nothing else bounds it. A short invocation therefore refuses
	// nothing, which is the right answer rather than a concession: the
	// framework's warm-up call and the first steps of the iteration ramp carry
	// too few operations for a rate to mean anything, and a difference that
	// only a long run can show is one a long run does show, because the
	// allowance stays where it is while the difference grows with the
	// operations.
	slack := remoteWireSlackPerConnection * max(conns, 1)
	hi, lo := bits.Mul64(a, uint64(bOps))
	if hi >= uint64(aOps) {
		// The quotient would not fit in a word, which no run of a benchmark
		// reaches. Refusing is the safe answer and says so by failing the cell.
		return false
	}
	expected, _ := bits.Div64(hi, lo, uint64(aOps))
	if b > expected {
		return b-expected <= slack
	}
	return expected-b <= slack
}

// remoteSpot is where in the framework's sequence of calls one call of an arm's
// body fell.
//
// The framework calls a benchmark's body more than once and prints a row for
// the last of those calls. It calls every body once at an iteration count of
// one before it launches the measured run; it calls a body that counts its
// iterations with b.N again for every step of the iteration ramp; and it does
// the whole of that again, on a benchmark of its own, for each repeat the count
// asks for. A figure recorded without saying which call produced it is a figure
// about an unknown amount of work, which is how a warm-up of one operation came
// to be compared with a measurement of thousands.
type remoteSpot struct {
	// execution is which repeat the call belongs to, counted in the order the
	// framework ran them.
	execution int
	// call is which call of that repeat it is, so that the call an arm was
	// warmed up by is held against the call the other arm was warmed up by.
	call int
}

// remoteRamp records what each call of one arm's body measured and where it
// fell, so that the two arms of a cell can be compared call by call.
//
// The repeat count belongs to each leaf sub-benchmark rather than to the cell,
// so the raw arm runs every repeat it is asked for before the adapter arm runs
// its first. Pairing by position is what is left once that is understood: the
// arms cannot be interleaved, but the calls the framework made of one can be
// held against the calls it made of the other.
//
// Executions are told apart by the benchmark the call was made on. The
// framework builds a benchmark for each repeat and calls the body on it for
// every step of that repeat's ramp, so two calls sharing a benchmark are one
// execution and two calls that do not are two.
type remoteRamp struct {
	// calls holds what every call of every execution measured, in the order the
	// framework made them.
	calls [][]RemoteArmResult
	// execution is which execution each benchmark the framework used is.
	execution map[*testing.B]int
}

// record files what one call measured and answers where in the sequence it
// fell.
func (r *remoteRamp) record(b *testing.B, res RemoteArmResult) remoteSpot {
	if r.execution == nil {
		r.execution = make(map[*testing.B]int)
	}
	at, seen := r.execution[b]
	if !seen {
		at = len(r.calls)
		r.execution[b] = at
		r.calls = append(r.calls, nil)
	}
	r.calls[at] = append(r.calls[at], res)
	return remoteSpot{execution: at, call: len(r.calls[at]) - 1}
}

// executions is how many repeats of this arm the framework has run.
func (r *remoteRamp) executions() int { return len(r.calls) }

// beside returns what this arm measured at the same place as the call the spot
// names, and the row it published for the same execution.
//
// The two answers are for the two different questions a cell asks of a pair.
// Whether the arms did the same work is asked of calls the framework made in
// the same place, because a warm-up and a measured run are not the same amount
// of work; where the ramps are of different lengths the last call of the
// execution stands in, which is a full-length call held against a full-length
// call. What the adapter cost is asked of the rows a reader sees, so it is
// differenced against the last call of the execution, which is the raw row the
// framework printed for this repeat.
func (r *remoteRamp) beside(s remoteSpot) (compare, row RemoteArmResult, ok bool) {
	if s.execution < 0 || s.execution >= len(r.calls) || len(r.calls[s.execution]) == 0 {
		return RemoteArmResult{}, RemoteArmResult{}, false
	}
	calls := r.calls[s.execution]
	return calls[min(s.call, len(calls)-1)], calls[len(calls)-1], true
}

// RunRemoteCell runs one cell of the shape and returns the overhead it
// computed from the two arms.
//
// The raw arm runs first and the adapter arm second, as two sub-benchmarks of
// this one, so that both are measured inside one run from one preparation. The
// adapter's row carries the overhead and the delta against section 3's
// target; both rows carry the four seam figures.
//
// Which call of which arm a figure came from is the whole of the pairing here,
// and an earlier draft of this comment had it wrong: it said the framework's
// repeat count alternates the arms. It does not. The count belongs to each leaf
// sub-benchmark, so the raw arm runs every repeat before the adapter arm runs
// its first, and each of those repeats is several calls of the body, the first
// of them a warm-up of one iteration. A cell that kept one result per arm kept
// the last call of the last repeat, compared every adapter call against it, and
// so held a warm-up of one operation against a measurement of thousands and
// subtracted one raw sample from every adapter sample. Both arms' calls are
// therefore recorded as [remoteRamp] records them: the equivalence gate holds
// an adapter call against the raw call the framework made in the same place,
// and the overhead printed beside an adapter row is against the raw row of that
// row's own repeat.
//
// It returns the overhead as well as reporting it so that a test can decide
// that the shape computed one, which is the only way to check the arithmetic
// of a benchmark without running a campaign.
//
// A cell it cannot compare is refused rather than reported. The row fails, the
// arm the cell did not accept is left at its zero value so that nothing can
// read a refused pair as a comparison, and the reason is carried out in the
// returned overhead so that a test can drive the refusal from the failing side
// and read which gate made it.
//
// Nothing on the way to a refusal stops the goroutine. The two refusals this
// function makes itself fail the row with b.Error, and the arms and the
// preparation return their reasons for the caller to record. A fatal call
// unwinds the goroutine the benchmark runs on, so the assignment of the value
// returned here would never run in the caller and the reason would reach
// nobody, which is the state this field exists to prevent. Two things are
// still not carried here and show only as a failed or a skipped row: the setup
// guard of [Setup], which is the budget's refusal of the cell rather than the
// shape's, and the skip a parallel cell takes on a machine with fewer
// processors than a benchmark may use, which is not a refusal at all.
func RunRemoteCell(b *testing.B, p RemoteParams, f RemoteFixture) RemoteOverhead {
	b.Helper()
	ov := RemoteOverhead{Params: p, Seam: f.Seam}
	if err := p.Check(); err != nil {
		ov.Refused = err
		b.Error(err)
		return ov
	}
	if f.Raw == nil || f.Adapter == nil {
		ov.Refused = errors.New("the shape needs both arms: a cell with one is not a comparison")
		b.Error(ov.Refused)
		return ov
	}
	if cpus := runtime.NumCPU(); remoteNeedsMoreProcessors(p, cpus) {
		b.Skipf("the cell runs %d goroutines on the %d processors a benchmark may take, and this machine has %d",
			p.Parallel, MaxProcs, cpus)
		return ov
	}
	var raw, adapter remoteRamp
	b.Run("arm="+RemoteRawArm, func(b *testing.B) {
		r, err := runRemoteArm(b, p, f.Seam, f.Raw)
		reportRemoteArm(b, r, f.Seam)
		if err != nil {
			ov.Refused = fmt.Errorf("the %s arm: %w", RemoteRawArm, err)
			b.Fatal(ov.Refused)
			return
		}
		raw.record(b, r)
		// The last call of the last repeat, which is the row the framework
		// prints last and the counterpart of the adapter call recorded below.
		ov.Raw = r
	})
	if ov.Refused != nil {
		// The second arm is not run. It would be timed against nothing, and
		// its own equivalence gate would report the missing arm rather than
		// what the first arm actually did, which is the reason a reader needs.
		return ov
	}
	b.Run("arm="+RemoteAdapterArm, func(b *testing.B) {
		r, err := runRemoteArm(b, p, f.Seam, f.Adapter)
		reportRemoteArm(b, r, f.Seam)
		if err != nil {
			ov.Refused = fmt.Errorf("the %s arm: %w", RemoteAdapterArm, err)
			b.Fatal(ov.Refused)
			return
		}
		at := adapter.record(b, r)
		beside, row, ok := raw.beside(at)
		if !ok {
			ov.Refused = fmt.Errorf("the framework ran the %s arm for %d repeats and this call of the %s arm belongs to its %d, "+
				"so there is no call of the first arm to hold this one against",
				RemoteRawArm, raw.executions(), RemoteAdapterArm, at.execution+1)
			b.Fatal(ov.Refused)
			return
		}
		// Against the call the framework made in the same place on the other
		// arm, so that a warm-up meets a warm-up and a full-length call meets
		// one that also ran to the bench time.
		pair := RemoteOverhead{Params: p, Raw: beside, Adapter: r, Seam: f.Seam}
		if err := pair.SameWork(); err != nil {
			// The arm is not recorded. A pair the equivalence gate refused is
			// two timings of different work, and a caller that read them as an
			// overhead would be subtracting one from the other.
			ov.Refused = fmt.Errorf("the two arms are not comparable: %w", err)
			b.Fatal(ov.Refused)
			return
		}
		ov.Adapter = r
		// The overhead is the difference between two rows a reader sees: the
		// adapter row this call is about to be printed as, and the raw row the
		// framework printed for the same repeat. A call the framework prints no
		// row for reports figures the next call's reset clears.
		reportRemoteOverhead(b, RemoteOverhead{Params: p, Raw: row, Adapter: r, Seam: f.Seam})
	})
	return ov
}

// remoteNeedsMoreProcessors reports whether a machine with so many processors
// cannot run the cell.
//
// A parallel cell starts one goroutine per processor times the parallelism it
// is given and the shape pins the processor count to [MaxProcs], so a machine
// with fewer processors than that cap cannot start the goroutines the cell is
// named for, and a row attributed to a width it did not run is worse than a
// row nobody has. The count is an argument rather than a reading taken here,
// because a decision a cell makes from the machine it happens to be on is one
// no test on that machine can drive from both sides.
func remoteNeedsMoreProcessors(p RemoteParams, cpus int) bool {
	return p.Parallel > 1 && cpus < MaxProcs
}

// runRemoteArm prepares one arm, times it and checks what it did.
//
// Everything before the timed region is inside the setup guard: opening the
// client, taking one handle per goroutine, populating the keyspace through
// those handles, taking the sample, building the trace and opening the
// connections. The connections are opened before the loop because a connection
// opened inside it would put a dial in the middle of a measurement of an
// operation, and counted as the cell's because opening them is part of what
// running the cell costs.
//
// Taking a handle is not what opens a connection, which is the half of that
// rule a campaign found missing. A handle is whatever the client gives one
// goroutine, and for a client whose handle is a counter over a shared pool it
// opens nothing at all, so the pool dialled inside the timed region: the
// handshakes were in the bytes the cell reported and the dials were in its
// time. The preparation therefore reads one key through every handle, all of
// them at once, until the arm's connection count stops moving, and what each
// handle counted by then is held so that the timed region reports what it
// counted after it. An arm whose count has not settled by then, or whose count
// moves while it is being timed, is refused rather than published, which is
// what makes the count the two arms are compared on a property of the pool
// rather than of how long the arm ran.
//
// A cell of one goroutine counts its iterations with the framework's loop, so
// its preparation runs once; a parallel cell counts them with the iteration
// ramp, which runs the preparation again on every step, and the two guards
// differ accordingly.
//
// Nothing here fails the cell. What it cannot prepare, cannot finish or
// decides against the arm is returned, and the caller records the reason
// beside the two arms before failing the row, so that each of these refusals
// can be driven from the failing side by a test rather than only by reading
// this function. A preparation that failed leaves the steps after it undone,
// which is why its reason is returned before anything reads what it built.
func runRemoteArm(b *testing.B, p RemoteParams, seam RemoteSeam, open func(context.Context) (RemoteClient, error)) (RemoteArmResult, error) {
	b.Helper()
	ctx := context.Background()

	var (
		client  RemoteClient
		control RemoteConn
		conns   []RemoteConn
		counted []RemoteCounts
		keys    []string
		absent  []string
		step    func(context.Context, RemoteConn, int) (int, int, error)
		res     RemoteArmResult
		err     error
	)
	prepare := func() {
		start := time.Now()
		defer func() { res.Setup = time.Since(start) }()
		if p.Parallel > 1 {
			// The processor count is pinned before anything else, because the
			// parallel loop starts one goroutine per processor times the
			// parallelism it is given and the count in the cell's name is what
			// that arithmetic has to come to. The restore is a cleanup rather
			// than a defer, so that it runs on every way out of the cell
			// including a failure inside this closure.
			//
			// On a run made without the runner, the framework stamps its own
			// suffix on the name from the process's processor count at start,
			// so such a row can end in a larger number than this cell ran on.
			// The goroutine count in the path is the cell's, the suffix is the
			// framework's, and under the runner at its default the two agree
			// because the runner passes this same cap. A run given more with
			// -procs names every cell with its own count, so this cell's
			// suffix, and the gomaxprocs parameter the summary takes from it,
			// then say more processors than the cell ran on.
			prev := runtime.GOMAXPROCS(MaxProcs)
			b.Cleanup(func() { runtime.GOMAXPROCS(prev) })
		}
		if client, err = open(ctx); err != nil {
			err = fmt.Errorf("opening the arm: %w", err)
			return
		}
		b.Cleanup(func() {
			if cerr := client.Close(); cerr != nil {
				b.Error("closing the arm: ", cerr)
			}
		})
		keys, absent = remoteKeySet(), remoteAbsentKeys()
		values := Params{ValueLen: p.ValueLen}.Values()
		control = client.Conn()
		conns = make([]RemoteConn, p.Parallel)
		for i := range conns {
			conns[i] = client.Conn()
		}
		// Before the handles are worked rather than after, because working one
		// handle from every goroutine at once is exactly what a client that
		// answered them all with one handle cannot survive. The population is
		// the first thing that works them, so the check is taken before it
		// rather than before the rounds that follow.
		if err = remoteHandlesAreOwn(control, conns); err != nil {
			return
		}
		if err = remotePopulate(ctx, conns, keys, values); err != nil {
			err = fmt.Errorf("populating through the arm: %w", err)
			return
		}
		if res.Before, err = remoteTakeWitness(ctx, control, keys, absent); err != nil {
			err = fmt.Errorf("sampling the arm before the timed region: %w", err)
			return
		}
		trace := NewTrace(Uniform, len(keys), remoteTraceLen)
		step = remoteStepper(p, keys, absent, values, remoteBatches(p, keys, trace), trace)
		if err = remoteOpenTheConnections(ctx, client, conns, keys); err != nil {
			return
		}
		counted = make([]RemoteCounts, len(conns))
		for i, c := range conns {
			counted[i] = c.Counts()
		}
	}
	switch {
	case p.Parallel > 1:
		Setup(b, prepare)
	default:
		SetupOnce(b, prepare)
	}
	if err != nil {
		return res, err
	}

	b.ReportAllocs()
	var before, after runtime.MemStats
	b.StopTimer()
	runtime.ReadMemStats(&before)
	transportBefore := client.Transport()
	b.StartTimer()
	var loopErr error
	switch p.Parallel {
	case 1:
		loopErr = runRemoteSerial(b, step, conns[0], counted[0], &res)
	default:
		loopErr = runRemoteParallel(b, p, step, conns, counted, &res)
	}
	b.StopTimer()
	transportAfter := client.Transport()
	runtime.ReadMemStats(&after)
	res.Elapsed = b.Elapsed()
	res.Allocs = after.Mallocs - before.Mallocs
	// What the client counted for itself is added to what the handles counted,
	// so that each figure is counted in one place or in the other and never in
	// both. It is added before the loop's own error is answered with, because
	// a refused arm's figures are what say why it was refused.
	res.Counts = res.Counts.Add(remoteTransportCounts(transportBefore, transportAfter))
	if loopErr != nil {
		return res, loopErr
	}
	if cerr := remoteConnectionsHeld(transportBefore, transportAfter); cerr != nil {
		return res, cerr
	}

	if res.After, err = remoteTakeWitness(ctx, control, keys, absent); err != nil {
		return res, fmt.Errorf("sampling the arm after the timed region: %w", err)
	}
	if derr := res.Before.Disagreement(res.After); derr != nil {
		return res, fmt.Errorf("the arm answered differently after its timed region than before it: %w", derr)
	}
	if werr := res.Work(p, seam); werr != nil {
		return res, werr
	}
	return res, nil
}

// remoteTransportCounts turns two readings of an arm's transport into what the
// cell adds to what its handles counted.
//
// The bytes are a difference and the connections are a total, and the two are
// treated differently because they mean different things. What a socket carried
// while the cell was being timed is the cell's work, and an arm whose byte
// figure also held the thousand keys its preparation wrote would report a
// per-operation figure that fell as the iteration ramp grew. A connection is
// the other way round: one dialled to populate the keyspace is one the timed
// region then used, so an arm that reported only what it happened to dial after
// the timer started would usually report none at all.
//
// The total taken is the one proven before the timer started rather than the
// one read after it. They are the same number, because [remoteConnectionsHeld]
// refuses an arm whose count moved in between, and taking the earlier of the
// two is what says which of them the figure is: the pool the cell ran on, read
// where the shape had just finished opening it.
func remoteTransportCounts(before, after RemoteTransport) RemoteCounts {
	return RemoteCounts{Connections: before.Connections, WireBytes: after.Bytes - before.Bytes}
}

// remoteWarmRounds is how many rounds of one read for each of a cell's
// goroutines the shape runs while it waits for an arm's connections to be open.
//
// One round is what opens them: every goroutine's handle is given a read at the
// same moment, and a pool that dials when a caller asks it for work has a
// caller for each of its connections at that moment. The round after it is what
// proves they are open, because a client whose count rises again has dialled
// for the work rather than for its callers. The third is the margin for a pool
// that did not have every goroutine in flight at once on the first, and there
// is no fourth: a client still dialling by then is one this shape cannot
// measure, and each further round is another round of connections opened on a
// machine whose ephemeral ports a campaign has already exhausted once.
//
// A read rather than the cell's own operation is also what leaves room for
// three of them. [remoteWorkEveryHandle] says why the round is a read, and this
// number is what that choice makes affordable: three rounds of a batch of a
// hundred keys would charge every preparation for hundreds of reads per
// goroutine that no timed region performs.
const remoteWarmRounds = 3

// remoteOpenTheConnections reads one key through every handle until the arm's
// connection count settles, before the timer starts.
//
// It is the rule the shape needed and did not have. The cell takes one handle
// per goroutine before its loop so that no dial lands inside a measurement, and
// for a client whose handle accessor opens nothing that achieves nothing: the
// sockets are dialled by the first operations instead, which are inside the
// timed region. Their handshakes land in the cell's wire byte window and their
// time lands in its figure, and the connection count then says how long the arm
// ran rather than how wide its pool is.
//
// The count is read from the client between rounds rather than taken on trust,
// because everything after this rests on it: the figure the two arms are
// compared on, the bytes the cell attributes to its operations, and the refusal
// [remoteConnectionsHeld] makes. An arm whose count has not settled by the last
// round is refused here, with its counts named, because a client that opens a
// connection for every operation cannot be measured by a shape that opens them
// beforehand, and a row that reported its dialling as a pool would be a row a
// reader could not attribute.
func remoteOpenTheConnections(ctx context.Context, client RemoteClient, conns []RemoteConn, keys []string) error {
	opened := client.Transport().Connections
	started, rounds := opened, 0
	for range remoteWarmRounds {
		if err := remoteWorkEveryHandle(ctx, conns, keys); err != nil {
			return fmt.Errorf("opening the arm's connections before its timed region: %w", err)
		}
		rounds++
		settled := client.Transport().Connections
		if settled == opened {
			return nil
		}
		opened = settled
	}
	return fmt.Errorf("the arm's client had opened %d connections before the shape worked its handles and %d after %d rounds of "+
		"one read for each of the cell's %d goroutines, so it opens them for the work rather than for its callers and the "+
		"connections its timed region would use cannot be opened before the timer starts",
		started, opened, rounds, len(conns))
}

// remoteWorkEveryHandle reads one key through every handle, all of them at the
// same moment.
//
// At the same moment rather than one after another, because a pool opens a
// connection for a caller that finds none free, and a round that worked the
// handles in turn would find the one connection the round before it opened and
// would prove nothing about a cell of many goroutines.
//
// One read rather than the cell's own operation, because what opens a
// connection is a caller asking the client for anything at all, and the cell's
// operation may be a batch of a hundred keys the preparation would then be
// charged for on every round. The key is the one this handle's goroutine reads
// first, and it has to be found: an arm whose handles cannot read the
// population it just wrote is refused here rather than part way through a
// measurement.
//
// Each goroutine writes its own slot and nothing else, so the round needs no
// lock, and every failure is carried out rather than the first, because an arm
// that could not answer here is about to be refused and the reason a reader
// wants is what its handles said.
func remoteWorkEveryHandle(ctx context.Context, conns []RemoteConn, keys []string) error {
	var wg sync.WaitGroup
	failed := make([]error, len(conns))
	for i, c := range conns {
		wg.Go(func() {
			key := keys[(i*remoteGoroutineStride)%len(keys)]
			_, found, err := c.Get(ctx, key)
			switch {
			case err != nil:
				failed[i] = err
			case !found:
				failed[i] = fmt.Errorf("the handle of goroutine %d read %s and the population it wrote does not have it", i, key)
			}
		})
	}
	wg.Wait()
	return errors.Join(failed...)
}

// remoteConnectionsHeld reports whether the arm held the connections it opened
// before its timed region, or why it did not.
//
// The count the cell reports and the two arms are compared on is the one proven
// before the timer started, so a count that moved while the arm was being timed
// is a figure about something the cell cannot see: the dials are inside the time
// the row reports and the handshakes are inside its bytes. Such an arm fails
// rather than publishes, which is the only form of this rule a suite cannot meet
// quietly, and it is the one section 8 asks for.
//
// A count that fell is refused by the same sentence. The shape asks a client how
// many connections it has opened since the arm was opened, which never falls, so
// a client whose answer falls is answering with what is open now, and a figure
// of what is open now is not the one either arm is being held to.
func remoteConnectionsHeld(before, after RemoteTransport) error {
	if before.Connections == after.Connections {
		return nil
	}
	return fmt.Errorf("the arm's client had opened %d connections before its timed region and %d after it, so it dialled inside "+
		"the measurement or it answers with what is open now; the shape opens an arm's connections before the timer starts and "+
		"holds the count it proved there", before.Connections, after.Connections)
}

// remoteHandlesAreOwn reports whether the arm gave each goroutine a handle of
// its own, or why it did not.
//
// Section 9 forbids a shared counter on a path being measured, and this is
// the half of that rule a program can decide. A client that answers every call
// with one handle has one set of counters behind the whole cell: every
// goroutine would be writing to them while they were being timed, each would
// then read the whole cell's totals as though they were its own, and the
// preparation's own requests would be inside the figures the timed region
// reports. The handle the preparation takes is checked with them for the last
// of those reasons.
//
// What it cannot decide is a client whose handles are distinct objects sharing
// one counter behind them, which reads the same from here, or one whose handle
// is a value of a type that cannot be compared. Both are a thing a reader of a
// driver's fixture judges, and the shape says so rather than reporting a check
// it did not make.
func remoteHandlesAreOwn(control RemoteConn, conns []RemoteConn) error {
	seen := make(map[RemoteConn]string, len(conns)+1)
	for i, c := range append([]RemoteConn{control}, conns...) {
		t := reflect.TypeOf(c)
		if t == nil || !t.Comparable() {
			continue
		}
		who := "goroutine " + strconv.Itoa(i-1)
		if i == 0 {
			who = "the preparation"
		}
		if first, ok := seen[c]; ok {
			return fmt.Errorf("the arm gave %s and %s the same handle, and the four figures of section 10 "+
				"are counted for one goroutine at a time or are counted for none", first, who)
		}
		seen[c] = who
	}
	return nil
}

// runRemoteSerial times a cell of one goroutine.
//
// An operation that failed ends the loop and is answered with rather than
// failed on, so that the caller records why the cell was refused. Leaving the
// loop early is what the framework allows a benchmark that is about to be
// failed, and the caller fails it.
//
// What the handle counted before the loop is subtracted rather than reported,
// because the preparation worked this handle to open the arm's connections and
// those operations are not the cell's.
func runRemoteSerial(b *testing.B, step func(context.Context, RemoteConn, int) (int, int, error), conn RemoteConn, counted RemoteCounts, res *RemoteArmResult) error {
	b.Helper()
	ctx := context.Background()
	i := 0
	for b.Loop() {
		found, bytes, err := step(ctx, conn, i)
		if err != nil {
			res.Counts = conn.Counts().since(counted)
			return err
		}
		res.Found += int64(found)
		res.Bytes += int64(bytes)
		res.Ops++
		i++
	}
	res.Counts = conn.Counts().since(counted)
	return nil
}

// runRemoteParallel times a cell of several goroutines.
//
// Each goroutine takes the connection at its own slot, keeps its own totals
// and merges them once when it is done, so that the timed path holds no shared
// counter. What its handle had counted when the preparation ended is
// subtracted, because the preparation worked every handle to open the arm's
// connections and those operations are not the cell's. An operation that failed stops that goroutine's accumulation and is
// carried out through the merge, because the framework's failure methods may
// not be called from a goroutine it did not start and a panic would take the
// process down with a reason no caller could record. Nothing of that is on the
// measured path: no flag is read inside the loop, and a goroutine that has
// stopped accumulating drains its share of the iterations after leaving it.
//
// It answers with the count the loop actually ran when that is not the count
// the cell is named for, rather than failing here, so that the caller records
// why before it fails: a row whose goroutine count is not the one in its name
// is a measurement nobody can attribute.
func runRemoteParallel(b *testing.B, p RemoteParams, step func(context.Context, RemoteConn, int) (int, int, error), conns []RemoteConn, counted []RemoteCounts, res *RemoteArmResult) error {
	b.Helper()
	ctx := context.Background()
	var (
		mu      sync.Mutex
		slot    int
		started int
		stepErr error
	)
	b.SetParallelism(p.Parallel / MaxProcs)
	b.RunParallel(func(pb *testing.PB) {
		mu.Lock()
		mine := slot
		slot++
		mu.Unlock()
		if mine >= len(conns) {
			// The loop is drained rather than abandoned, because the framework
			// requires every goroutine to run it to completion, and the cell
			// fails below where the count can be named.
			for pb.Next() {
			}
			return
		}
		conn := conns[mine]
		// A prime offset, so that the goroutines do not walk the trace in step,
		// and the one the rounds that opened this handle's connection read at.
		i := mine * remoteGoroutineStride
		var (
			ops, found, bytes int64
			failed            error
		)
		for pb.Next() {
			f, n, err := step(ctx, conn, i)
			if err != nil {
				failed = err
				break
			}
			found += int64(f)
			bytes += int64(n)
			ops++
			i++
		}
		if failed != nil {
			// Drained for the same reason the unhandled goroutine above is
			// drained, and nothing is measured by it: the cell is about to be
			// refused with the reason recorded below.
			for pb.Next() {
			}
		}
		counts := conn.Counts().since(counted[mine])
		mu.Lock()
		res.Ops += ops
		res.Found += found
		res.Bytes += bytes
		res.Counts = res.Counts.Add(counts)
		if failed != nil && stepErr == nil {
			stepErr = failed
		}
		started++
		mu.Unlock()
	})
	if stepErr != nil {
		return stepErr
	}
	if started != p.Parallel {
		return fmt.Errorf("the cell is named for %d goroutines and the loop ran %d", p.Parallel, started)
	}
	return nil
}

// remoteTraceLen is how many steps a cell's access trace holds before it
// repeats. It is a power of two so that a step indexes it with a mask, and
// large enough that a cell of this length does not read one key hot.
const remoteTraceLen = 1 << 12

// remoteGoroutineStride is how far apart in the access trace the goroutines of
// a parallel cell start.
//
// It is a prime, so that the goroutines do not walk the trace in step and the
// backend is not asked for one key by all of them at once. The rounds that open
// an arm's connections read a key at the same offset, so that no two handles
// are opened by a read of one key either.
const remoteGoroutineStride = 977

// remoteBatchRing is how many distinct key slices a batch or pipelined cell
// cycles through.
//
// The slices are built before the timed region because building one inside it
// would measure the building. A ring rather than one slice, so that no arm can
// be answering from whatever it kept from the previous iteration.
const remoteBatchRing = 64

// remoteKeySet returns the keys a cell populates.
func remoteKeySet() []string {
	out := make([]string, RemoteKeys)
	for i := range out {
		out[i] = MakeKey(i, RemoteKeyLen)
	}
	return out
}

// remoteAbsentKeys returns as many keys again that the population does not
// hold, which is what the miss cell reads and what half of the sample checks
// is still absent.
func remoteAbsentKeys() []string {
	out := make([]string, RemoteKeys)
	for i := range out {
		out[i] = MakeKey(RemoteKeys+i, RemoteKeyLen)
	}
	return out
}

// remoteBatches builds the ring of key slices a batch or pipelined cell walks.
//
// The keys of one slice are distinct, because a backend given the same key
// twice in one request may answer it once, and a cell whose batch of a hundred
// carried forty distinct keys would be measuring a batch of forty.
func remoteBatches(p RemoteParams, keys []string, t Trace) [][]string {
	if p.Op != RemoteBatch && p.Op != RemotePipeline {
		return nil
	}
	out := make([][]string, remoteBatchRing)
	for i := range out {
		batch := make([]string, p.Keys)
		start := t.At(i)
		for j := range batch {
			batch[j] = keys[(start+j)%len(keys)]
		}
		out[i] = batch
	}
	return out
}

// remotePopulate writes the keyspace through the arm's own handles, so that
// both arms see a store each of them wrote and neither is reading something
// the other put there in a different shape.
//
// It writes through the handles the cell will run on, one goroutine to a
// handle, which is the contract a fixture is written to: a handle belongs to
// one goroutine and counts into counters nothing else writes to. The width is
// the cell's goroutine count capped at [RemotePopulateWidth], and
// [RemotePopulateWidth] says why the cap is where it is. A cell of one
// goroutine therefore writes the keyspace exactly as it always did.
//
// What the handles count here is the preparation's and not the cell's. The cell
// holds what each of them had counted once the preparation was over and reports
// what they counted after that, so these writes are outside every figure the
// timed region publishes.
//
// Each goroutine walks the keys at the width's stride and writes its own slot
// of the failures, so the population needs no lock and the key a value is
// written under is the one a sequential pass would have written it under.
func remotePopulate(ctx context.Context, conns []RemoteConn, keys []string, values [][]byte) error {
	width := min(len(conns), RemotePopulateWidth)
	if width <= 1 {
		for i, k := range keys {
			if err := conns[0].Set(ctx, k, values[i%len(values)]); err != nil {
				return err
			}
		}
		return nil
	}
	var wg sync.WaitGroup
	failed := make([]error, width)
	for w := range width {
		wg.Go(func() {
			for i := w; i < len(keys); i += width {
				if err := conns[w].Set(ctx, keys[i], values[i%len(values)]); err != nil {
					failed[w] = err
					return
				}
			}
		})
	}
	wg.Wait()
	return errors.Join(failed...)
}

// remoteTakeWitness reads the sample the arm is verified on.
//
// It reads present keys and absent ones, whatever the cell's operation is, so
// that the sample says the store holds what it was given and does not hold
// what it was not, on every cell rather than only on the read cells.
func remoteTakeWitness(ctx context.Context, c RemoteConn, keys, absent []string) (RemoteWitness, error) {
	out := make(RemoteWitness, 0, 2*RemoteWitnessKeys)
	for _, set := range [][]string{keys, absent} {
		for i := 0; i < RemoteWitnessKeys && i < len(set); i++ {
			n, found, err := c.Get(ctx, set[i])
			if err != nil {
				return nil, err
			}
			out = append(out, RemoteOutcome{Key: set[i], Found: found, Bytes: n})
		}
	}
	return out, nil
}

// remoteStepper returns the function one iteration of a cell performs.
//
// The operation is decided once, before the timed region, rather than by a
// switch inside it. Both arms pay the same indirect call, so it cannot bias
// the comparison, and it keeps the loop to the operation and the arithmetic
// that counts it.
func remoteStepper(p RemoteParams, keys, absent []string, values [][]byte, batches [][]string, t Trace) func(context.Context, RemoteConn, int) (int, int, error) {
	switch p.Op {
	case RemoteHit:
		return func(ctx context.Context, c RemoteConn, i int) (int, int, error) {
			key := keys[t.At(i)]
			n, found, err := c.Get(ctx, key)
			if err != nil {
				return 0, 0, err
			}
			if !found {
				return 0, 0, fmt.Errorf("the hit cell read %s and the store did not have it", key)
			}
			return 1, n, nil
		}
	case RemoteMiss:
		return func(ctx context.Context, c RemoteConn, i int) (int, int, error) {
			key := absent[t.At(i)]
			n, found, err := c.Get(ctx, key)
			if err != nil {
				return 0, 0, err
			}
			if found {
				return 0, 0, fmt.Errorf("the miss cell read %s and the store had it", key)
			}
			return 0, n, nil
		}
	case RemoteWrite:
		return func(ctx context.Context, c RemoteConn, i int) (int, int, error) {
			v := values[i%len(values)]
			if err := c.Set(ctx, keys[t.At(i)], v); err != nil {
				return 0, 0, err
			}
			return 0, len(v), nil
		}
	case RemoteBatch:
		return func(ctx context.Context, c RemoteConn, i int) (int, int, error) {
			batch := batches[i%len(batches)]
			found, n, err := c.GetMany(ctx, batch)
			if err != nil {
				return 0, 0, err
			}
			if found != len(batch) {
				return 0, 0, fmt.Errorf("the batch cell read %d keys and found %d", len(batch), found)
			}
			return found, n, nil
		}
	default:
		return func(ctx context.Context, c RemoteConn, i int) (int, int, error) {
			batch := batches[i%len(batches)]
			found, n, err := c.Pipeline(ctx, batch)
			if err != nil {
				return 0, 0, err
			}
			if found != len(batch) {
				return 0, 0, fmt.Errorf("the pipelined cell read %d keys and found %d", len(batch), found)
			}
			return found, n, nil
		}
	}
}

// reportRemoteArm reports the four seam figures and the payload beside an
// arm's row, so that a reader of a raw file can see what the arm did as well
// as what it took.
func reportRemoteArm(b *testing.B, r RemoteArmResult, s RemoteSeam) {
	b.Helper()
	if s.NoWire {
		// A backend in this process has no seam, so the four figures are not
		// reported rather than reported as zero: a zero in a published column
		// reads as a measurement.
		b.ReportMetric(r.ValueBytesPerOp(), "val-B/op")
		return
	}
	b.ReportMetric(r.RequestsPerOp(), "req/op")
	b.ReportMetric(r.RoundTripsPerOp(), RemoteRoundTripMetric(s, "rt/op"))
	b.ReportMetric(r.WireBytesPerOp(), RemoteWireMetric(s))
	b.ReportMetric(float64(r.Counts.Connections), "conns")
	b.ReportMetric(r.ValueBytesPerOp(), "val-B/op")
}

// RemoteWireMetric names the byte column for what the figure in it is.
//
// A count of the bytes an arm's sockets carried and a charge both arms made
// against one formula in this repository are different readings, and a table
// that spelled them the same way would invite a reader to compare a measurement
// taken from one driver with a model taken from another. The name is where an
// unobserved figure says so, since a row of a benchmark carries no prose, and a
// modelled column is the one the cell asserts nothing about.
func RemoteWireMetric(s RemoteSeam) string {
	if s.WireBytesObserved {
		return "wire-B/op"
	}
	return "model-wire-B/op"
}

// RemoteRoundTripMetric names a round trip column for what the figure in it is.
//
// It is [RemoteWireMetric]'s rule applied to the other figure a fixture may
// either learn or assert, and it spells the answer the same way, because a
// reader who has learned that a model- prefix means this repository's own
// arithmetic rather than something the client reported should read both columns
// with one rule. A column named rt/op is what each arm's transport did and is
// what the cell asserts the two arms agree about; a column named model-rt/op is
// one wait charged at the call site of each portable operation, which is the
// same number on both arms of every cell and is asserted about by nothing.
//
// The figure is passed in rather than fixed here because the same rule governs
// the arm's own column and the difference between the two arms, and a
// difference between two charges deserves the prefix at least as much as the
// charges do.
func RemoteRoundTripMetric(s RemoteSeam, figure string) string {
	if s.ComparesRoundTrips() {
		return figure
	}
	return "model-" + figure
}

// RemoteOverheadMetric names a difference column for what the figure in it is.
//
// The three costs an adapter is read for, the time, the throughput and the
// allocations, are an overhead only where both arms issued the work the same
// way. On the pipelined cell they are the difference between two packings of
// one piece of work, which is a measurement worth publishing and is not an
// overhead, so it is published under a name of its own. This is the byte
// column's rule applied to the columns beside it: [RemoteWireMetric] already
// renames a figure that is a different kind of thing, because a row of a
// benchmark carries no prose and the name is the only place it can say so.
//
// The two seam differences are not renamed by the packing, because neither of
// them is an overhead in the first place: the request difference is the figure
// the pipelined cell was written to publish, and the round trip difference is
// named by [RemoteRoundTripMetric] for what its fixture says it is, which is a
// question about the counting rather than about the packing.
func RemoteOverheadMetric(p RemoteParams, figure string) string {
	if p.ArmsIssueTheWorkAlike() {
		return "over-" + figure
	}
	return "pack-" + figure
}

// reportRemoteOverhead reports what the adapter cost over the raw client and
// the delta against the target section 3 sets for it.
//
// The budget figures are reported as deltas rather than as a verdict. A
// negative one is inside the target; a positive one is not, and what to do
// about it is a decision the campaign's reader makes with the noise of the
// machine in front of them.
//
// A row whose arms issue the work differently carries neither the budget deltas
// nor the overhead names: there is no target to hold two packings to, and
// [RemoteOverheadMetric] says what the three costs are called instead. What
// such a row does carry is the pair of seam differences, which is what the cell
// was written to produce.
func reportRemoteOverhead(b *testing.B, o RemoteOverhead) {
	b.Helper()
	b.ReportMetric(o.Nanoseconds(), RemoteOverheadMetric(o.Params, "ns/op"))
	b.ReportMetric(o.ThroughputLoss(), RemoteOverheadMetric(o.Params, "tput%"))
	b.ReportMetric(o.Allocs(), RemoteOverheadMetric(o.Params, "allocs/op"))
	if !o.Seam.NoWire {
		b.ReportMetric(o.RoundTrips(), RemoteRoundTripMetric(o.Seam, "over-rt/op"))
		b.ReportMetric(o.Requests(), "over-req/op")
	}
	if !o.ComparesAgainstBudget() {
		return
	}
	b.ReportMetric(o.NanosecondsAgainstBudget(), "budget-ns/op")
	b.ReportMetric(o.ThroughputAgainstBudget(), "budget-tput%")
	b.ReportMetric(o.AllocsAgainstBudget(), "budget-allocs/op")
}
