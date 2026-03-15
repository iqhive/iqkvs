package redisdecisions

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/redis"
)

// Redis compare-and-swap, the suite criterion 34 is decided from.
//
// Its criterion is not throughput first. The design asks for the fewest
// round trips among the strategies that pass conformance everywhere, in that
// order, so these cells report round trips, retries, script-cache reloads and
// storage overhead beside the time, and a candidate that is quick and does not
// pass conformance everywhere is not a candidate at all. Conformance is decided
// by the driver module's own run against each of the five, which is where a
// conformance suite belongs; what is decided here is the cost of the ones that
// pass.
//
// The two contention levels are the ones the plan names, and they are shares of
// one worker's operations rather than counts of workers. The number of workers
// is held constant across the sweep for the reason on [casWorkers], so that two
// cells of one strategy differ in the contention and in nothing else; a sweep
// that varied both would report a difference neither axis could be held to. At
// nought per cent
// every operation reads and writes a key nobody else touches, which is what a
// compare-and-swap costs when it always succeeds; at fifty per cent half of them
// are aimed at one key, which is what it costs when it sometimes does not. A
// candidate that retries, or that holds a connection while it does, pays in the
// second cell and not in the first, and that difference is the whole of what
// separates candidate (d) from the rest.
//
// The strategies are driven through one operation, the value-conditioned swap
// every one of them implements, so that five rows are five ways of doing one
// thing rather than five different things. Versioning is asked for wherever the
// strategy can give it, because what criterion 34 is about is the cost of keeping a
// version: the envelope keeps it in the value and the sidecar, function and
// transaction candidates keep it in a second key, and a run with versioning off
// would report an overhead of nothing for all four and settle nothing. The
// native candidate refuses versioning by construction, which is what it is, and
// its row says so.

// casWorkers is how many goroutines one cell runs.
//
// It is a constant rather than the machine's processor count, for two reasons
// this repository has paid for before. A cell whose concurrency followed the
// machine could not be compared with the same cell on another machine, which is
// the comparison section 29 asks every decision suite for; and a suite that
// took every core of a shared machine is one nobody can run while anything else
// is happening, which the sixteen-processor rule exists to prevent. Four is
// enough for the contended cell to contend: the loser of a race is what this
// measures, and two goroutines racing over a socket produce one on most
// attempts.
const casWorkers = 4

// The two contention levels, as percentages of a worker's operations that are
// aimed at the one key every worker shares.
const (
	casUncontended = 0
	casContended   = 50
)

// casSeed is the value every key starts at, and the counter the workers
// increment is decimal, so a value read back is one a person can read.
const casSeed = "0"

// casParams is one cell of Redis compare-and-swap.
type casParams struct {
	// Mode is the strategy the store is opened with.
	Mode redis.CASMode
	// Contention is the percentage of one worker's operations aimed at the
	// shared key.
	Contention int
}

// Name is the cell's name as go test prints it.
func (p casParams) Name() string {
	return "strategy=" + p.Mode.String() + "/contention=" + strconv.Itoa(p.Contention) + "pc"
}

// Versioned reports whether this cell asks the strategy for a version.
//
// Every strategy but the native one can give one, and the native one refuses to
// open with versioning asked for rather than accepting it and exposing nothing,
// which is the refusal that makes a caller's type assertion the truth.
func (p casParams) Versioned() bool { return p.Mode != redis.CASNative }

// Options are what the driver is opened with for this cell.
func (p casParams) Options() []redis.Option {
	opts := []redis.Option{redis.WithCAS(p.Mode)}
	if p.Versioned() {
		opts = append(opts, redis.WithVersioning())
	}
	return opts
}

// casCells returns every cell of Redis compare-and-swap, in the order the benchmark runs them.
//
// The strategies are the outer loop and come from the driver rather than from a
// list here, so that a sixth candidate is measured by this suite the moment it
// exists and a candidate withdrawn stops being measured, without anybody
// remembering to edit two places. TestTheSuiteStatesTheCellsItRuns is what
// notices the count has moved.
func casCells() []casParams {
	modes := redis.CASModes()
	out := make([]casParams, 0, len(modes)*2)
	for _, mode := range modes {
		for _, contention := range []int{casUncontended, casContended} {
			out = append(out, casParams{Mode: mode, Contention: contention})
		}
	}
	return out
}

// casRefusal is one of criterion 34's strategies that would not open on the server a
// run measured, and what the driver said when it would not.
type casRefusal struct {
	// Mode is the strategy.
	Mode redis.CASMode
	// Reason is the refusal the driver gave, which names what an operator
	// would have to deploy.
	Reason string
}

// casCensus is which of criterion 34's five strategies this server can run, taken
// once for a run and printed by every cell of it.
//
// So the cells that do run carry the list. A running benchmark's log reaches
// the raw file of a campaign whether or not the run was chatty, which makes the
// cells that ran the only place this suite can say what did not.
//
// It is taken once rather than per cell because it costs an open of each
// strategy, and it is a value passed down rather than anything kept in the
// package, since two runs of a benchmark in one process are two runs.
type casCensus struct {
	// taken records that the census has been taken, so that the first cell of
	// a run pays for it and the rest read it.
	taken bool
	// refused holds the strategies that would not open, in the order the
	// driver lists them.
	refused []casRefusal
	// reached holds what each server this run opened said about itself, which
	// is what decides which of the deployments the criterion names this run
	// covered.
	//
	// A list rather than one, because it is the shape a server axis would need
	// and because the answer a cell prints is about the run and not about one
	// cell: a suite that later swept two deployments would append the second
	// here and the lines below would lose whichever of them it covered,
	// without anybody editing the sentences.
	reached []casServer
}

// casServer is what one server this suite opened answered when it was asked
// what it is.
//
// It is read from the server rather than from the registration because of what
// the lines below are for. A hard-coded list of what a run did not cover prints
// the same whether or not the run covered it, which is a claim nobody can
// falsify and which would go on printing after somebody gave this suite the
// server axis it lacks. The criterion names deployments, so the observation is
// of the deployment: what the server calls itself, which major version of that
// it answers for, and how many members answer with it.
type casServer struct {
	// Asked records that the server answered the question at all. A run that
	// could not ask has covered nothing it can claim, which is not the same as
	// a run that asked and found a standalone Redis.
	Asked bool
	// Flavour is the name the server gives its own implementation, which is
	// what separates a Valkey from the Redis it reports a compatibility
	// version for.
	Flavour string
	// Major is the first component of the version it reports for that
	// implementation.
	Major int
	// Members is how many nodes answer as this deployment: one for a server
	// that is not in a cluster, and what the cluster says it knows otherwise.
	Members int
	// Described is what the server was recorded as, for a message that has to
	// say what the run did reach rather than only what it did not.
	Described string
}

// The names and the version this suite's criterion turns on, as a server
// reports them and as the design writes them.
const (
	// casValkeyFlavour is what a Valkey calls itself in its own INFO, which is
	// how it is told apart from the Redis whose compatibility version it also
	// reports.
	casValkeyFlavour = "valkey"
	// casRedisFlavour is what a server that does not name itself is taken to
	// be. A Redis reports no name of its own and a fork that wants to be told
	// apart from it reports one, so the absence is the answer rather than a
	// gap in the reading.
	casRedisFlavour = "redis"
	// casValkeyMajor is the major version section 30 names. A later major is
	// not this one: the criterion names a server line and a version, and a run
	// against Valkey 10 has covered Valkey 10.
	casValkeyMajor = 9
	// casClusterMembers is how many nodes make the deployment the criterion
	// calls a three-node cluster.
	casClusterMembers = 3
)

// isValkey9 reports whether this server is the one deployment of the criterion
// that is a server line rather than an arrangement.
func (s casServer) isValkey9() bool {
	return s.Asked && s.Flavour == casValkeyFlavour && s.Major == casValkeyMajor
}

// isThreeNodeCluster reports whether this server answered as a member of a
// cluster of at least the size the criterion names.
func (s casServer) isThreeNodeCluster() bool { return s.Asked && s.Members >= casClusterMembers }

// takeCASCensus opens every strategy once and records which of them refused.
//
// The refusal is the driver's own and the test for it is the one the cells
// make: a strategy that needs something deployed answers that it is
// unsupported, which is a statement about the server rather than a failure of
// the run. Anything else is a failure, because a strategy that should have
// opened and did not is what a suite exists to notice.
//
// Each store is closed as soon as it has opened, because what is wanted is the
// answer to the question rather than a connection to the server, and a census
// that left five clients open would have the cells of the run sharing a server
// with it.
func takeCASCensus(tb testing.TB, addr string) casCensus {
	tb.Helper()
	census := casCensus{taken: true}
	for _, mode := range redis.CASModes() {
		p := casParams{Mode: mode}
		store, err := redis.OpenCAS(context.WithoutCancel(tb.Context()), benchConfig(addr), p.Options()...)
		if err != nil {
			if !errors.Is(err, iqkvs.ErrUnsupported) {
				tb.Fatalf("opening the %s strategy against the %s service: %v", mode, benchBackend, err)
			}
			census.refused = append(census.refused, casRefusal{Mode: mode, Reason: err.Error()})
			continue
		}
		if len(census.reached) == 0 {
			// The first strategy that opens is where the server is asked what
			// it is, because the question is about the deployment rather than
			// about the strategy and asking it five times would be four round
			// trips nobody reads.
			census.reached = append(census.reached, casAskTheServer(tb, store.Client()))
		}
		if err := store.Close(); err != nil {
			tb.Errorf("closing the %s store the census opened: %v", mode, err)
		}
	}
	return census
}

// casAskTheServer reads what a server says it is.
//
// One INFO carries both halves of the question: the server names its own
// implementation and version there, and it says whether it is running as part
// of a cluster. The node count is a second command and is sent only where the
// first says there is a cluster to count, so an ordinary standalone run costs
// one round trip in a census that already costs five opens.
//
// A server that will not answer is recorded as unasked rather than as a
// standalone Redis. The difference matters exactly where this is read: a run
// that could not ask has covered nothing it may claim to have covered, and
// recording silence as a plain server would let a deployment the criterion
// names disappear from the lines below because nobody could check it.
func casAskTheServer(tb testing.TB, client rueidis.Client) casServer {
	tb.Helper()

	ctx, cancel := context.WithTimeout(context.WithoutCancel(tb.Context()), benchIOTimeout)
	defer cancel()

	text, err := client.Do(ctx, client.B().Info().Build()).ToString()
	if err != nil {
		tb.Logf("asking the server what it is, which is what decides the deployments this run covered: %v", err)
		return casServer{Described: "a server that did not answer INFO"}
	}
	fields := casInfoFields(text)
	server := casServer{Asked: true, Flavour: casRedisFlavour, Members: 1}
	if name := fields["server_name"]; name != "" {
		server.Flavour = name
	}
	switch major, ok := casMajorVersion(fields[server.Flavour+"_version"]); {
	case ok:
		server.Major = major
	default:
		if major, ok := casMajorVersion(fields[casRedisFlavour+"_version"]); ok {
			server.Major = major
		}
	}
	if fields["cluster_enabled"] == "1" {
		server.Members = casClusterSize(ctx, tb, client)
	}
	server.Described = server.Flavour + " " + strconv.Itoa(server.Major) +
		", " + strconv.Itoa(server.Members) + " member(s)"
	return server
}

// casClusterSize is how many nodes a clustered server says it knows.
//
// A cluster of fewer members than the criterion names is not the deployment the
// criterion names, and a server that says it is clustered without saying how
// large is counted as one, because the count is the claim and a missing count
// is not evidence for it.
func casClusterSize(ctx context.Context, tb testing.TB, client rueidis.Client) int {
	tb.Helper()
	text, err := client.Do(ctx, client.B().ClusterInfo().Build()).ToString()
	if err != nil {
		tb.Logf("asking a clustered server how many members it knows: %v", err)
		return 1
	}
	known, err := strconv.Atoi(casInfoFields(text)["cluster_known_nodes"])
	if err != nil || known < 1 {
		return 1
	}
	return known
}

// casInfoFields reads the key and value lines of an INFO reply.
//
// The section headings begin with a hash and the blank lines separate the
// sections, and neither carries a colon, so taking the lines that do is the
// whole of the parsing this needs.
func casInfoFields(text string) map[string]string {
	out := map[string]string{}
	for line := range strings.SplitSeq(text, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if key, value, ok := strings.Cut(line, ":"); ok {
			out[strings.TrimSpace(key)] = strings.TrimSpace(value)
		}
	}
	return out
}

// casMajorVersion is the first component of a version a server reported.
func casMajorVersion(version string) (int, bool) {
	head, _, _ := strings.Cut(version, ".")
	major, err := strconv.Atoi(head)
	if err != nil || major < 0 {
		return 0, false
	}
	return major, true
}

// NotMeasured renders what a run of this suite did not cover, which is what
// every cell of it logs.
//
// The strategies that refused come first and are named one by one with the
// reason each gave, because they are the gap a reader of the table cannot see:
// the rows that are there look like a complete sweep of criterion 34. The count is
// stated as well, since a reader comparing the table with the registration's
// five is owed the arithmetic rather than left to do it.
func (c casCensus) NotMeasured() []string {
	if !c.taken {
		return []string{"the strategies this server can run were not established, so this row does not say which of criterion 34's " +
			"candidates the table beside it covers"}
	}
	out := make([]string, 0, len(c.refused)+1)
	for _, refusal := range c.refused {
		out = append(out, "the "+refusal.Mode.String()+" strategy did not run on this server, so no row of this table is its cost: "+
			refusal.Reason)
	}
	ran := len(redis.CASModes()) - len(c.refused)
	out = append(out, "this table covers "+strconv.Itoa(ran)+" of the "+strconv.Itoa(len(redis.CASModes()))+
		" strategies criterion 34 names, and the criterion is the fewest round trips among the strategies that pass conformance everywhere")
	return out
}

// NotReached is what this suite's criterion names and no server of this run
// answered as.
//
// The criterion is the fewest round trips among the strategies that pass
// conformance everywhere, and "everywhere" is the two server lines and the
// cluster of section 30 rather than the servers that happen to be running. A
// suite that reported a default without them would be answering a narrower
// question than the one asked, so each cell prints these instead and the
// decision repeats them.
//
// They are derived rather than written down, and the difference is the whole
// point of the method. The lines used to be a constant pair, which under-claimed
// and was therefore never wrong about anything published; what it could not do
// was stop being printed. A suite given the server axis it lacks would have gone
// on printing that no cell had run against a cluster while its cluster cells
// were in the raw file above the sentence, and nothing in the tree would have
// said so. So each line is now conditional on what the census observed at the
// server: reach a Valkey 9 and the first goes, reach a cluster of at least three
// members and the second goes, reach both and a cell prints neither and the
// criterion is answered rather than qualified.
//
// Each still says what this suite did rather than what the container stack
// holds, because those are two different claims and only the first is this
// package's to make. A run that could not ask the server what it is has covered
// nothing it may claim, so it prints both lines and says that it could not ask.
func (c casCensus) NotReached() []string {
	if !c.taken {
		return []string{"the servers this run opened were not established, so this row does not say which of the " +
			"deployments criterion 34 names it covered"}
	}
	var out []string
	if !slices.ContainsFunc(c.reached, casServer.isValkey9) {
		out = append(out, "no cell of this run has reached valkey "+strconv.Itoa(casValkeyMajor)+
			", which the criterion names: "+c.describeReached())
	}
	if !slices.ContainsFunc(c.reached, casServer.isThreeNodeCluster) {
		out = append(out, "no cell of this run has reached a cluster of "+strconv.Itoa(casClusterMembers)+
			" members or more, so the cross-slot behaviour of the sidecar, function and transaction candidates is "+
			"unmeasured; the keys these cells write carry no hash tag, so those three candidates would refuse a key "+
			"whose version key belongs to another node rather than skip, and whoever measures the cluster has to give "+
			"the keys a tag first: "+c.describeReached())
	}
	return out
}

// describeReached names what the run did open, which is the half of the
// statement that makes the other half checkable.
//
// A line saying only what was not reached leaves a reader unable to tell a run
// that measured the wrong deployment from one that measured the right one and
// was mislabelled. This says which servers answered, in the words they answered
// in.
func (c casCensus) describeReached() string {
	if len(c.reached) == 0 {
		return "no server of this run answered the question"
	}
	said := make([]string, 0, len(c.reached))
	for _, server := range c.reached {
		said = append(said, server.Described)
	}
	return "this run reached " + strings.Join(said, ", ")
}

// casRoundTripNote says what the two round trip columns of a row hold.
//
// The criterion 34 is decided on is the fewest round trips, and until now
// the column under that name held the round trips of this cell's own operation
// rather than the strategy's: these five are driven through a read-modify-write,
// the read is a wait on the server, and it was counted. Four of the five
// candidates cost one command for the swap, so the column separated none of
// them and contradicted the decision's own sentence about the envelope.
// Both figures are now published and the row says which is which.
const casRoundTripNote = "rmw-rt/op is the whole of this cell's operation, which is a read and then a swap, and swap-rt/op is the " +
	"strategy's swap alone, which is the figure the criterion asks for"

// casCallerWaitNote says what a counted round trip is.
//
// It is the sentence driver/redis/MAPPING.md carries about the same counter,
// brought to where the figures are published: the driver counts a wait by the
// caller, and this client merges the waits of concurrent callers onto the
// connections it holds, so a row of four workers reports more waits than the
// socket held exchanges. A reader taking the column for a count of exchanges
// would be reading a latency into it that it does not carry.
const casCallerWaitNote = "a round trip counted here is a wait by one of this cell's workers; the client merges the waits of " +
	"concurrent callers onto the connections it holds, so these are not counts of exchanges on the socket"

// casScriptCacheNote says where the part of the criterion this suite does not
// sweep is measured.
//
// Section 34 counts script-cache failure handling among the things this
// comparison reports, and the cells below report the reloads a run happened to
// need, which on a warm server is nought for every candidate. Producing the
// interesting case needs SCRIPT FLUSH between two calls, and that command empties
// the cache of every client of the server rather than of this one, so a suite
// that issued it against the shared stack would be injecting a fault into
// whatever else was running. The driver module's own benchmark runs that
// dimension against a server it owns, and this note is how a reader of these
// rows finds it.
const casScriptCacheNote = "the reload figure here is what a warm server produced; the recovery path is driven by the driver module's own " +
	"script-cache benchmark, because SCRIPT FLUSH empties the cache of every client of a shared server"

// BenchmarkRedisCASStrategy is Redis compare-and-swap.
//
// The census is taken by the first cell that reaches a server and read by the
// rest, and every cell prints it. A strategy that will not open here makes its
// own cell skip, and a skipped benchmark leaves nothing in a campaign's output,
// so the cells that ran are the only place this suite can say which candidates
// the table beside them does not cover.
func BenchmarkRedisCASStrategy(b *testing.B) {
	var census casCensus
	for _, p := range casCells() {
		b.Run(p.Name(), func(b *testing.B) {
			addr := benchAddress(b)
			if !census.taken {
				census = takeCASCensus(b, addr)
			}
			benchmarkCAS(b, addr, p, census, campaignBudgets)
		})
	}
}

// benchmarkCAS runs one cell, holding it to the wall clock the budgets given
// say; see [budgets].
//
// It counts its iterations with b.N rather than with b.Loop, because the work is
// spread over goroutines and b.Loop belongs to one of them. The framework
// therefore calls this again for every larger count of the iteration ramp and
// runs the preparation again with it, which is what the registration declares
// and what the setup guard is the strict form of.
func benchmarkCAS(b *testing.B, addr string, p casParams, census casCensus, h budgets) {
	var (
		store  redis.CASStore
		prefix string
		shared string
		readRT int64
	)
	h.setup(b, p.Name(), func() {
		prefix = benchPrefix("cas", p.Name())
		shared = prefix + "shared"
		store = casOpen(b, addr, p)
		ctx, cancel := context.WithTimeout(context.WithoutCancel(b.Context()), benchIOTimeout)
		defer cancel()
		keys := append([]string{shared}, casPrivateKeys(prefix)...)
		for _, key := range keys {
			if err := store.Set(ctx, key, []byte(casSeed)); err != nil {
				b.Fatalf("seeding %s: %v", key, err)
			}
		}
		readRT = casReadRoundTrips(ctx, b, store, keys[1])
	})
	b.Cleanup(func() { casSweep(b, store, prefix) })
	for _, owed := range census.NotMeasured() {
		b.Log("not measured: " + owed)
	}
	for _, owed := range census.NotReached() {
		b.Log("untested: " + owed)
	}
	b.Log(casRoundTripNote)
	b.Log(casCallerWaitNote)
	b.Log(casScriptCacheNote)

	ctx := b.Context()
	private := casPrivateKeys(prefix)
	var refused atomic.Int64
	before := store.Metrics()

	var wg sync.WaitGroup
	for worker := range casWorkers {
		wg.Go(func() {
			for at, done := worker, 0; at < b.N; at, done = at+casWorkers, done+1 {
				key := private[worker]
				if p.Contention > 0 && done%(100/p.Contention) == 0 {
					key = shared
				}
				swapped, err := casIncrement(ctx, store, key)
				if err != nil {
					b.Error(err)
					return
				}
				if !swapped {
					refused.Add(1)
				}
			}
		})
	}
	wg.Wait()
	b.StopTimer()

	after := store.Metrics()
	operations := float64(b.N)
	if operations == 0 {
		return
	}
	casCheckContention(b, p, refused.Load())
	b.ReportMetric(float64(after.RoundTrips-before.RoundTrips)/operations, "rmw-rt/op")
	b.ReportMetric(casSwapRoundTrips(before, after, readRT, b.N)/operations, "swap-rt/op")
	b.ReportMetric(float64(after.Retries-before.Retries)/operations, "retries/op")
	b.ReportMetric(float64(after.ScriptReloads-before.ScriptReloads)/operations, "reloads/op")
	b.ReportMetric(float64(refused.Load())/operations, "refused/op")
	b.ReportMetric(casOverheadPerValue(before, after), "overhead-B/value")
}

// casCheckContention fails a cell whose contention was not the contention it is
// named for.
//
// A contended cell in which nothing was ever refused measured a strategy that
// was never contended, which is the cell that looks like a result and is not
// one; and an uncontended cell in which something was refused measured
// something other than a swap that always succeeds. Both are read from what the
// run did rather than from the parameters it was given, because the parameters
// are what is being checked.
func casCheckContention(b *testing.B, p casParams, refused int64) {
	b.Helper()
	switch {
	case p.Contention == 0 && refused > 0:
		b.Errorf("%d of %d attempts were refused in a cell where every worker has a key of its own, so something else is writing these keys",
			refused, b.N)
	case p.Contention > 0 && refused == 0 && b.N > casWorkers*16:
		b.Errorf("no attempt was refused in %d operations at %d per cent contention, so this row is a contended strategy that was never contended",
			b.N, p.Contention)
	}
}

// casPrivateKeys are the keys one worker each has to itself, which is what makes
// an uncontended operation uncontended.
func casPrivateKeys(prefix string) []string {
	out := make([]string, casWorkers)
	for i := range out {
		out[i] = prefix + "private-" + strconv.Itoa(i)
	}
	return out
}

// casIncrement is the read-modify-write every strategy is driven through.
//
// It reads, adds one and swaps on the value it read, which is the operation a
// caller writes when they have no version and the one every candidate
// implements. A refusal is a result rather than an error: it is what happens
// when somebody else got there first, and counting refusals is how the contended
// cell knows it was contended.
func casIncrement(ctx context.Context, store redis.CASStore, key string) (bool, error) {
	current, found, err := store.Get(ctx, key)
	if err != nil {
		return false, err
	}
	if !found {
		return false, errors.New("redisdecisions: the key this cell seeded is gone, so something else is removing these keys")
	}
	n, err := strconv.ParseInt(string(current), 10, 64)
	if err != nil {
		return false, err
	}
	next := strconv.AppendInt(nil, n+1, 10)
	swapped, err := store.CompareAndSwapValue(ctx, key, current, next, iqkvs.WriteOptions{})
	if err != nil && !errors.Is(err, iqkvs.ErrConflict) {
		return false, err
	}
	return swapped, nil
}

// casReadRoundTrips is what one read of this strategy costs, measured once
// before the cell is timed.
//
// The operation these cells are driven through is a read and then a swap, and
// the driver counts both, so the strategy's own figure is the difference. It is
// measured rather than assumed to be one, because what a read costs is the
// strategy's business: a candidate that kept its version beside the value could
// read both, and a figure this file asserted would be this file's answer rather
// than the driver's.
//
// It is taken inside the preparation, on a key the cell has just seeded, so the
// read it measures is a read of the same shape the loop performs and none of it
// is inside the timed region.
func casReadRoundTrips(ctx context.Context, b *testing.B, store redis.CASStore, key string) int64 {
	b.Helper()
	before := store.Metrics()
	if _, _, err := store.Get(ctx, key); err != nil {
		b.Fatalf("reading %s to establish what a read of this strategy costs: %v", key, err)
	}
	return store.Metrics().RoundTrips - before.RoundTrips
}

// casSwapRoundTrips is what the strategy's swaps cost over the cell's whole
// loop, which is every wait less the reads.
//
// Nought rather than a negative figure when the arithmetic comes out below it,
// because a negative count of round trips is not a measurement of anything and
// a reader of the column is better served by a figure that says nothing
// happened than by one that cannot have.
func casSwapRoundTrips(before, after redis.CASMetrics, readRT int64, operations int) float64 {
	reads := readRT * int64(max(operations, 0))
	total := after.RoundTrips - before.RoundTrips
	if total < reads {
		return 0
	}
	return float64(total - reads)
}

// casOverheadPerValue is what the strategy asked the server to hold beyond what
// the caller asked to store, per value written.
//
// It is the storage overhead the criterion names: the envelope pays it inside
// the value and the sidecar, function and transaction candidates pay it in a
// second key, and the native candidate pays none because it keeps nothing. Zero
// writes gives zero rather than a division, because a cell whose loop the
// framework ran none of is not a cell with no overhead.
func casOverheadPerValue(before, after redis.CASMetrics) float64 {
	writes := after.Writes - before.Writes
	if writes <= 0 {
		return 0
	}
	stored := after.StoredBytes - before.StoredBytes
	asked := after.ValueBytes - before.ValueBytes
	return float64(stored-asked) / float64(writes)
}

// casOpen opens the store for one cell, or skips the cell when this deployment
// cannot run the strategy.
//
// Two of the five need something an operator did. The function candidate needs
// its library loaded, because loading it from a constructor would be
// provisioning and the read-only diagnostics rule forbids that; the native candidate needs a
// server whose own documentation of SET names the comparing modifier. A
// deployment that has neither is the ordinary case, and the driver refuses to
// open rather than advertising a capability that then fails, so the refusal is
// recognisable: it is unsupported, and what this cell does with it is record the
// strategy as untested on this server rather than failing a run over somebody
// else's configuration. Any other error is a failure, because a strategy that
// should have opened and did not is the thing a suite exists to notice.
func casOpen(b *testing.B, addr string, p casParams) redis.CASStore {
	b.Helper()
	store, err := redis.OpenCAS(context.WithoutCancel(b.Context()), benchConfig(addr), p.Options()...)
	if err != nil {
		if errors.Is(err, iqkvs.ErrUnsupported) {
			b.Skipf("the %s strategy is untested on this server: %v", p.Mode, err)
		}
		b.Fatalf("opening the %s strategy against the %s service: %v", p.Mode, benchBackend, err)
	}
	b.Cleanup(func() {
		if err := store.Close(); err != nil {
			b.Errorf("closing the %s store: %v", p.Mode, err)
		}
	})
	return store
}

// casSweep removes the keys a cell wrote, including the version keys the
// strategies that keep one write beside them.
//
// It goes through the store's own scoped removal rather than through a pattern
// of its own, because a sidecar strategy's version keys are keys of this
// database that its enumeration deliberately skips, and the removal this driver
// offers for a prefix is the one that knows about them.
//
// The removal is reached by assertion rather than through the interface, because
// what a compare-and-swap store implements beyond the interface depends on the
// strategy, which is the property that makes a caller's type assertion the truth
// here. A store that did not have it would leave keys behind, so this says so
// rather than removing nothing quietly.
func casSweep(b *testing.B, store redis.CASStore, prefix string) {
	b.Helper()
	remover, ok := store.(iqkvs.PrefixDeleter)
	if !ok {
		b.Errorf("the %s store removes no prefix, so the keys this cell wrote under %s stay on the server", store.Mode(), prefix)
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(b.Context()), benchIOTimeout)
	defer cancel()
	if err := remover.DeletePrefix(ctx, prefix); err != nil {
		b.Errorf("removing the keys this cell wrote under %s: %v", prefix, err)
	}
}
