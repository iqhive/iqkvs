package redisdecisions

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/integration"
	"github.com/iqhive/iqkvs/driver/redis"
)

// What every cell of the three suites shares: the backend it needs, the one
// place it may be skipped, and the configuration each store is opened with.
//
// The skip is one function here rather than one per family, so that no cell can
// reach a server without passing through it, and so that the three families
// cannot come to disagree about which server they measure. A comparison taken against one
// Redis and a comparison taken against another are two deployments, and two of
// these suites are about what a deployment should choose.

// benchBackend is the service the cells need, as dev/integration/compose.yml
// spells it.
//
// It is the Redis 8.2 image pinned there, which is the newer of the two Redis
// servers in the support window and the one B-RD-01 measures. The suites run
// against one of the three pinned servers rather than all three: what each of
// them compares is two or five ways of doing something against one server, and
// running each comparison three times over would triple a campaign for a
// difference between servers that none of the three criteria is computed from.
// Redis compare-and-swap's criterion is the exception, because it names servers beyond the
// three; what the suite does about that is record what it did not reach rather
// than answer without them, and the record is read off the server the census
// opened rather than written down here. So this constant is the one service the
// cells dial and not a statement about what the criterion covers: a reader who
// wants that reads [casCensus.NotReached], which answers from the deployment.
const benchBackend = integration.Redis8

// benchStoreName is what a store calls itself in its descriptor.
//
// It is the identifier of the suite rather than the name of the driver, because
// the driver is in the package path already and the thing a reader of a failure
// wants is which measurement was being taken.
const benchStoreName = "redis-strategies"

// The bounds every store here is opened with.
//
// They are stated rather than left at the client library's defaults because a
// benchmark that hung on a backend which stopped answering would take the
// suite's whole timeout to say so, and because two cells opened with different
// timeouts are two configurations.
const (
	benchHealthTimeout = 5 * time.Second
	benchDialTimeout   = 2 * time.Second
	benchIOTimeout     = 5 * time.Second
	benchKeepAlive     = time.Minute
)

// benchAddress returns the server a cell runs against, or skips that cell.
//
// It is called inside each cell rather than once for the family, so that a cell
// cannot reach a server without passing through it and so that a run with
// nothing started skips cell by cell rather than at the benchmark above them.
//
// What it does not do is make a skip visible. The framework prints a skipped
// sub-benchmark only when the run is chatty, and the runner of a campaign is
// not: a cell that skips leaves no name, no reason and no line in the raw file,
// which is how the first campaign published three of Redis compare-and-swap's five candidates
// and three of Redis watch delivery's four cells with nothing anywhere saying what was
// missing. So what a run owes about the measurements it did not take is carried
// by the cells that did run, in what they log.
//
// Three conditions skip and they are not the same condition. Short runs skip remote measurements; the stack not
// being meant to be up is the ordinary state of a machine with no container;
// and an address that is not this machine's is refused rather than skipped by
// the integration package, because pointing a suite that removes keys at
// somebody else's server is not an accident to recover from.
//
// Both of the skips here name the service, which is why the second is made in
// this package rather than left to the integration package's own. That one names
// the compose file, which is right for a test that could want any of the eight
// services in it; a cell of these three suites wants one, and a reader of a
// smoke run in which every cell skipped is owed the name of the thing they would
// have to start.
//
// It takes the interface rather than the benchmark type because the decisions
// this package makes about its server are taken by tests as well as by cells:
// what a run of Redis compare-and-swap records as untested is derived from what the server
// answered about itself, and a test of that derivation that reached a backend by
// another route would be a test of a configuration no cell runs.
func benchAddress(tb testing.TB) string {
	tb.Helper()
	return benchAddressOf(tb, benchBackend)
}

// benchAddressOf is the same for a service no cell of this package dials.
//
// It exists for one thing, which is the only question here that is about a
// deployment rather than about a cell: what a run of Redis compare-and-swap records as
// untested is derived from what the server it opened answered, and a test of
// that derivation which only ever saw one server could not tell an observation
// from a constant. So the test points the census at a second service of the
// stack and requires a different answer. No cell reaches this, and the skips are
// the same two, so a cell still cannot reach a backend without passing them.
func benchAddressOf(tb testing.TB, svc integration.Service) string {
	tb.Helper()
	if testing.Short() {
		tb.Skip(benchAbsent("a short run starts no container"))
	}
	if !integration.Enabled() {
		tb.Skip(benchAbsent("the container stack is not meant to be up"))
	}
	return integration.Address(tb, svc)
}

// benchAbsent renders the reason a cell did not run.
//
// It is one function so that every skip in this package says the same three
// things: why this run did not have a server, which server these cells need, and
// what a reader would set and start to give them one.
func benchAbsent(because string) string {
	return because + ", and every cell here needs the " + string(benchBackend) +
		" service of dev/integration/compose.yml; start it and set " + integration.EnabledVar + "=1 to run them"
}

// benchConfig is the configuration a store of any of the three suites is opened
// with.
//
// The probe is left at this driver's default, which is on for a client the
// driver built. Two of the three suites need it: the compare-and-swap strategies
// that depend on something deployed refuse to open without an answer, and a
// watching store refuses without the notification setting. A cell that turned it
// off would be a cell that could not run half of its own sweep.
func benchConfig(addr string) redis.Config {
	return redis.Config{
		Addrs:         []string{addr},
		Name:          benchStoreName,
		HealthTimeout: benchHealthTimeout,
		DialTimeout:   benchDialTimeout,
		WriteTimeout:  benchIOTimeout,
		KeepAlive:     benchKeepAlive,
	}
}

// benchConfigInDatabase is [benchConfig] against a logical database of its own.
//
// One of the three families measures a call that enumerates before it removes,
// and an enumeration walks the whole database whatever pattern it carries. The
// database every other suite and every conformance run of this repository uses
// is the default one, and it holds whatever they left behind, so a cell that
// enumerated there would report the deployment's leftovers rather than its own
// removal and would report a different figure on a tidier machine. A database
// of its own makes the enumeration an enumeration of what the cell wrote.
//
// It is a separate function rather than a field on every cell, because the two
// families that do not enumerate have no reason to leave the database the rest
// of the repository uses, and the watch family's notifications are published
// per database.
func benchConfigInDatabase(addr string, db int) redis.Config {
	cfg := benchConfig(addr)
	cfg.DB = db
	return cfg
}

// benchOpen opens a plain store and closes it when the cell ends.
func benchOpen(b *testing.B, addr string, opts ...redis.Option) *redis.Store {
	b.Helper()
	return benchOpenIn(b, benchConfig(addr), opts...)
}

// benchOpenIn is [benchOpen] against a stated configuration, which is how the
// family that owns a database of its own opens its stores.
func benchOpenIn(b *testing.B, cfg redis.Config, opts ...redis.Option) *redis.Store {
	b.Helper()
	store, err := redis.Open(context.WithoutCancel(b.Context()), cfg, opts...)
	if err != nil {
		b.Fatalf("opening a store against the %s service: %v", benchBackend, err)
	}
	b.Cleanup(func() {
		if err := store.Close(); err != nil {
			b.Errorf("closing the store: %v", err)
		}
	})
	return store
}

// benchPrefix is the key space one cell owns, which is the suite, the cell and
// the process between them.
//
// Every key a cell writes is under it and every key a cell removes at the end is
// under it, because the pinned servers are shared by every suite and every
// developer who starts the stack, and a benchmark that removed keys by pattern
// without a prefix of its own would remove somebody else's. The process
// identifier is in it so that two runs at once do not measure each other's
// keys.
func benchPrefix(family, cell string) string {
	return "iqkvs-bench/" + family + "/" + strconv.Itoa(processSalt()) + "/" + cell + "/"
}

// processSalt is what separates two runs on one server.
//
// It is the process identifier rather than a random number, so that a key left
// behind by a run somebody killed can be traced to the process that wrote it.
func processSalt() int { return os.Getpid() }

// budgets says whether a run holds a cell to the wall clock declared for the
// pinned server, outside the cell's timed loop.
//
// A campaign does, in four places, and each figure there is a claim about that
// server rather than about the cell. Every setup runs under the harness's guard,
// whose budget is a share of the cell budget; a cell of Redis deletion is held to the
// seeding its registration declares as the cell's wait; and a feed cell of
// Redis watch delivery gives its subscription a bound set inside its setup's share to deliver
// anything at all, and drains for the wait its registration declares. A cell
// that passes one of them shows a declaration wrong, which is what holding it is
// for.
//
// The checks in inprocess_test.go hold a cell to none of them. Their server is
// an emulator in this process, which does not do the work those figures price,
// and on a shared runner the wall clock there measures the other processes as
// much as the cell. Holding Redis deletion's seeding failed the coverage job, and
// holding the setup guard failed Redis compare-and-swap's cells on a processor that was
// busy enough. What those checks decide is a cell's wiring, which no
// duration is about, so a wait there ends on what it is waiting for, and
// [wiringPatience] only stops an emulator that will never answer from hanging
// the run.
//
// Nothing those figures exist for is lost, because none of it was decided
// there. The campaign holds them, and so do the tests that drive a cell against
// a server slow on purpose, against which the cell a campaign runs has to fail,
// or count what came late as lost, and the run those checks make has to finish:
//
//   - the setup guard by TestTheCASChecksDoNotDependOnHowFastTheServerAnswers,
//     beside the harness's own tests of its arithmetic;
//   - the seeding by TestTheDeleteChecksDoNotDependOnHowFastTheServerAnswers,
//     with TestTheSeedGuardFailsACellThatSpendsPastItsDeclaration holding the
//     guard's arithmetic and TestTheRegistrationDeclaresTheSeedingTheCellsGuard
//     holding the budget to the declaration;
//   - the subscription's bound and the drain by
//     TestTheWatchChecksDoNotDependOnHowFastTheServerAnswers, with
//     TestTheWatchRegistrationDeclaresTheDrain holding the drain to the
//     declaration.
type budgets bool

// The two runs a cell has.
const (
	// campaignBudgets is the benchmark a campaign runs, which holds every
	// figure declared for the pinned server.
	campaignBudgets budgets = true
	// wiringBudgets is a run of the checks in inprocess_test.go, which holds
	// none of them.
	wiringBudgets budgets = false
)

// wiringPatience is the longest a run that holds no budget waits for the
// emulator to do something it will do, before deciding it will not.
//
// It is not a figure about any server and no cell is measured against it. It is
// there so that a wiring broken badly enough that the emulator never answers
// fails the run rather than hanging it until the test binary's own timeout, and
// it is long beside anything those waits take, so that a busy runner does not
// reach it while the wiring works.
const wiringPatience = 30 * time.Second

// setup runs the preparation of a cell the iteration ramp repeats, which is a
// cell of Redis compare-and-swap: under the harness's guard in a campaign, and unguarded
// otherwise.
//
// The cell's name is passed to the guard because a test that drives a cell runs
// it through testing.Benchmark, which gives the benchmark no name, and the
// guard's failure would otherwise name no cell at all.
func (h budgets) setup(b *testing.B, cell string, prepare func()) {
	b.Helper()
	h.guard(b, cell, prepare, harness.SetupNamed)
}

// setupOnce runs the preparation of a cell that prepares once, which is a cell
// of Redis deletion or Redis watch delivery, in the same way.
func (h budgets) setupOnce(b *testing.B, cell string, prepare func()) {
	b.Helper()
	h.guard(b, cell, prepare, harness.SetupOnceNamed)
}

// guard is setup and setupOnce, with the guard a campaign holds the cell to as a
// parameter, so that the two cannot come to differ in what an unheld run does.
//
// An unheld run still restarts the clock after the preparation, which is the
// part of the guard that is about the measurement rather than the budget.
func (h budgets) guard(b *testing.B, cell string, prepare func(), held func(*testing.B, string, func())) {
	b.Helper()
	if h == campaignBudgets {
		held(b, cell, prepare)
		return
	}
	prepare()
	b.ResetTimer()
}

// benchSweep removes everything a cell wrote.
//
// It runs outside the timed loop and is charged to the cell's declared wait,
// because a suite that left its keys behind would make every later run of it
// enumerate more than it wrote, and on a shared server it would make somebody
// else's enumeration do the same. A failure to remove them is reported rather
// than ignored: keys that survive are what the next run trips over.
func benchSweep(b *testing.B, store *redis.Store, prefix string) {
	b.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(b.Context()), benchIOTimeout)
	defer cancel()
	if err := store.DeletePrefix(ctx, prefix); err != nil {
		b.Errorf("removing the keys this cell wrote under %s: %v", prefix, err)
	}
}
