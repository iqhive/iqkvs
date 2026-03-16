package redisdecisions

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/suites"
	"github.com/iqhive/iqkvs/dev/integration"
	"github.com/iqhive/iqkvs/driver/redis"
)

// What holds the three registrations to the cells this package would run.
//
// The registry cannot count a cell: the cells are built in this test package,
// which it cannot import, so the number in a registration is what the suite is
// projected from and this is the only thing that can hold it true. A
// registration that counted fewer cells than the family runs would admit a
// suite the campaign cannot afford, and one that counted more would reserve time
// nobody spends. The same applies to every other claim a registration makes
// about its cells, so each of them is read back here from the cells rather than
// trusted.

// The names the three suites are registered under.
const (
	deleteSuite = "redisdel"
	casSuite    = "rediscas"
	watchSuite  = "rediswatch"
)

// family is one of the three: the suite, the benchmark function and the cells.
type family struct {
	suite    string
	function string
	cells    []string
	// identifier is what the suite is the measurement for, as the Redis client choice cites
	// it.
	identifier string
	// decisionPoint is the decision the suite informs.
	decisionPoint int
}

// families returns the three, with the leaf name of every cell as go test
// prints it.
func families() []family {
	return []family{
		{suite: deleteSuite, function: "BenchmarkRedisDeleteCommand", cells: deleteLeaves(), identifier: "B-RD-02", decisionPoint: 37},
		{suite: casSuite, function: "BenchmarkRedisCASStrategy", cells: casLeaves(), identifier: "B-RD-03", decisionPoint: 34},
		{suite: watchSuite, function: "BenchmarkRedisWatchSource", cells: watchLeaves(), identifier: "B-RD-04", decisionPoint: 39},
	}
}

func deleteLeaves() []string { return leaves("BenchmarkRedisDeleteCommand", deleteNames()) }
func casLeaves() []string    { return leaves("BenchmarkRedisCASStrategy", casNames()) }
func watchLeaves() []string  { return leaves("BenchmarkRedisWatchSource", watchNames()) }

// leaves joins a benchmark function to the names of the cells below it.
func leaves(function string, names []string) []string {
	out := make([]string, 0, len(names))
	for _, name := range names {
		out = append(out, function+"/"+name)
	}
	return out
}

func deleteNames() []string {
	out := make([]string, 0, len(deleteCells()))
	for _, p := range deleteCells() {
		out = append(out, p.Name())
	}
	return out
}

func casNames() []string {
	out := make([]string, 0, len(casCells()))
	for _, p := range casCells() {
		out = append(out, p.Name())
	}
	return out
}

func watchNames() []string {
	out := make([]string, 0, len(watchCells()))
	for _, p := range watchCells() {
		out = append(out, p.Name())
	}
	return out
}

// TestTheSuitesStateTheCellsTheyRun holds each registration's count to the cells
// its match would select, and holds the match to the cells of the other two.
//
// The second half is what keeps three suites in one package honest. They share a
// package, so a match that named a function too loosely would select another
// family's cells and both suites would be projected for a sweep neither runs.
func TestTheSuitesStateTheCellsTheyRun(t *testing.T) {
	all := families()
	for _, f := range all {
		s := lookupSuite(t, f.suite)
		if s.Cells != len(f.cells) {
			t.Errorf("the %s suite states %d cells and this package runs %d", s.Name, s.Cells, len(f.cells))
		}
		for _, cell := range f.cells {
			if !s.Selects(cell) {
				t.Errorf("the %s suite does not select %s", s.Name, cell)
			}
		}
		for _, other := range all {
			if other.suite == f.suite {
				continue
			}
			for _, cell := range other.cells {
				if s.Selects(cell) {
					t.Errorf("the %s suite selects %s, which belongs to %s", s.Name, cell, other.suite)
				}
			}
		}
	}
}

// TestTheCellNamesAreUnique is what makes a row attributable: two cells with one
// name are two measurements nobody can tell apart.
func TestTheCellNamesAreUnique(t *testing.T) {
	seen := map[string]bool{}
	for _, f := range families() {
		for _, cell := range f.cells {
			if seen[cell] {
				t.Errorf("two benchmarks are named %s", cell)
			}
			seen[cell] = true
		}
	}
}

// TestTheSuitesAreOutOfTheCampaignBecauseTheyNeedAServer decides why these three
// do not spend the campaign's ceiling.
//
// It is not that nobody asked for them: each informs a criterion of
// the Redis client choice and implements the identifier that record cites, so a campaign with
// the stack up runs it and section 6's tier table puts it on every release for
// a Tier 1 driver. What keeps them out of a campaign without a container is that
// they name a backend, and the backend they name has to be a service the compose
// file defines, or the runner would be told to start something that is not
// there.
func TestTheSuitesAreOutOfTheCampaignBecauseTheyNeedAServer(t *testing.T) {
	services := map[string]bool{}
	for _, svc := range integration.Services() {
		services[string(svc)] = true
	}
	inCampaign := map[string]bool{}
	for _, s := range suites.CampaignSuites() {
		inCampaign[s.Name] = true
	}
	for _, f := range families() {
		s := lookupSuite(t, f.suite)
		switch {
		case s.Backend == "":
			t.Errorf("the %s suite names no backend, so a campaign on a machine with no container would reserve time for cells that all skip", s.Name)
		case !services[s.Backend]:
			t.Errorf("the %s suite names the %s backend and dev/integration/compose.yml defines no such service", s.Name, s.Backend)
		case s.Backend != string(benchBackend):
			t.Errorf("the %s suite names the %s backend and its cells reach %s", s.Name, s.Backend, benchBackend)
		}
		if s.OnDemand {
			t.Errorf("the %s suite is on demand, which would leave DP-%d resting on a measurement nobody takes unless they ask",
				s.Name, f.decisionPoint)
		}
		if !slices.Contains(s.Provides, f.identifier) {
			t.Errorf("the %s suite does not implement %s, and the Redis client choice cites it", s.Name, f.identifier)
		}
		if !slices.Contains(s.Criteria, f.decisionPoint) {
			t.Errorf("the %s suite does not inform DP-%d, which is the decision its cells are read for", s.Name, f.decisionPoint)
		}
		if inCampaign[s.Name] {
			t.Errorf("the %s suite is in the campaign a machine with no container runs, where every one of its cells skips", s.Name)
		}
	}
}

// TestTheShapesSayHowManySetupsTheCellsRun holds each registration's division of
// its cells to the division the family actually makes.
//
// A cell that counts its iterations with b.Loop prepares once inside the one
// call the framework makes; a cell that counts them with b.N has its preparation
// run again for every larger count of the iteration ramp. The projection charges
// the two differently, so a shape naming the wrong number is a projection of a
// suite nobody runs. Which kind each family is, is read from this file rather
// than from the registration, because the registration is the thing being
// checked.
func TestTheShapesSayHowManySetupsTheCellsRun(t *testing.T) {
	// The delete and watch families count with b.Loop and the compare-and-swap
	// family with b.N, because its work is spread over goroutines and b.Loop
	// belongs to one of them.
	want := map[string]int{deleteSuite: 1, watchSuite: 1, casSuite: harness.RampRuns}
	for _, f := range families() {
		s := lookupSuite(t, f.suite)
		shaped := 0
		for _, sh := range s.Shapes {
			shaped += sh.Cells
			if got := max(sh.Setups, 1); got != want[f.suite] {
				t.Errorf("the %s suite shapes %d cells as running %d setups, and its cells run %d",
					s.Name, sh.Cells, got, want[f.suite])
			}
		}
		if shaped != s.Cells {
			t.Errorf("the %s suite states %d cells and shapes %d, so the cells no shape names are charged the default",
				s.Name, s.Cells, shaped)
		}
	}
}

// TestTheRegistrationDeclaresTheSeedingTheCellsGuard holds B-RD-02's declared
// wait to what its cells are permitted to spend outside their loops.
//
// This is the one number in these three registrations that is a claim about the
// world rather than a constant of the budget, and it is claimed in two places
// that cannot see each other: the registration declares it, so the projection
// charges it and the campaign is admitted on it, and the cell measures what it
// really spent and fails when it passes its own guard. A registration declaring
// less than the guard permits would admit the suite at a cost its own cells may
// legitimately exceed, which is a projection that cannot be wrong because
// nothing would ever compare it with anything.
//
// The shapes carry no labels, so the larger wait is taken to be the large
// values' and the smaller the small values'. There are two of each, which is the
// two commands at the two call sites.
func TestTheRegistrationDeclaresTheSeedingTheCellsGuard(t *testing.T) {
	s := lookupSuite(t, deleteSuite)
	if s.BenchTime != deleteBenchTime {
		t.Errorf("the %s suite registers a %v loop and its cells are written for %v", s.Name, s.BenchTime, deleteBenchTime)
	}
	if len(s.Shapes) != 2 {
		t.Fatalf("the %s suite has %d shapes; it has one for each value size", s.Name, len(s.Shapes))
	}
	waits := []time.Duration{s.Shapes[0].Wait, s.Shapes[1].Wait}
	slices.Sort(waits)
	for i, size := range []int{deleteSmallValue, deleteLargeValue} {
		if waits[i] < deleteSeedBudget(size) {
			t.Errorf("the %s suite declares a wait of %v for its %d byte cells, and such a cell may spend %v seeding alone",
				s.Name, waits[i], size, deleteSeedBudget(size))
		}
	}
	for _, sh := range s.Shapes {
		cells := redisDeleteCellsPerSize()
		if sh.Cells != cells {
			t.Errorf("the %s suite shapes %d cells at one value size, and it runs %d at each", s.Name, sh.Cells, cells)
		}
	}
}

// redisDeleteCellsPerSize is how many cells B-RD-02 runs at one value size,
// which is both commands at both call sites.
func redisDeleteCellsPerSize() int { return len(deleteCells()) / 2 }

// TestTheWatchRegistrationDeclaresTheDrain holds B-RD-04's declared wait to the
// drain its cells take.
//
// The drain is the reason a change still between the server and this process is
// not counted as a loss, so it is spent by every feed cell and no loop measures
// it. A registration that declared less would be projecting a cell that cannot
// finish inside it.
func TestTheWatchRegistrationDeclaresTheDrain(t *testing.T) {
	s := lookupSuite(t, watchSuite)
	for _, sh := range s.Shapes {
		if sh.Wait < watchDrain {
			t.Errorf("the %s suite declares a wait of %v and each of its feed cells drains for %v", s.Name, sh.Wait, watchDrain)
		}
	}
}

// TestTheSweepsAreTheOnesTheDecisionsName decides that each cell list is the one
// its decision asks for rather than whatever was convenient.
//
// Each axis is read back from the cells. A sweep that dropped one of them would
// publish a comparison that looked complete: a delete table with one command, a
// compare-and-swap table with four candidates or a watch table with one source
// each reads as an answer and is a subset of the question.
func TestTheSweepsAreTheOnesTheDecisionsName(t *testing.T) {
	t.Run("the delete sweep", func(t *testing.T) {
		commands, sizes, sites := map[string]bool{}, map[int]bool{}, map[string]bool{}
		for _, p := range deleteCells() {
			commands[p.Command()] = true
			sizes[p.ValueLen] = true
			sites[p.Site] = true
		}
		for _, command := range []string{"DEL", "UNLINK"} {
			if !commands[command] {
				t.Errorf("the sweep has no %s cell, and criterion 37 is the comparison between the two", command)
			}
		}
		for _, size := range []int{deleteSmallValue, deleteLargeValue} {
			if !sizes[size] {
				t.Errorf("the sweep has no cell at %d bytes, and the difference between the commands is what it costs to free that much", size)
			}
		}
		for _, site := range []string{deleteSiteMany, deleteSitePrefix} {
			if !sites[site] {
				t.Errorf("the sweep has no %s cell, and the plan names it as one of the two call sites the command is inherited by", site)
			}
		}
	})

	t.Run("the compare-and-swap sweep", func(t *testing.T) {
		modes, contention := map[redis.CASMode]bool{}, map[int]bool{}
		for _, p := range casCells() {
			modes[p.Mode] = true
			contention[p.Contention] = true
		}
		for _, mode := range redis.CASModes() {
			if !modes[mode] {
				t.Errorf("the sweep has no %s cell, so criterion 34 would be decided from a table with a candidate missing", mode)
			}
		}
		if len(modes) != redisCASStrategiesHere() {
			t.Errorf("the sweep runs %d strategies and the driver offers %d", len(modes), redisCASStrategiesHere())
		}
		for _, level := range []int{casUncontended, casContended} {
			if !contention[level] {
				t.Errorf("the sweep has no cell at %d per cent contention, and the plan names both", level)
			}
		}
	})

	t.Run("the watch sweep", func(t *testing.T) {
		sources, conditions := map[string]bool{}, map[string]bool{}
		for _, p := range watchCells() {
			sources[p.Source] = true
			conditions[p.Condition] = true
		}
		for _, source := range []string{watchFeed, watchTracking} {
			if !sources[source] {
				t.Errorf("the sweep has no %s cell, and criterion 39 is the comparison between the two sources", source)
			}
		}
		for _, condition := range []string{watchKeepsUp, watchFallsBehind, watchCached, watchUncached} {
			if !conditions[condition] {
				t.Errorf("the sweep has no %s cell, and each source is measured under two conditions", condition)
			}
		}
	})
}

// redisCASStrategiesHere is how many candidates the driver offers, read from the
// driver rather than written down.
//
// The registration states the number instead, because reading this list there
// would link a Redis client into the program that prints the budget, and this is
// what holds the two together: a sixth candidate is measured by the cells at
// once and fails the count in the registration until somebody moves it.
func redisCASStrategiesHere() int { return len(redis.CASModes()) }

// TestTheCompareAndSwapSuiteSaysWhatItCouldNotReach holds B-RD-03 to the clause
// its criterion turns on, in both directions.
//
// The criterion is the fewest round trips among the strategies that pass
// conformance everywhere, and "everywhere" is Valkey 9 and a three-node cluster
// as well as the servers the stack pins. This suite opens one service, so what
// it owes is a statement rather than a number, and a statement nothing checks is
// one that goes missing in the next edit. Each cell prints it, so a run's own
// output carries what the run could not decide.
//
// The direction that was missing is the second. The lines were a hard-coded
// pair: true of every run this suite has made, and printed unchanged by a run
// that had covered either deployment, so nothing published was wrong and nothing
// could have made it wrong. They are now derived from what the census observed
// at the server, and the cases below are the four a server axis would produce.
// A suite that grew one and did not revisit this would fail here rather than go
// on printing that it had reached nothing.
func TestTheCompareAndSwapSuiteSaysWhatItCouldNotReach(t *testing.T) {
	redis8 := casServer{Asked: true, Flavour: "redis", Major: 8, Members: 1, Described: "redis 8, 1 member(s)"}
	valkey9 := casServer{Asked: true, Flavour: "valkey", Major: 9, Members: 1, Described: "valkey 9, 1 member(s)"}
	cluster := casServer{Asked: true, Flavour: "redis", Major: 8, Members: 3, Described: "redis 8, 3 member(s)"}
	silent := casServer{Described: "a server that did not answer INFO"}

	cases := []struct {
		name    string
		reached []casServer
		want    []string
		absent  []string
	}{
		{
			name:    "the deployment this stack runs it against",
			reached: []casServer{redis8},
			want:    []string{"valkey 9", "cluster"},
		},
		{
			name:    "a run that reached the server line the criterion names",
			reached: []casServer{redis8, valkey9},
			want:    []string{"cluster"},
			absent:  []string{"valkey 9"},
		},
		{
			name:    "a run that reached the arrangement it names",
			reached: []casServer{redis8, cluster},
			want:    []string{"valkey 9"},
			absent:  []string{"cluster"},
		},
		{
			name:    "a run that reached both, which owes nothing",
			reached: []casServer{valkey9, cluster},
			absent:  []string{"valkey 9", "cluster"},
		},
		{
			// A server that would not answer is not a server this run may
			// claim to have covered, whatever it was.
			name:    "a server that did not answer the question",
			reached: []casServer{silent},
			want:    []string{"valkey 9", "cluster"},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			owed := casCensus{taken: true, reached: c.reached}.NotReached()
			if len(c.want) == 0 && len(owed) != 0 {
				t.Fatalf("a run that reached every deployment the criterion names still owes %v", owed)
			}
			// What each line claims is read from its head rather than from the
			// whole of it, because the tail says what the run did reach and
			// naming a deployment there is the opposite of recording it as
			// untested.
			claimed := map[string]bool{}
			for _, line := range owed {
				head, _, split := strings.Cut(line, ": this run reached")
				if !split && !strings.Contains(line, "no server of this run") {
					t.Errorf("the line %q does not say what the run did reach, so a reader cannot tell a "+
						"mislabelled run from a run that measured the wrong deployment", line)
				}
				for _, deployment := range []string{"valkey 9", "cluster"} {
					if strings.Contains(strings.ToLower(head), deployment) {
						claimed[deployment] = true
					}
				}
			}
			for _, want := range c.want {
				if !claimed[want] {
					t.Errorf("what the run records as untested does not name %q: %v", want, owed)
				}
			}
			for _, gone := range c.absent {
				if claimed[gone] {
					t.Errorf("a run that reached %s still records it as untested: %v", gone, owed)
				}
			}
		})
	}

	// A census nobody took claims nothing either way, which is the third answer
	// and not a silent version of the first.
	if owed := (casCensus{}).NotReached(); len(owed) != 1 || !strings.Contains(owed[0], "not established") {
		t.Errorf("a run whose census was not taken records %v", owed)
	}
}

// TestTheUntestedLinesComeFromTheServerRatherThanFromAList is the fourth
// finding of the closing audit, decided at the join.
//
// The test above checks the rule against constructed observations. This checks
// that the rule is fed by the server, and it does it the only way a test can:
// by pointing the census at two deployments of the stack and requiring two
// different answers. A census that answered from a constant would give the same
// answer to both, which is the defect this replaces, and a derivation that is
// perfect and wired to nothing is the same defect one layer up.
//
// The second deployment is the Valkey 9 the compose file pins, which is one of
// the two the criterion names and which no cell of this suite dials. Reaching it
// from a test is not the same as measuring it: what it decides is that the
// suite's own account of what it did not reach is read from the server, and the
// line about Valkey 9 stays in every cell's output until a cell goes there.
func TestTheUntestedLinesComeFromTheServerRatherThanFromAList(t *testing.T) {
	pinned := takeCASCensus(t, benchAddress(t))
	if len(pinned.reached) == 0 {
		t.Fatal("the census opened no server at all, so nothing here is read from a deployment")
	}
	server := pinned.reached[0]
	switch {
	case !server.Asked:
		t.Fatalf("the census could not ask the server what it is: %+v", server)
	case server.Flavour == "" || server.Major == 0 || server.Members < 1:
		t.Fatalf("the server was read as %+v, which is not an answer the lines can be derived from", server)
	case server.isValkey9():
		t.Fatalf("the service this suite dials answered as %s, and the registration names the pinned Redis", server.Described)
	}
	// The stack pins Redis 8.2 for this suite, so this run owes both lines, and
	// each names what it did reach.
	owed := pinned.NotReached()
	if len(owed) != 2 {
		t.Errorf("a run against %s owes %d line(s): %v", server.Described, len(owed), owed)
	}
	for _, line := range owed {
		if !strings.Contains(line, server.Described) {
			t.Errorf("the line %q does not carry what the server said it is, %q", line, server.Described)
		}
	}

	// The same census against the other deployment, which is where a constant
	// and an observation part company.
	other := reachableService(t, integration.Valkey9)
	valkey := takeCASCensus(t, other).reached
	if len(valkey) == 0 {
		t.Fatal("the census opened no server against valkey")
	}
	if !valkey[0].isValkey9() {
		t.Fatalf("the census read the pinned valkey as %+v, so what a run records about its deployment is not read "+
			"from that deployment", valkey[0])
	}
	if owed := (casCensus{taken: true, reached: valkey}).NotReached(); len(owed) != 1 {
		t.Errorf("a run that reached %s owes %d line(s): %v", valkey[0].Described, len(owed), owed)
	}
}

// reachableService returns a service's address, skipping when nothing answers
// on it.
//
// A machine may have part of the stack up, and a test that failed there would
// be reporting the machine rather than the tree. What it must not do is pass
// there, which is why it skips rather than carries on with the one server it
// has.
func reachableService(t *testing.T, svc integration.Service) string {
	t.Helper()
	addr := benchAddressOf(t, svc)
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), benchHealthTimeout)
	defer cancel()
	if err := integration.Reachable(ctx, addr); err != nil {
		t.Skipf("nothing answers for %s at %s, so this run cannot compare two deployments: %v", svc, addr, err)
	}
	return addr
}

// TestEveryCellNamesTheServiceItNeeds decides the clause a smoke run reads.
//
// Every cell of these three suites skips on a machine with no container, and a
// skip that said only that it was skipped would leave whoever ran the smoke to
// guess which of the compose file's eight services was wanted. Both skips are
// rendered by one function, so the message is read here rather than by running a
// cell and reading what go test printed.
func TestEveryCellNamesTheServiceItNeeds(t *testing.T) {
	reason := benchAbsent("a short run starts no container")
	for _, want := range []string{string(benchBackend), "dev/integration/compose.yml", integration.EnabledVar} {
		if !strings.Contains(reason, want) {
			t.Errorf("the reason a cell prints when it does not run, %q, does not name %q", reason, want)
		}
	}
}

// TestNoCellReachesABackendWithoutPassingTheSkip decides that the skip is the
// only way to an address.
//
// A cell that built its own address would run against whatever was listening and
// would do it during an ordinary verify, which is the failure the one skip
// function exists to prevent. What this reads is the source of the package: every
// mention of the integration package's address is inside the one function that
// skips first.
func TestNoCellReachesABackendWithoutPassingTheSkip(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Fatal("this package has no source, so this test is checking nothing")
	}
	// The call is named in two halves so that this file does not match itself
	// and report its own source as the offence.
	needle := "integration." + "Address("
	for _, path := range files {
		source, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for i, line := range strings.Split(string(source), "\n") {
			if !strings.Contains(line, needle) {
				continue
			}
			if path != "cells_test.go" {
				t.Errorf("%s:%d reaches a backend address outside the one function that skips first", path, i+1)
			}
		}
	}
}

// lookupSuite returns a registration, failing when it has gone.
func lookupSuite(t *testing.T, name string) suites.Suite {
	t.Helper()
	s, ok := suites.Lookup(name)
	if !ok {
		t.Fatalf("no suite named %s is registered, so these cells are cells no campaign runs", name)
	}
	return s
}
