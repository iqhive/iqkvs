package etcdbench

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/suites"
	"github.com/iqhive/iqkvs/dev/integration"
)

// suiteName is the registration these cells belong to.
const suiteName = "etcdoverhead"

// TestTheSuiteStatesTheCellsItRuns holds the registration to the cells this
// package would actually run.
//
// The registry cannot count a cell: the cells are built in this test package,
// which it cannot import, so the number in the registration is what the suite is
// projected from and this is the only thing that can hold it true. A
// registration that counted fewer cells than the sweep runs would admit a suite
// the campaign cannot afford, and one that counted more would reserve time
// nobody spends.
func TestTheSuiteStatesTheCellsItRuns(t *testing.T) {
	s := lookupSuite(t)
	names := leafNames(registeredCells())
	if s.Cells != len(names) {
		t.Errorf("the %s suite states %d cells and its match selects %d", s.Name, s.Cells, len(names))
	}
	for _, name := range names {
		if !s.Selects(name) {
			t.Errorf("the %s suite does not select %s", s.Name, name)
		}
	}
	if s.Selects("BenchmarkReadMostly/engine=readmostly/ratio=10:1") {
		t.Errorf("the %s suite selects a cell of another family", s.Name)
	}
}

// TestTheCellsTheSuiteLeavesOutAreExactlyTheParallelOnes decides the one
// narrowing this suite makes against the shape it is an instance of.
//
// The shape's sweep names three goroutine counts and this suite registers the
// cells of one, because the preparation of a cell the iteration ramp repeats
// does not fit the guard on this backend. That is a narrowing of what is
// measured and it has to be exact: a match that also dropped a value size or an
// operation would be a suite reporting a different sweep under the same shape,
// and a reader comparing this driver's rows with another's would be comparing
// two different tables. So the difference between what the benchmark runs and
// what the suite selects is asserted to be the goroutine axis and nothing else.
func TestTheCellsTheSuiteLeavesOutAreExactlyTheParallelOnes(t *testing.T) {
	s := lookupSuite(t)
	for _, p := range benchCells() {
		for _, name := range leafNames([]harness.RemoteParams{p}) {
			selected := s.Selects(name)
			if p.Parallel == 1 && !selected {
				t.Errorf("the %s suite leaves out %s, which runs on one goroutine", s.Name, name)
			}
			if p.Parallel > 1 && selected {
				t.Errorf("the %s suite selects %s, whose preparation the iteration ramp repeats", s.Name, name)
			}
		}
	}
}

// TestTheCellNamesAreUnique is what makes a row attributable: two cells with one
// name are two measurements nobody can tell apart, and these names have to stay
// unique once the arm is appended to them.
func TestTheCellNamesAreUnique(t *testing.T) {
	seen := map[string]bool{}
	for _, name := range leafNames(benchCells()) {
		if seen[name] {
			t.Errorf("two benchmarks are named %s", name)
		}
		seen[name] = true
	}
}

// TestTheShapesCoverEveryCellTheSuiteRuns holds the registration's division of
// its cells to the division the sweep actually makes.
//
// Every cell the suite selects prepares once, because it counts its iterations
// with the framework's own loop, and every one of them populates the shape's
// keyspace through a backend that persists each write. So one shape covers all
// of them and none is left at the ordinary allowance; a cell left unshaped would
// be charged a preparation this suite does not make.
func TestTheShapesCoverEveryCellTheSuiteRuns(t *testing.T) {
	s := lookupSuite(t)
	shaped := 0
	for _, sh := range s.Shapes {
		if got := max(sh.Setups, 1); got != 1 {
			t.Errorf("the %s suite shapes %d cells as running %d setups, and every cell it selects prepares once",
				s.Name, sh.Cells, got)
		}
		if sh.Setup <= harness.SetupAllowance {
			t.Errorf("the %s suite charges a preparation %v, which is the ordinary allowance or less; a population "+
				"written one key at a time through this backend is not an ordinary preparation", s.Name, sh.Setup)
		}
		shaped += sh.Cells
	}
	if shaped != s.Cells {
		t.Errorf("the %s suite states %d cells and shapes %d", s.Name, s.Cells, shaped)
	}
}

// TestTheRampedShapeThisPopulationWouldNeedIsRefused shows the registry refusing
// the registration the goroutine half of the sweep would need.
//
// It is the other side of the skip those cells take. The claim is that a
// preparation which writes this keyspace through this backend does not fit the
// budget one setup of a cell the iteration ramp repeats may have, and a claim a
// benchmark makes about itself in a comment is not one anybody can check. So the
// shape those cells would be registered under is built here from the charge this
// suite actually makes for a preparation and offered to the registry, which
// refuses it and names the guard. A day when this test stops failing to register
// is a day when the charge has come down far enough that the parallel cells can
// be registered, which is the change this test exists to force somebody to make
// deliberately.
func TestTheRampedShapeThisPopulationWouldNeedIsRefused(t *testing.T) {
	s := lookupSuite(t)
	if len(s.Shapes) == 0 {
		t.Fatal("the suite shapes no cells, so there is no preparation charge to build the refused shape from")
	}
	scratch := suites.Suite{
		Name:        suiteName + "-ramped",
		Description: "the goroutine half of the sweep, as it would have to be registered",
		Package:     s.Package,
		Match:       s.Match,
		BenchTime:   s.BenchTime,
		Count:       s.Count,
		Cells:       s.Cells,
		Shapes: []suites.Shape{{
			Cells:  s.Cells,
			Setups: harness.RampRuns,
			Setup:  s.Shapes[0].Setup,
		}},
		Backend: s.Backend,
	}

	refusal := registerRefusal(t, scratch)
	if refusal == "" {
		t.Fatalf("the registry accepted %d cells charged %v a setup and run %d times an execution, so the parallel "+
			"cells could be registered and this suite is narrower than it needs to be",
			scratch.Cells, scratch.Shapes[0].Setup, harness.RampRuns)
	}
	if !strings.Contains(refusal, "the guard would fail") {
		t.Errorf("the registry refused the shape as %q, which does not name the guard that would fail the cell", refusal)
	}
}

// registerRefusal returns what the registry said about a suite it would not
// take, or the empty string if it took it.
//
// Register reports a malformed registration by panicking, because a suite the
// registry cannot describe is a campaign that must not start, and it rejects
// this one before it is added to the registry, so nothing here leaves a suite
// behind. The recovery is here rather than in the test so that the test reads as
// the question it is asking.
func registerRefusal(t *testing.T, s suites.Suite) (refusal string) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			refusal = strings.TrimPrefix(fmt.Sprint(r), "suites: ")
		}
	}()
	suites.Register(s)
	return ""
}

// TestTheSuiteIsOutOfTheCampaignBecauseItNeedsAServer decides the reason this
// suite does not spend the campaign's ceiling.
//
// It is not on demand: the driver report's eleventh item is a release obligation for a
// Tier 1 driver rather than a measurement somebody asks for. What keeps it out
// of a campaign on a machine with no container is that it names a backend, and
// the registry is where that is said.
func TestTheSuiteIsOutOfTheCampaignBecauseItNeedsAServer(t *testing.T) {
	s := lookupSuite(t)
	if s.Backend == "" {
		t.Error("the suite names no backend, so a campaign on a machine with no container would reserve time for cells that all skip")
	}
	// The registration names the backend as a string and the cells reach it
	// through the integration package's own constant, and nothing else relates
	// the two. A registration naming a service the stack does not define would
	// report a suite waiting on a container nobody starts, and the runner would
	// print the name without ever checking it, so the two are held together
	// here.
	if s.Backend != string(benchService) {
		t.Errorf("the %s suite says it needs the %s backend and its cells dial %s", s.Name, s.Backend, benchService)
	}
	// The registration has one backend field and the sweep has two
	// topologies, so the field names the standalone service and every service
	// either topology dials is held to the compose file here. A cell dialling
	// a service the stack does not define is a cell that fails in a campaign
	// rather than one that says why it did not run.
	for _, topology := range benchTopologies() {
		for _, svc := range benchServices(topology) {
			if !slices.Contains(integration.Services(), svc) {
				t.Errorf("the cells dial %s, which dev/integration/compose.yml does not define", svc)
			}
		}
	}
	if s.OnDemand {
		t.Error("the suite is on demand, which would leave an the driver report obligation resting on a run nobody makes unless they ask")
	}
	for _, other := range suites.CampaignSuites() {
		if other.Name == suiteName {
			t.Error("the suite is in the campaign a machine with no container runs, where every one of its cells skips")
		}
	}
}

// TestTheSuiteClaimsNoIdentifierAndNoCriterion pins the one thing about this
// registration that a later reader is most likely to correct by mistake.
//
// The design names an identifier for the Redis comparison and one for the
// memcached comparison and none for this one, and etcd lease allocation and etcd batched reads belong to
// the lease strategies and the batched-read forms, which are other cells
// entirely. A registration that claimed either would send a reader who followed
// the citation to evidence the decision was not made from, which is the failure
// the rule on Provides exists to prevent. The same goes for a criterion:
// no record of this phase is computed from these cells.
func TestTheSuiteClaimsNoIdentifierAndNoCriterion(t *testing.T) {
	s := lookupSuite(t)
	if len(s.Provides) != 0 {
		t.Errorf("the %s suite implements %v, and the design names no identifier for an etcd overhead comparison",
			s.Name, s.Provides)
	}
	if len(s.Criteria) != 0 {
		t.Errorf("the %s suite informs criterion %v, and no record of this phase is computed from these cells",
			s.Name, s.Criteria)
	}
}

// leafNames returns the name of every benchmark these cells run, as go test
// prints it.
func leafNames(cells []harness.RemoteParams) []string {
	out := make([]string, 0, 2*len(cells))
	for _, p := range cells {
		for _, arm := range []string{harness.RemoteRawArm, harness.RemoteAdapterArm} {
			out = append(out, "BenchmarkEtcdOverhead/"+p.Name()+"/arm="+arm)
		}
	}
	return out
}

// lookupSuite returns the registration, failing when it has gone.
func lookupSuite(t *testing.T) suites.Suite {
	t.Helper()
	s, ok := suites.Lookup(suiteName)
	if !ok {
		t.Fatalf("no suite named %s is registered, so these cells are cells no campaign runs", suiteName)
	}
	return s
}

// TestTheRegistrationDeclaresEveryServiceTheCellsOpen is the fourth finding of
// the closing audit.
func TestTheRegistrationDeclaresEveryServiceTheCellsOpen(t *testing.T) {
	s := lookupSuite(t)
	opened := map[string]bool{}
	for _, topology := range benchTopologies() {
		for _, svc := range benchServices(topology) {
			opened[string(svc)] = true
		}
	}
	declared := s.Services()
	for svc := range opened {
		if !slices.Contains(declared, svc) {
			t.Errorf("the cells open %s and the registration declares %v, so the manifest would not record it", svc, declared)
		}
	}
	for _, svc := range declared {
		if !opened[svc] {
			t.Errorf("the registration declares %s and no cell opens it, so the manifest would name a server this suite never spoke to", svc)
		}
	}
}
