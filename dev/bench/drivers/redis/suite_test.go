package redisbench

import (
	"slices"
	"testing"

	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/suites"
	"github.com/iqhive/iqkvs/dev/integration"
)

// suiteName is the registration these cells belong to.
const suiteName = "redis"

// TestTheSuiteStatesTheCellsItRuns holds the registration to the cells this
// package would actually run.
//
// The registry cannot count a cell: the cells are built in this test package,
// which it cannot import, so the number in the registration is what the suite
// is projected from and this is the only thing that can hold it true. A
// registration that counted fewer cells than the family runs would admit a
// suite the campaign cannot afford, and one that counted more would reserve
// time nobody spends.
func TestTheSuiteStatesTheCellsItRuns(t *testing.T) {
	s := lookupSuite(t)
	names := leafNames()
	if s.Cells != len(names) {
		t.Errorf("the %s suite states %d cells and this package runs %d", s.Name, s.Cells, len(names))
	}
	for _, name := range names {
		if !s.Selects(name) {
			t.Errorf("the %s suite does not select %s", s.Name, name)
		}
	}
	if s.Selects("BenchmarkMemcachedOverhead/driver=memcached-text/topology=standalone") {
		t.Errorf("the %s suite selects a cell of another driver's family", s.Name)
	}
}

// TestTheCellNamesAreUnique is what makes a row attributable: two cells with
// one name are two measurements nobody can tell apart, and these names have to
// stay unique once the arm is appended to them.
func TestTheCellNamesAreUnique(t *testing.T) {
	seen := map[string]bool{}
	for _, name := range leafNames() {
		if seen[name] {
			t.Errorf("two benchmarks are named %s", name)
		}
		seen[name] = true
	}
}

// TestTheShapesCoverEveryCellThatPreparesExpensively holds the registration's
// division of the cells to the division the family actually makes.
//
// A cell of one goroutine prepares once and a parallel cell has its preparation
// repeated by the iteration ramp, so the projection charges the two differently
// and the registration has to say how many of each it has. A shape naming the
// wrong number is a projection of a suite nobody runs.
func TestTheShapesCoverEveryCellThatPreparesExpensively(t *testing.T) {
	s := lookupSuite(t)

	serial, parallel := 0, 0
	for _, p := range benchCells() {
		if p.Parallel == 1 {
			serial++
			continue
		}
		parallel++
	}
	// Both arms of every cell, because each arm prepares for itself.
	serial *= 2
	parallel *= 2

	shaped := map[int]int{}
	for _, sh := range s.Shapes {
		shaped[max(sh.Setups, 1)] += sh.Cells
	}
	if shaped[1] != serial {
		t.Errorf("the %s suite shapes %d cells as preparing once and the family has %d", s.Name, shaped[1], serial)
	}
	if shaped[harness.RampRuns] != parallel {
		t.Errorf("the %s suite shapes %d cells as having their preparation repeated by the ramp and the family has %d",
			s.Name, shaped[harness.RampRuns], parallel)
	}
	if shaped[1]+shaped[harness.RampRuns] != s.Cells {
		t.Errorf("the %s suite states %d cells and shapes %d, which do not add up", s.Name, s.Cells, shaped[1]+shaped[harness.RampRuns])
	}
}

// TestBothClientLibrariesAreSwept decides that the comparison has four
// subjects rather than two.
//
// criterion 38 is which of two client libraries a caller should prefer,
// and a sweep that measured one of them would answer it from a subset without
// saying so. What this reads is the cell list: every cell names a library this
// suite has, both libraries have cells, and the two have the same number of
// them, since a comparison between two unequal sweeps is not a comparison.
//
// It stops there, and the reason is worth stating because the sentence it used
// to carry did not. Whether each cell's fixture is built from the library its
// name carries cannot be decided from a list of names: the fixture has to be
// opened and the arms it returns have to be looked at.
// TestTheFixtureBuildsTheLibraryEachCellNames does that against an in-process
// Redis, which is the one thing in this suite that needs no container.
func TestBothClientLibrariesAreSwept(t *testing.T) {
	counts := map[library]int{}
	for _, p := range benchCells() {
		lib := libraryOf(p)
		if lib == "" {
			t.Errorf("the cell %s names no client library this suite has", p.Name())
			continue
		}
		counts[lib]++
	}
	for _, lib := range libraries() {
		if counts[lib] == 0 {
			t.Errorf("no cell runs %s, so criterion 38 would be decided from one client library", lib)
		}
	}
	if counts[rueidisLibrary] != counts[goredisLibrary] {
		t.Errorf("the sweep runs %d cells on %s and %d on %s; a comparison between two unequal sweeps is not a comparison",
			counts[rueidisLibrary], rueidisLibrary, counts[goredisLibrary], goredisLibrary)
	}
}

// TestRedisSweepCoversBothClients decides that the cell list is the
// design's rather than whatever was convenient.
//
// The sweep is written out in full there: the five operations, two value sizes,
// three goroutine counts, and two topologies. A suite that dropped one of them
// would publish a comparison that looked complete, so each axis is read back
// from the cells rather than trusted.
func TestRedisSweepCoversBothClients(t *testing.T) {
	ops := map[harness.RemoteOp]bool{}
	vals := map[int]bool{}
	pars := map[int]bool{}
	tops := map[string]bool{}
	for _, p := range benchCells() {
		ops[p.Op] = true
		vals[p.ValueLen] = true
		pars[p.Parallel] = true
		tops[p.Topology] = true
	}

	for _, op := range []harness.RemoteOp{
		harness.RemoteHit, harness.RemoteMiss, harness.RemoteWrite,
		harness.RemoteBatch, harness.RemotePipeline,
	} {
		if !ops[op] {
			t.Errorf("the sweep has no %s cell, and section 34 names one", op)
		}
	}
	for _, size := range harness.RemoteValueLens() {
		if !vals[size] {
			t.Errorf("the sweep has no cell at %d bytes", size)
		}
	}
	for _, par := range harness.RemoteParallelism() {
		if !pars[par] {
			t.Errorf("the sweep has no cell at %d goroutines", par)
		}
	}
	for _, topology := range []string{harness.RemoteStandalone, harness.RemoteCluster} {
		if !tops[topology] {
			t.Errorf("the sweep has no %s cell, and section 34 names one", topology)
		}
	}
}

// TestTheSuiteIsOutOfTheCampaignBecauseItNeedsAServer decides the reason this
// suite does not spend the campaign's ceiling.
//
// It is not on demand: its cells inform criterion 38 and it implements
// the identifier section 34 cites, so a campaign with the stack up runs it,
// and section 6's tier table puts it on every release for a Tier 1 driver.
// What keeps it out of a campaign without one is that it names a backend, and
// the registry is where that is said.
func TestTheSuiteIsOutOfTheCampaignBecauseItNeedsAServer(t *testing.T) {
	s := lookupSuite(t)
	if s.Backend == "" {
		t.Error("the suite names no backend, so a campaign on a machine with no container would reserve time for cells that all skip")
	}
	if s.OnDemand {
		t.Error("the suite is on demand, which would leave criterion 38 resting on a measurement nobody takes unless they ask")
	}
	if !slices.Contains(s.Provides, "B-RD-01") {
		t.Error("the suite does not implement B-RD-01, and section 34 cites it")
	}
	for _, s := range suites.CampaignSuites() {
		if s.Name == suiteName {
			t.Error("the suite is in the campaign a machine with no container runs, where every one of its cells skips")
		}
	}
}

// leafNames returns the name of every benchmark this package runs, as go test
// prints it.
func leafNames() []string {
	cells := benchCells()
	out := make([]string, 0, 2*len(cells))
	for _, p := range cells {
		for _, arm := range []string{harness.RemoteRawArm, harness.RemoteAdapterArm} {
			out = append(out, "BenchmarkRedisOverhead/"+p.Name()+"/arm="+arm)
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

// TestTheRegistrationDeclaresEveryServiceTheCellsOpen prevents the registry
// from recording a deployment different from the services the cells open.
func TestTheRegistrationDeclaresEveryServiceTheCellsOpen(t *testing.T) {
	s := lookupSuite(t)
	opened := map[string]bool{}
	for _, topology := range benchTopologies() {
		for _, svc := range benchServices(topology) {
			if !slices.Contains(integration.Services(), svc) {
				t.Errorf("the cells open %s, which the integration service registry does not define", svc)
			}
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
	// The one the runner gates on is still one of them, because a suite whose
	// backend no cell opens is a suite the runner would wait on a container for
	// and never use.
	if !opened[s.Backend] {
		t.Errorf("the suite names the %s backend and no cell opens it", s.Backend)
	}
}
