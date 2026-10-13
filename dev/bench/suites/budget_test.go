package suites

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
)

// TestEverySuiteCanBeProjected fails for every registered suite whose cost
// cannot be known before it runs. That is the suite that would have been
// discovered to take an afternoon by taking one: a registration without a
// cell count, or a composite whose members do not add up. The message names
// the suite, and the cells package is where the count comes from.
func TestEverySuiteCanBeProjected(t *testing.T) {
	for _, s := range All() {
		if _, err := Project(s); err != nil {
			t.Error(err)
		}
	}
}

// TestEverySuiteFitsTheSuiteBudget holds each suite that can be projected to
// the suite budget, before anything is run. A suite that cannot be projected
// is reported by TestEverySuiteCanBeProjected and not again here.
func TestEverySuiteFitsTheSuiteBudget(t *testing.T) {
	for _, s := range All() {
		p, err := Project(s)
		if err != nil {
			continue
		}
		if p.OverBudget() {
			t.Errorf("suite %s runs %d cells %d times and projects to %v, over the %v suite budget",
				s.Name, p.Cells, s.Count, p.Duration.Round(time.Second), harness.SuiteBudget)
		}
	}
}

// TestTheCampaignFitsTheTotalBudget holds the whole campaign to the total
// budget. Until every suite has a count the total is a lower bound, and the
// test fails either way: on an incomplete campaign because the constraint
// cannot be shown to hold, and on a complete one only when it does not.
func TestTheCampaignFitsTheTotalBudget(t *testing.T) {
	c := ProjectCampaign()
	if !c.Complete() {
		names := make([]string, 0, len(c.Unprojected))
		for _, err := range c.Unprojected {
			names = append(names, campaignSuiteOf(err))
		}
		t.Errorf("the campaign cannot be totalled until every suite has a count; %s have none, and the %d suites that can be projected come to %v of the %v budget",
			strings.Join(names, ", "), len(c.Projected), c.Total.Round(time.Second), harness.TotalBudget)
	}
	if c.OverBudget() {
		t.Errorf("the campaign projects to %v, over the %v total budget", c.Total.Round(time.Second), harness.TotalBudget)
	}
}

// campaignSuiteOf extracts the suite name from a projection error, which
// always begins "suite <name> ...".
func campaignSuiteOf(err error) string {
	fields := strings.Fields(err.Error())
	if len(fields) < 2 || fields[0] != "suite" {
		return err.Error()
	}
	return fields[1]
}

// TestTheCampaignRunsEachCellOnce checks that a composite stands in for its
// members: every member is registered, is not itself a composite, and is left
// out of the campaign, while every other suite is in it.
func TestTheCampaignRunsEachCellOnce(t *testing.T) {
	inCampaign := map[string]bool{}
	for _, s := range CampaignSuites() {
		inCampaign[s.Name] = true
	}
	members := map[string]string{}
	for _, s := range All() {
		for _, m := range s.Members {
			member, ok := Lookup(m)
			if !ok {
				t.Errorf("suite %s has member %s, which is not registered", s.Name, m)
				continue
			}
			if len(member.Members) > 0 {
				t.Errorf("suite %s has member %s, which is itself a composite", s.Name, m)
			}
			if inCampaign[m] {
				t.Errorf("suite %s is a member of %s and the campaign runs it as well", m, s.Name)
			}
			if other, seen := members[m]; seen {
				t.Errorf("suite %s is a member of both %s and %s, so a campaign that ran both would run it twice", m, other, s.Name)
			}
			members[m] = s.Name
		}
	}
	for _, s := range All() {
		if _, isMember := members[s.Name]; isMember || inCampaign[s.Name] {
			continue
		}
		if !s.OnDemand && s.Backend == "" {
			t.Errorf("suite %s is a member of nothing, is not on demand, names no backend, and the campaign leaves it out", s.Name)
		}
	}
	for _, s := range All() {
		if s.OnDemand && inCampaign[s.Name] {
			t.Errorf("suite %s is on demand and the campaign runs it", s.Name)
		}
	}
	if len(inCampaign) == 0 {
		t.Fatal("the campaign runs no suites")
	}
}

// TestEverySuiteRunsAtTheBudget is what Register already refuses, kept as a
// test so that the rule is stated where a reader looks for it: no suite runs
// its loops longer than the budget's bench time, and every suite repeats each
// cell the budget's count.
func TestEverySuiteRunsAtTheBudget(t *testing.T) {
	for _, s := range All() {
		if s.BenchTime <= 0 || s.BenchTime > harness.BenchTime {
			t.Errorf("suite %s runs its loops for %v; the budget allows %v", s.Name, s.BenchTime, harness.BenchTime)
		}
		if s.Count != harness.Count {
			t.Errorf("suite %s repeats each cell %d times; the budget says %d", s.Name, s.Count, harness.Count)
		}
	}
}

// TestCheckRefusesWhatTheBudgetForbids drives the registration check with each
// thing it exists to refuse, so that a suite registered outside the budget
// fails at init rather than being projected as if it were inside it.
func TestCheckRefusesWhatTheBudgetForbids(t *testing.T) {
	good := Suite{
		Name: "t", Package: cellsPkg, Match: "^BenchmarkX$",
		BenchTime: harness.BenchTime, Count: harness.Count, Cells: 1,
	}
	if err := good.check(); err != nil {
		t.Fatalf("a suite inside the budget was refused: %v", err)
	}
	cases := []struct {
		name string
		edit func(s *Suite)
		want string
	}{
		{"a loop over the bench time", func(s *Suite) { s.BenchTime = harness.BenchTime + time.Millisecond }, "at most"},
		{"no bench time", func(s *Suite) { s.BenchTime = 0 }, "no bench time"},
		{"one count too many", func(s *Suite) { s.Count = harness.Count + 1 }, "budget says"},
		{"one count too few", func(s *Suite) { s.Count = harness.Count - 1 }, "budget says"},
		{"a match go test would refuse", func(s *Suite) { s.Match = "^Benchmark(" }, "would refuse"},
		{"a negative cell count", func(s *Suite) { s.Cells = -1 }, "cells"},
		{"a composite with cells of its own", func(s *Suite) { s.Members = []string{"rm"} }, "composite"},
		{"a suite that is its own member", func(s *Suite) { s.Cells, s.Members = 0, []string{"t"} }, "member of itself"},
		{"a member listed twice", func(s *Suite) { s.Cells, s.Members = 0, []string{"rm", "rm"} }, "twice"},
		{"a shape of no cells", func(s *Suite) { s.Shapes = []Shape{{Wait: time.Second}} }, "at least one"},
		{"a shape of more cells than the suite runs", func(s *Suite) { s.Shapes = []Shape{{Cells: s.Cells + 1}} }, "cells the suite has"},
		{"a shape with a negative wait", func(s *Suite) { s.Shapes = []Shape{{Cells: 1, Wait: -time.Second}} }, "negative"},
		{"a shape charging a setup the guard would fail", func(s *Suite) {
			s.Shapes = []Shape{{Cells: 1, Setup: harness.SetupsBudget(1) + time.Millisecond}}
		}, "the guard allows one setup"},
		{"a shape charging a ramped setup the guard would fail", func(s *Suite) {
			s.Shapes = []Shape{{Cells: 1, Setups: harness.RampRuns, Setup: harness.SetupBudget + time.Millisecond}}
		}, "the guard allows one setup"},
		{"a shape declaring an execution over the cell budget", func(s *Suite) {
			s.Shapes = []Shape{{Cells: 1, Wait: harness.CellBudget}}
		}, "over the 3s cell budget"},
		// The shape the parallel suite carried for a round: a ramp of setups
		// each charged twice what the guard allows one, which came to five
		// seconds an execution against a three second ceiling and was
		// projected, printed and believed.
		{"the shape that declared its way past the ceiling", func(s *Suite) {
			s.Shapes = []Shape{{Cells: 1, Setups: harness.RampRuns, Setup: 2 * harness.SetupBudget}}
		}, "the guard allows one setup"},
		{"an on-demand suite a decision rests on", func(s *Suite) {
			s.OnDemand, s.Criteria = true, []int{7, 25}
		}, "criterion 7, 25"},
		{"a composite that shapes its own cells", func(s *Suite) {
			s.Cells, s.Members, s.Shapes = 0, []string{"rm"}, []Shape{{Cells: 1}}
		}, "sum of its members"},
		{"an on-demand suite a record may cite", func(s *Suite) {
			s.OnDemand, s.Provides = true, []string{"B-RM-01"}
		}, "the campaign does not make"},
		{"a dialled service with no name", func(s *Suite) { s.Dials = []string{""} }, "no name"},
		{"a service dialled twice", func(s *Suite) {
			s.Dials = []string{"rediscluster1", "rediscluster1"}
		}, "twice"},
		{"the backend dialled again beside itself", func(s *Suite) {
			s.Backend, s.Dials = "redis8", []string{"redis8"}
		}, "recorded twice"},
	}
	for _, c := range cases {
		s := good
		c.edit(&s)
		err := s.check()
		if err == nil {
			t.Errorf("%s was accepted", c.name)
			continue
		}
		if !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s was refused with %q, which does not say %q", c.name, err, c.want)
		}
	}
}

// TestSelectsFollowsGoTest pins Selects to the matching rule go test applies
// to -bench, over the patterns the registrations actually use, so that the
// count the cells package computes with it is the count a run would time.
func TestSelectsFollowsGoTest(t *testing.T) {
	cases := []struct {
		match, path string
		want        bool
	}{
		// A top-level anchor selects the family's cells and nothing beside it.
		{"^BenchmarkReadMostly$", "BenchmarkReadMostly/engine=readmostly/ratio=1e6:1", true},
		{"^BenchmarkReadMostly$", "BenchmarkReadMostlyTail/engine=readmostly", false},
		{"^BenchmarkReadMostly$", "BenchmarkBalanced/engine=readmostly", false},
		// Alternation inside parentheses is one part, not several depths.
		{"^Benchmark(Distributions|Misses|ValueSizes)$", "BenchmarkMisses/engine=x/hit=50", true},
		{"^Benchmark(Distributions|Misses|ValueSizes)$", "BenchmarkParallel/engine=x", false},
		// A second depth filters the sub-benchmarks, and a name that stops
		// before it is run to find them and never timed.
		{"^BenchmarkStatsUnsafeBuild$/^unsafe=off$", "BenchmarkStatsUnsafeBuild/unsafe=off/api=view/engine=x", true},
		{"^BenchmarkStatsUnsafeBuild$/^unsafe=off$", "BenchmarkStatsUnsafeBuild/unsafe=on/api=view/engine=x", false},
		{"^BenchmarkStatsUnsafeBuild$/^unsafe=off$", "BenchmarkStatsUnsafeBuild", false},
		// Each depth is matched unanchored, as go test matches it.
		{"ReadMostly", "BenchmarkReadMostly/engine=x", true},
		{".", "BenchmarkMapGet", true},
		// A bar at the top level is an alternation of whole patterns.
		{"^BenchmarkA$|^BenchmarkB$/^k=1$", "BenchmarkB/k=1", true},
		{"^BenchmarkA$|^BenchmarkB$/^k=1$", "BenchmarkB/k=2", false},
		{"^BenchmarkA$|^BenchmarkB$/^k=1$", "BenchmarkA/k=2", true},
		// A slash inside brackets does not split, and an escaped one does not.
		{"^Benchmark[a/b]+$", "Benchmarkab/k=1", true},
		{`^BenchmarkX\/y$`, "BenchmarkX/y", false},
	}
	for _, c := range cases {
		s := Suite{Match: c.match}
		if got := s.Selects(c.path); got != c.want {
			t.Errorf("match %q selects %q: %v, want %v", c.match, c.path, got, c.want)
		}
	}
}

// TestSelectsIsFalseForAMatchThatDoesNotCompile keeps Selects total on a
// record Register never saw, because the cells package builds Suite values
// only through Lookup but a test elsewhere might not.
func TestSelectsIsFalseForAMatchThatDoesNotCompile(t *testing.T) {
	if (Suite{Match: "("}).Selects("BenchmarkX") {
		t.Error("a match that does not compile selected a cell")
	}
}

// TestProjectionIsCellsTimesCountAtTheSuitesLoop pins the projection of a
// registered suite to the harness arithmetic, and a composite's to the sum of
// its members, so that the runner and this package cannot drift apart on what
// a suite costs.
func TestProjectionIsCellsTimesCountAtTheSuitesLoop(t *testing.T) {
	for _, s := range All() {
		p, err := Project(s)
		if err != nil {
			continue
		}
		if p.Executions() != p.Cells*s.Count {
			t.Errorf("suite %s executes %d cells %d times as %d executions", s.Name, p.Cells, s.Count, p.Executions())
		}
		if len(s.Members) == 0 {
			shaped, want := 0, time.Duration(0)
			for _, sh := range s.Shapes {
				shaped += sh.Cells
				want += harness.ProjectedAt(sh.Cells, s.Count, sh.execution(s.BenchTime))
			}
			want += harness.Projected(p.Cells-shaped, s.Count, s.BenchTime)
			if p.Duration != want {
				t.Errorf("suite %s projects to %v, and the harness says %v", s.Name, p.Duration, want)
			}
			continue
		}
		cells, total := 0, time.Duration(0)
		for _, m := range s.Members {
			mp, err := Project(mustLookup(t, m))
			if err != nil {
				t.Errorf("suite %s: %v", s.Name, err)
				continue
			}
			cells += mp.Cells
			total += mp.Duration
		}
		if p.Cells != cells {
			t.Errorf("composite %s has %d cells and its members %d", s.Name, p.Cells, cells)
		}
		if p.Duration != total {
			t.Errorf("composite %s projects to %v and its members to %v", s.Name, p.Duration, total)
		}
	}
}

// TestProjectRefusesWhatItCannotKnow checks each way a projection can fail,
// on records that are not registered, so that the failing test a missing
// count produces is known to be the one described on Suite.Cells.
func TestProjectRefusesWhatItCannotKnow(t *testing.T) {
	base := Suite{Name: "t", BenchTime: harness.BenchTime, Count: harness.Count}
	cases := []struct {
		name string
		edit func(s *Suite)
		want string
	}{
		{"no count", func(*Suite) {}, "no cell count"},
		{"an unregistered member", func(s *Suite) { s.Members = []string{"nosuch"} }, "not registered"},
		{"a composite member", func(s *Suite) { s.Members = []string{"release"} }, "itself a composite"},
	}
	for _, c := range cases {
		s := base
		c.edit(&s)
		_, err := Project(s)
		if err == nil {
			t.Errorf("%s was projected", c.name)
			continue
		}
		if !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s was refused with %q, which does not say %q", c.name, err, c.want)
		}
		if campaignSuiteOf(err) != "t" {
			t.Errorf("%s was refused with %q, which does not name the suite first", c.name, err)
		}
	}
}

func mustLookup(t *testing.T, name string) Suite {
	t.Helper()
	s, ok := Lookup(name)
	if !ok {
		t.Fatalf("no suite is registered as %q", name)
	}
	return s
}

// TestAShapeChargesOnlyTheCellsItNames holds the projection to the division a
// mixed suite rests on: a shape charges its own cells and every cell it does
// not name is charged the guarded execution. The sweeper suite is the reason
// this has to hold, because its refresh cells wait and its refusal cells do
// not, and a shape that spread the wait over both would refuse the suite for a
// cost half its cells do not have.
func TestAShapeChargesOnlyTheCellsItNames(t *testing.T) {
	const wait = 2 * time.Second
	s := Suite{
		Name: "t", Package: cellsPkg, Match: "^BenchmarkX$",
		BenchTime: harness.BenchTime, Count: harness.Count, Cells: 4,
		Shapes: []Shape{{Cells: 1, Wait: wait}},
	}
	p, err := Project(s)
	if err != nil {
		t.Fatal(err)
	}
	want := harness.Projected(3, harness.Count, harness.BenchTime) +
		harness.ProjectedAt(1, harness.Count, harness.Execution{Setups: 1, Setup: harness.SetupAllowance, Loop: harness.BenchTime, Wait: wait})
	if p.Duration != want {
		t.Errorf("a suite of four cells with one waiting cell projects to %v, want %v", p.Duration, want)
	}
	if p.Cells != 4 {
		t.Errorf("the projection counts %d cells, and the suite runs 4", p.Cells)
	}
}

// TestAShapeStatesTheSetupsAndTheAllowanceItMeans checks the two ways a shape
// can say a setup costs more than the default: run again by the iteration
// ramp, and a population the ordinary allowance does not cover. Both are
// properties of the cells that no registration could state before the first
// campaign found them, and a shape that quietly fell back to the default would
// leave the projection exactly as wrong as it was.
func TestAShapeStatesTheSetupsAndTheAllowanceItMeans(t *testing.T) {
	base := Suite{
		Name: "t", Package: cellsPkg, Match: "^BenchmarkX$",
		BenchTime: harness.BenchTime, Count: harness.Count, Cells: 1,
	}
	const ramp, population = harness.RampRuns, harness.PopulationAllowance
	// One below what the guard allows a setup the ramp repeats, so that the
	// case states the costliest ramp a registration may declare.
	const ramped = harness.SetupBudget - time.Millisecond
	cases := []struct {
		name  string
		shape Shape
		want  time.Duration
	}{
		{"the default", Shape{Cells: 1}, harness.SetupAllowance + harness.BenchTime},
		{"the ramp", Shape{Cells: 1, Setups: ramp}, ramp*harness.SetupAllowance + harness.BenchTime},
		{"a population", Shape{Cells: 1, Setup: population}, population + harness.BenchTime},
		{"both", Shape{Cells: 1, Setups: ramp, Setup: ramped}, ramp*ramped + harness.BenchTime},
	}
	for _, c := range cases {
		s := base
		s.Shapes = []Shape{c.shape}
		p, err := Project(s)
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if got := p.Duration / time.Duration(harness.Count); got != c.want {
			t.Errorf("%s charges %v an execution, want %v", c.name, got, c.want)
		}
	}
}

// TestEverySuiteOutsideTheCampaignSaysWhyItIsOut holds the two ways a
// registered suite may be left out of a campaign to the two fields that say
// so, because a suite that is out for no stated reason is a measurement that
// stops being made without anybody deciding to stop making it.
func TestEverySuiteOutsideTheCampaignSaysWhyItIsOut(t *testing.T) {
	inCampaign := map[string]bool{}
	for _, s := range CampaignSuites() {
		inCampaign[s.Name] = true
	}
	member := map[string]bool{}
	for _, s := range All() {
		for _, m := range s.Members {
			member[m] = true
		}
	}
	for _, s := range All() {
		if inCampaign[s.Name] || member[s.Name] || s.OnDemand || s.Backend != "" {
			continue
		}
		t.Errorf("suite %s is out of the campaign, is nobody's member, is not marked on demand and names no backend", s.Name)
	}
}

// TestTheRatioSweepsDivideOnTheKeyspace holds the three matches that now
// select a keyspace to the names the ratio cells actually print.
//
// The keyspace is the fourth part of a cell's name and go test matches each
// part at its own depth, so a match that named one part too few or too many
// would select the wrong sweep or none at all, and a suite that selected none
// would record an absence rather than fail. The names here are written as the
// raw output of a run writes them, less the processor suffix go test appends.
func TestTheRatioSweepsDivideOnTheKeyspace(t *testing.T) {
	const (
		largeRead  = "BenchmarkReadMostly/engine=mem-seqlock/ratio=1e5:1/write=overwrite/keys=1e5/klen=16/val=64/dist=uniform"
		smallRead  = "BenchmarkReadMostly/engine=mem-seqlock/ratio=1e5:1/write=overwrite/keys=1e4/klen=16/val=64/dist=uniform"
		largeWrite = "BenchmarkBalanced/engine=mem-seqlock/ratio=10:1/write=overwrite/keys=1e5/klen=16/val=64/dist=uniform"
		smallWrite = "BenchmarkBalanced/engine=mem-seqlock/ratio=10:1/write=overwrite/keys=1e4/klen=16/val=64/dist=uniform"
		evicting   = "BenchmarkEvicting/engine=mem-bounded/ratio=1e6:1/write=overwrite/keys=1e5/klen=16/val=64/dist=uniform"
		writeType  = "BenchmarkWriteTypes/engine=mem-seqlock/ratio=10:1/write=insert/keys=1e5/klen=16/val=64/dist=uniform"
	)
	cases := []struct {
		suite string
		in    []string
		out   []string
	}{
		{"rm", []string{largeRead}, []string{smallRead, largeWrite, evicting, writeType}},
		{"bal", []string{largeWrite}, []string{smallWrite, largeRead, evicting, writeType}},
		{"ratiosmall", []string{smallRead}, []string{smallWrite, largeRead, largeWrite, evicting, writeType}},
		{"release", []string{largeRead, largeWrite, evicting}, []string{smallRead, smallWrite, writeType}},
		{"cache", []string{evicting}, []string{largeRead, largeWrite, writeType}},
	}
	for _, c := range cases {
		s := mustLookup(t, c.suite)
		for _, path := range c.in {
			if !s.Selects(path) {
				t.Errorf("suite %s does not select %s", c.suite, path)
			}
		}
		for _, path := range c.out {
			if s.Selects(path) {
				t.Errorf("suite %s selects %s, which belongs to another suite", c.suite, path)
			}
		}
	}
	// The write-heavy sweep at ten thousand keys is in no campaign suite, and
	// that is checked here rather than left to be inferred from the cases
	// above. It is the cut this round made to give the campaign room: no
	// decision's criterion is computed from it and no experiment record
	// reads it, registry.go says how it is run, and an absence nobody asserts
	// is an absence somebody restores without noticing what it was for.
	for _, s := range CampaignSuites() {
		if s.Package == cellsPkg && s.Selects(smallWrite) {
			t.Errorf("the campaign runs %s through suite %s, and registry.go says a campaign does not run it", smallWrite, s.Name)
		}
	}
}

// TestNoRegisteredExecutionOutrunsTheCellBudget holds every suite as it is
// registered to the owner's ceiling on one execution of one cell.
//
// It is the check the shape vocabulary was missing. A registration says what
// its cells do and the harness turns that into a cost, and for one round a
// registration could say its cells cost more than the ceiling the whole budget
// is derived from: the parallel suite declared an execution of five seconds
// against a three second cell budget, the projection printed it, the suite and
// campaign budgets were computed from it, and every test stayed green. What
// makes a projection worth having is that nothing can be projected that may
// not be run.
func TestNoRegisteredExecutionOutrunsTheCellBudget(t *testing.T) {
	for _, s := range All() {
		if len(s.Members) > 0 {
			continue
		}
		shaped := 0
		for _, sh := range s.Shapes {
			shaped += sh.Cells
			if e := sh.execution(s.BenchTime); e.OverCellBudget() {
				t.Errorf("suite %s shapes %d cells at %v an execution, over the %v cell budget",
					s.Name, sh.Cells, e.Cost(), harness.CellBudget)
			}
		}
		if shaped < s.Cells || len(s.Shapes) == 0 {
			if e := harness.Guarded(s.BenchTime); e.OverCellBudget() {
				t.Errorf("suite %s charges an unshaped cell %v an execution, over the %v cell budget",
					s.Name, e.Cost(), harness.CellBudget)
			}
		}
	}
}

// TestNoRegisteredSetupOutrunsWhatTheGuardAllows holds every shaped setup to
// the budget the guard enforces for a cell that runs that many setups.
//
// The guard is what makes an allowance an allowance: the projection is allowed
// to charge less than the bound precisely because something fails the cell
// that exceeds the bound. A registration charging more than the guard permits
// would be projecting a cell the guard stops, and the suite would be admitted
// on a cost no run of it can produce.
func TestNoRegisteredSetupOutrunsWhatTheGuardAllows(t *testing.T) {
	for _, s := range All() {
		for _, sh := range s.Shapes {
			if allowed := harness.SetupsBudget(sh.Setups); sh.Setup > allowed {
				t.Errorf("suite %s shapes %d cells at %v a setup, and the guard allows %v to a cell running %d of them",
					s.Name, sh.Cells, sh.Setup, allowed, max(sh.Setups, 1))
			}
		}
	}
}

// TestEverySuiteAnExperimentRecordReadsIsInTheCampaign holds the optimisation
// register's records to the suites a campaign actually runs.
//
// Each record's front matter names the raw files its metric is read from, as
// the suites those files come from. A suite that leaves the campaign while a
// record still names it is a record citing a measurement nobody takes, and
// that is not a hypothetical: the ten thousand key ratio sweep and the write
// types were moved off the campaign for the ceiling's sake while nine records
// went on giving their metric at both key counts and one gave it at the
// smaller count alone. Nothing related the two, so nothing failed.
//
// Only names this package has registered are read from the line, so the prose
// around them is ignored; a record naming no suite says so and is skipped. A
// member of a composite counts as run, because the composite runs its cells.
func TestEverySuiteAnExperimentRecordReadsIsInTheCampaign(t *testing.T) {
	run := map[string]bool{}
	for _, s := range CampaignSuites() {
		run[s.Name] = true
		for _, m := range s.Members {
			run[m] = true
		}
	}
	records, err := filepath.Glob(filepath.Join("..", "..", "experiments", "*", "RESULT.md"))
	if err != nil {
		t.Fatal(err)
	}
	if len(records) == 0 {
		t.Skip("no experiment records are retained; citation checks require recorded experiments")
	}
	cited := 0
	for _, path := range records {
		record := filepath.Base(filepath.Dir(path))
		raw := frontMatterLine(t, path, "raw: ")
		for _, name := range suitesCitedOn(raw) {
			cited++
			if run[name] {
				continue
			}
			if strings.Contains(raw, "on demand") {
				continue
			}
			t.Errorf("%s reads the %s suite, a campaign does not run it, and the record does not say so; either the campaign runs it or the line says the measurement is taken on demand",
				record, name)
		}
	}
	if cited == 0 {
		t.Error("no experiment record names a registered suite, so this test is checking nothing")
	}
}

// The two cell names the keyspace check probes with, written as a run of the
// ratio families prints them, less the processor suffix go test appends. They
// are the same shape [TestTheRatioSweepsDivideOnTheKeyspace] pins the matches
// against, so a match that stopped selecting a keyspace fails there with the
// reason and here with the consequence.
const (
	largeRatioCell = "BenchmarkReadMostly/engine=mem-seqlock/ratio=1e5:1/write=overwrite/keys=1e5/klen=16/val=64/dist=uniform"
	smallRatioCell = "BenchmarkReadMostly/engine=mem-seqlock/ratio=1e5:1/write=overwrite/keys=1e4/klen=16/val=64/dist=uniform"
)

// TestARecordStatingARatioAtTenThousandKeysNamesTheSuiteThatRunsIt holds a
// record's raw line to the suite that holds the measurement its metric line
// describes, and not merely to a suite that is in the campaign.
//
// This is the hole the membership check above left. The ratio sweeps used to be
// one suite at two key counts and are now two suites at one each; ten records
// went on naming the hundred thousand key suite for a figure taken at ten
// thousand, and the membership check stayed green on every one of them, because
// the suite they named is registered and is run. A citation is only worth
// following if it lands on the cells the number came from.
//
// The rule is narrow on purpose. It fires on a record whose metric says it is
// read from a ratio cell at ten thousand keys, which is either the words "both
// key counts" or the ratio and the smaller count together, and it asks for one
// thing: that some suite the record names selects a ratio cell at that count. A
// record naming no registered suite is not the subject, because a record that
// says its numbers come from nowhere in this package is making no citation to
// check.
func TestARecordStatingARatioAtTenThousandKeysNamesTheSuiteThatRunsIt(t *testing.T) {
	records, err := filepath.Glob(filepath.Join("..", "..", "experiments", "*", "RESULT.md"))
	if err != nil {
		t.Fatal(err)
	}
	if len(records) == 0 {
		t.Skip("no experiment records are retained; citation checks require recorded experiments")
	}
	checked := 0
	for _, path := range records {
		record := filepath.Base(filepath.Dir(path))
		metric := frontMatterLine(t, path, "metric: ")
		if !statesARatioAtTenThousandKeys(metric) {
			continue
		}
		named := suitesCitedOn(frontMatterLine(t, path, "raw: "))
		if len(named) == 0 {
			continue
		}
		checked++
		found := false
		for _, name := range named {
			s, ok := Lookup(name)
			if ok && s.Selects(smallRatioCell) {
				found = true
			}
		}
		if !found {
			t.Errorf("%s states its metric at ten thousand keys on a ratio cell and names %v, and none of those suites selects %s; "+
				"the sweep at that key count is a suite of its own and the record has to name it",
				record, named, smallRatioCell)
		}
	}
	if checked == 0 {
		t.Errorf("no experiment record states a ratio metric at ten thousand keys, so this test is checking nothing; " +
			"the records that did are the reason the ratio sweeps stayed in the campaign when they were split")
	}
}

// statesARatioAtTenThousandKeys reports whether a metric line says its figure
// is read from a ratio cell at the smaller of the two key counts.
//
// The two forms are the ones the records use: naming both counts, which is
// always the ratio sweep, or naming the ratio and the smaller count together.
// The eviction records are not caught by the second, because what they give at
// ten thousand is a key footprint and not a key count, and their ratio is a hit
// ratio; that is a distinction in the words rather than in the grammar, and the
// test above is what says so if it ever stops holding.
func statesARatioAtTenThousandKeys(metric string) bool {
	if strings.Contains(metric, "both key counts") {
		return true
	}
	return strings.Contains(metric, "ratio") && strings.Contains(metric, "ten thousand keys")
}

// frontMatterLine returns the rest of the record's front matter line beginning
// with the given key, or the empty string when it has none.
func frontMatterLine(t *testing.T, path, key string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.SplitSeq(string(b), "\n") {
		if rest, ok := strings.CutPrefix(line, key); ok {
			return rest
		}
	}
	return ""
}

// suitesNamedBy returns the registered suites named on a record's raw line.
//
// The line is prose with suite names in it rather than a list, so every word
// of it is looked up and only the ones this package has registered are
// returned. That is deliberately forgiving: a word that is not a suite is not
// this test's business, and a suite renamed without the record being updated
// stops being found, which is the same failure as the record naming nothing.
func suitesNamedBy(raw string) []string {
	var found []string
	for _, word := range strings.FieldsFunc(raw, func(r rune) bool {
		return (r < 'a' || r > 'z') && (r < '0' || r > '9')
	}) {
		if _, isSuite := Lookup(word); isSuite {
			found = append(found, word)
		}
	}
	return found
}

// suitesCitedOn returns the suites a record's whole raw line cites, which is
// the citation clause's suites and none from the rest of the line.
//
// The clause is what a record uses to cite; the rest of the line is prose. The
// two have to be told apart because "shape", "release", "clock", "safe",
// "layout", "hash" and "stats" are all registered suite names and all ordinary
// English words, so reading the whole line failed a record whose sentence said
// it holds no row for a shape, for citing a suite it never mentions.
func suitesCitedOn(raw string) []string {
	clause, ok := suitesClause(raw)
	if !ok {
		return nil
	}
	return suitesNamedBy(clause)
}

// TestRegisterRefusesASuiteTheBudgetCannotTake drives the two ceilings that
// were documented as refusals at registration and were neither.
//
// Both were reachable until this round. A scratch suite of twenty thousand
// ordinary cells was registered at a projection of six hours and forty minutes,
// over the suite budget by a factor nobody would miss, and the campaign total it
// produced was printed by the budget command and refused by nothing. What stood
// between that and a run was one package test, which is a thing somebody can
// skip, and a comment on the total saying the registration fails at that moment.
//
// The suites are put back after each case, whichever way the registration went,
// so that a failure here leaves the registry as the rest of this file found it.
func TestRegisterRefusesASuiteTheBudgetCannotTake(t *testing.T) {
	guarded := harness.Guarded(harness.BenchTime).Cost()
	perCell := time.Duration(harness.Count) * guarded

	overSuite := int(harness.SuiteBudget/perCell) + 1
	headroom := harness.TotalBudget - ProjectCampaign().Total
	overTotal := int(headroom/perCell) + 1
	if got := time.Duration(overTotal) * perCell; got > harness.SuiteBudget {
		// Making room in the campaign is the direction this repository wants to
		// move in, so a campaign with more headroom than one suite may take is
		// a good state and not a failing one. The total's refusal cannot be
		// told apart from the suite's until the campaign is nearer its
		// ceiling, so that half of the test waits rather than reddening a
		// build for having room.
		t.Skipf("the campaign has %v of headroom and one suite may take %v, so no single suite can be over the total and inside the suite budget; "+
			"this test can tell the two refusals apart only when the campaign is nearer its ceiling",
			headroom.Round(time.Second), harness.SuiteBudget)
	}

	cases := []struct {
		name  string
		cells int
		want  string
	}{
		{"budgetprobesuite", overSuite, "over the " + harness.SuiteBudget.String() + " one suite may take"},
		{"budgetprobetotal", overTotal, "over the " + harness.TotalBudget.String() + " a campaign may take"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := Suite{
				Name:      c.name,
				Package:   cellsPkg,
				Match:     "^BenchmarkNothing$",
				BenchTime: harness.BenchTime,
				Count:     harness.Count,
				Cells:     c.cells,
			}
			defer delete(registry, c.name)
			var got string
			func() {
				defer func() {
					if r := recover(); r != nil {
						got = fmt.Sprint(r)
					}
				}()
				Register(s)
			}()
			if got == "" {
				t.Fatalf("registering %d cells was accepted, and it projects to %v", c.cells, time.Duration(c.cells)*perCell)
			}
			if !strings.Contains(got, c.want) {
				t.Errorf("the refusal was %q and it does not say %q", got, c.want)
			}
			if _, still := Lookup(c.name); still {
				t.Error("the refused suite is still registered, so a recovered panic would leave a registry the budget does not describe")
			}
		})
	}
}

// TestAnOnDemandSuiteDoesNotSpendTheCampaignsCeiling checks the one thing the
// on-demand flag is for, which is that a suite out of the campaign costs the
// campaign nothing even when it is registered and projected.
//
// It matters more now than it did, because the refusal above reads the campaign
// total: a suite that was out of the campaign and counted in it would refuse the
// registrations after it for a cost no run makes.
func TestAnOnDemandSuiteDoesNotSpendTheCampaignsCeiling(t *testing.T) {
	before := ProjectCampaign().Total
	name := "budgetprobeondemand"
	defer delete(registry, name)
	Register(Suite{
		Name:      name,
		Package:   cellsPkg,
		Match:     "^BenchmarkNothing$",
		BenchTime: harness.BenchTime,
		Count:     harness.Count,
		Cells:     100,
		OnDemand:  true,
	})
	if after := ProjectCampaign().Total; after != before {
		t.Errorf("the campaign projected %v before an on-demand suite of a hundred cells was registered and %v after", before, after)
	}
	if _, ok := Lookup(name); !ok {
		t.Error("the on-demand suite was not registered, and being out of the campaign is not being out of the registry")
	}
}

// TestTheProjectionSaysWhatItChargedASetup holds the term of the projection
// that is a claim about the world rather than a choice.
//
// Every other term is a constant of the budget. What a preparation costs is a
// property of the engines and the machine, and the runner is what compares the
// charge with what the guard reported over a suite's own rows; this is what
// makes sure the charge it reads is the one the projection used, on a suite
// whose cells are shaped and on a composite whose members' are.
func TestTheProjectionSaysWhatItChargedASetup(t *testing.T) {
	for _, s := range All() {
		p, err := Project(s)
		if err != nil {
			continue
		}
		if p.SetupCharge <= 0 {
			t.Errorf("suite %s is projected and charges nothing for a setup", s.Name)
		}
		if p.SetupCharge > harness.SetupsBudget(1) {
			t.Errorf("suite %s charges a setup %v, over the %v the guard allows a cell that prepares once",
				s.Name, p.SetupCharge, harness.SetupsBudget(1))
		}
	}
	shaped := mustLookup(t, "rm")
	p, err := Project(shaped)
	if err != nil {
		t.Fatal(err)
	}
	if p.SetupCharge != harness.PopulationAllowance {
		t.Errorf("every cell of rm is shaped at the population allowance and the projection charges a setup %v", p.SetupCharge)
	}
	composite, err := Project(mustLookup(t, "release"))
	if err != nil {
		t.Fatal(err)
	}
	if composite.SetupCharge != harness.PopulationAllowance {
		t.Errorf("every member of release shapes every cell at the population allowance and the composite charges a setup %v", composite.SetupCharge)
	}
}
