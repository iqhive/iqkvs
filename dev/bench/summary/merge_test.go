package summary_test

import (
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/dev/bench/summary"
)

// suiteRun keeps shared fixture metadata fixed while each case supplies
// the run identities and ordering it needs to exercise.
func suiteRun(suite, commit, timestamp string, dirty bool, ids ...string) summary.Summary {
	cells := make([]summary.Cell, 0, len(ids))
	for _, id := range ids {
		cells = append(cells, summary.Cell{
			Suite:     suite,
			ID:        id,
			Benchmark: strings.SplitN(id, "/", 2)[0],
			Metrics:   map[string]float64{"ns_op": 1},
		})
	}
	return summary.Summary{
		Schema:    summary.Schema,
		Suite:     suite,
		Machine:   summary.Machine{Name: "refbox-amd64"},
		Commit:    commit,
		Dirty:     dirty,
		Go:        summary.GoEnv{Version: "test-toolchain", GOARCH: "amd64", GOMAXPROCS: 16},
		Timestamp: timestamp,
		Runs: []summary.Run{{
			Suite:     suite,
			Timestamp: timestamp,
			Commit:    commit,
			Dirty:     dirty,
			Go:        summary.GoEnv{Version: "test-toolchain", GOARCH: "amd64", GOMAXPROCS: 16},
			Cells:     len(ids),
		}},
		Cells: cells,
	}
}

func cellIDs(s summary.Summary, suite string) []string {
	var out []string
	for _, c := range s.Cells {
		if c.Suite == suite {
			out = append(out, c.ID)
		}
	}
	return out
}

func TestMergeKeepsEverySuiteThatRan(t *testing.T) {
	first, err := summary.Merge(summary.Summary{}, suiteRun("sentinel", "aaa", "2000-01-02T09:00:00Z", false, "BenchmarkMapGet"))
	if err != nil {
		t.Fatalf("first merge: %v", err)
	}
	second, err := summary.Merge(first, suiteRun("balttl", "aaa", "2000-01-02T09:05:00Z", false, "BenchmarkTTL/engine=balanced", "BenchmarkTTL/engine=mem-clht"))
	if err != nil {
		t.Fatalf("second merge: %v", err)
	}

	if got := second.Suites(); len(got) != 2 || got[0] != "balttl" || got[1] != "sentinel" {
		t.Fatalf("the directory should hold both suites, got %v", got)
	}
	if got := cellIDs(second, "sentinel"); len(got) != 1 {
		t.Fatalf("the first suite's cells should have survived the second suite, got %v", got)
	}
	if got := cellIDs(second, "balttl"); len(got) != 2 {
		t.Fatalf("the second suite should have contributed its cells, got %v", got)
	}
	if second.Suite != "" {
		t.Fatalf("a summary of two suites should name none at the top, got %q", second.Suite)
	}
	if second.Timestamp != "2000-01-02T09:05:00Z" {
		t.Fatalf("the summary should carry the most recent run's time, got %q", second.Timestamp)
	}
	if len(second.Runs) != 2 || second.Runs[0].Suite != "balttl" || second.Runs[1].Cells != 1 {
		t.Fatalf("both runs should be recorded with their own cell counts, got %+v", second.Runs)
	}
}

func TestMergeReplacesOnlyTheSuiteBeingRun(t *testing.T) {
	first, err := summary.Merge(summary.Summary{}, suiteRun("sentinel", "aaa", "2000-01-02T09:00:00Z", false, "BenchmarkMapGet", "BenchmarkSyncMapGet"))
	if err != nil {
		t.Fatalf("first merge: %v", err)
	}
	second, err := summary.Merge(first, suiteRun("balttl", "aaa", "2000-01-02T09:05:00Z", false, "BenchmarkTTL/engine=balanced"))
	if err != nil {
		t.Fatalf("second merge: %v", err)
	}
	// The re-run measures one cell where it measured two, which is what a
	// suite whose cells changed looks like: the cell it no longer runs must go
	// rather than linger from the earlier run.
	third, err := summary.Merge(second, suiteRun("sentinel", "bbb", "2000-01-02T10:00:00Z", false, "BenchmarkMapGet"))
	if err != nil {
		t.Fatalf("re-run merge: %v", err)
	}

	if got := cellIDs(third, "sentinel"); len(got) != 1 || got[0] != "BenchmarkMapGet" {
		t.Fatalf("the re-run should have replaced its own cells, got %v", got)
	}
	if got := cellIDs(third, "balttl"); len(got) != 1 || got[0] != "BenchmarkTTL/engine=balanced" {
		t.Fatalf("the re-run should have left the other suite alone, got %v", got)
	}
	if len(third.Runs) != 2 {
		t.Fatalf("a re-run should replace its own record and not add one, got %+v", third.Runs)
	}
	for _, r := range third.Runs {
		if r.Suite == "sentinel" && r.Commit != "bbb" {
			t.Fatalf("the re-run's own record should carry the revision it measured, got %q", r.Commit)
		}
		if r.Suite == "balttl" && r.Commit != "aaa" {
			t.Fatalf("the untouched suite should keep the revision it was measured at, got %q", r.Commit)
		}
	}
	// The runs disagree about the revision, so the directory corresponds to
	// none of them. Reporting the most recent would be a revision a reader
	// could look up and be wrong about, because the other suite's cells did
	// not come from it, and it is the value a gate comparing this field with
	// one commit would accept.
	if third.Commit != summary.SeveralRevisions {
		t.Fatalf("a directory whose runs disagree corresponds to no revision, got %q", third.Commit)
	}
	// One shared revision is still reported as itself, which is what a release
	// directory holds and what a gate checking it has to be able to match.
	if second.Commit != "aaa" {
		t.Fatalf("a directory whose runs share a revision should report it, got %q", second.Commit)
	}
}

func TestMergeKeepsTwoSuitesMeasuringOneIdentifier(t *testing.T) {
	// A suite built under a tag and the same suite built without it measure
	// one benchmark under one identifier, and both cells are the comparison.
	first, err := summary.Merge(summary.Summary{}, suiteRun("safe", "aaa", "2000-01-02T09:00:00Z", false, "BenchmarkStats/api=portable"))
	if err != nil {
		t.Fatalf("first merge: %v", err)
	}
	both, err := summary.Merge(first, suiteRun("unsafe", "aaa", "2000-01-02T09:10:00Z", false, "BenchmarkStats/api=portable"))
	if err != nil {
		t.Fatalf("second merge: %v", err)
	}
	if len(both.Cells) != 2 {
		t.Fatalf("both suites' cells should be held, got %d", len(both.Cells))
	}
	if got := both.FindSuite("safe", "BenchmarkStats"); len(got) != 1 {
		t.Fatalf("one suite's cells should be reachable on their own, got %v", got)
	}
	if got := both.Find("BenchmarkStats"); len(got) != 2 {
		t.Fatalf("a search across suites should find both, got %v", got)
	}
}

func TestMergeAdoptsASummaryWrittenBeforeCellsNamedTheirSuite(t *testing.T) {
	// The shape the runner used to write: one suite named at the top, cells
	// that name none, and no record of the run.
	legacy := summary.Summary{
		Schema:    1,
		Suite:     "sentinel",
		Machine:   summary.Machine{Name: "refbox-amd64"},
		Commit:    "aaa",
		Timestamp: "2000-01-02T09:00:00Z",
		Cells:     []summary.Cell{{ID: "BenchmarkMapGet", Benchmark: "BenchmarkMapGet"}},
	}
	merged, err := summary.Merge(legacy, suiteRun("balttl", "aaa", "2000-01-02T09:05:00Z", false, "BenchmarkTTL/engine=balanced"))
	if err != nil {
		t.Fatalf("merge: %v", err)
	}
	if got := cellIDs(merged, "sentinel"); len(got) != 1 {
		t.Fatalf("the older summary's cells should be attributed to the suite it named, got %v", got)
	}
	if len(merged.Runs) != 2 {
		t.Fatalf("the older summary's suite should be recorded as a run, got %+v", merged.Runs)
	}
	if merged.Schema != summary.Schema {
		t.Fatalf("a merge should write the current schema, got %d", merged.Schema)
	}
}

func TestMergeRefusesWhatItCannotPlace(t *testing.T) {
	held, err := summary.Merge(summary.Summary{}, suiteRun("sentinel", "aaa", "2000-01-02T09:00:00Z", false, "BenchmarkMapGet"))
	if err != nil {
		t.Fatalf("first merge: %v", err)
	}

	other := suiteRun("balttl", "aaa", "2000-01-02T09:05:00Z", false, "BenchmarkTTL")
	other.Machine.Name = "laptop"
	if _, err := summary.Merge(held, other); err == nil {
		t.Fatal("a run from another machine should be refused, because one directory holds one machine")
	}

	empty := suiteRun("sentinel", "aaa", "2000-01-02T09:30:00Z", false)
	if _, err := summary.Merge(held, empty); err == nil {
		t.Fatal("a run with no cells should be refused, because merging it would delete the cells that suite has")
	}

	orphan := summary.Summary{
		Schema:  summary.Schema,
		Machine: summary.Machine{Name: "refbox-amd64"},
		Cells:   []summary.Cell{{ID: "BenchmarkMapGet"}},
	}
	if _, err := summary.Merge(orphan, suiteRun("balttl", "aaa", "2000-01-02T09:05:00Z", false, "BenchmarkTTL")); err == nil {
		t.Fatal("cells that name no suite, in a document that names none either, should be refused rather than adopted")
	}
}

func TestMergeCarriesDirtinessAcrossTheDirectory(t *testing.T) {
	clean, err := summary.Merge(summary.Summary{}, suiteRun("sentinel", "aaa", "2000-01-02T09:00:00Z", false, "BenchmarkMapGet"))
	if err != nil {
		t.Fatalf("first merge: %v", err)
	}
	mixed, err := summary.Merge(clean, suiteRun("balttl", "aaa", "2000-01-02T09:05:00Z", true, "BenchmarkTTL"))
	if err != nil {
		t.Fatalf("second merge: %v", err)
	}
	if !mixed.Dirty {
		t.Fatal("one run measured on a dirty tree should mark the directory, which is what the release gate refuses")
	}
	for _, r := range mixed.Runs {
		if r.Suite == "sentinel" && r.Dirty {
			t.Fatal("the run that measured a clean tree should still say so")
		}
	}
}

func TestLoadReadsTheFormatsThisBuildKnows(t *testing.T) {
	if _, err := summary.Load(strings.NewReader(`{"schema":99,"suite":"sentinel","cells":[]}`)); err == nil {
		t.Fatal("a newer schema should be refused rather than read with the fields this build cannot see")
	}
	s, err := summary.Load(strings.NewReader(`{"schema":1,"suite":"sentinel","cells":[{"id":"BenchmarkMapGet"}]}`))
	if err != nil {
		t.Fatalf("an older schema should still be readable: %v", err)
	}
	if len(s.Cells) != 1 || s.Cells[0].Suite != "sentinel" {
		t.Fatalf("an older summary's cells should be attributed to the suite it names, got %+v", s.Cells)
	}
	if len(s.Runs) != 1 || s.Runs[0].Suite != "sentinel" {
		t.Fatalf("an older summary should be read as the one run it recorded, got %+v", s.Runs)
	}
	if _, err := summary.Load(strings.NewReader(`{"schema":1,"cells":[{"id":"BenchmarkMapGet"}]}`)); err == nil {
		t.Fatal("cells belonging to no suite should be refused rather than guessed at")
	}
}

func TestAggregateCarriesTheSuiteThroughTheSamples(t *testing.T) {
	cells := []summary.Cell{
		{Suite: "sentinel", ID: "BenchmarkMapGet", Metrics: map[string]float64{"ns_op": 10}},
		{Suite: "sentinel", ID: "BenchmarkMapGet", Metrics: map[string]float64{"ns_op": 12}},
	}
	got := summary.Aggregate(cells)
	if len(got) != 1 || got[0].Suite != "sentinel" {
		t.Fatalf("the aggregate of one suite's samples belongs to that suite, got %+v", got)
	}
}

// TestMergeReportsNoRevisionWhenARunRecordedNone holds the other half of a
// directory's revision. A run whose revision could not be read disagrees with
// one whose could, and treating the unknown one as agreement would let a
// directory claim a revision only some of its cells came from.
func TestMergeReportsNoRevisionWhenARunRecordedNone(t *testing.T) {
	first, err := summary.Merge(summary.Summary{}, suiteRun("sentinel", "aaa", "2000-01-02T09:00:00Z", false, "BenchmarkMapGet"))
	if err != nil {
		t.Fatalf("first merge: %v", err)
	}
	both, err := summary.Merge(first, suiteRun("balttl", "", "2000-01-02T09:05:00Z", false, "BenchmarkTTL/engine=balanced"))
	if err != nil {
		t.Fatalf("second merge: %v", err)
	}
	if both.Commit != summary.SeveralRevisions {
		t.Fatalf("a run that recorded no revision disagrees with one that did, got %q", both.Commit)
	}
}

// TestLoadDerivesTheDirectoryCommitFromTheRuns holds the field a release gate
// reads to the records beside it.
//
// The invariant was enforced where the document is written, so a document
// written by a build that resolved disagreeing runs to the newest one is read
// back at face value, and its top-level commit is then a revision a reader may
// look figures up against when only some of them came from that tree. The runs
// are the records and the field is a statement about them, so the field is
// derived here rather than believed.
func TestLoadDerivesTheDirectoryCommitFromTheRuns(t *testing.T) {
	newestWins := `{"schema":2,"machine":{"name":"refbox-amd64"},"commit":"bbb","timestamp":"2000-01-02T09:05:00Z",
	  "runs":[{"suite":"sentinel","timestamp":"2000-01-02T09:00:00Z","commit":"aaa","cells":1},
	          {"suite":"balttl","timestamp":"2000-01-02T09:05:00Z","commit":"bbb","cells":1}],
	  "cells":[{"suite":"sentinel","id":"BenchmarkMapGet","benchmark":"BenchmarkMapGet"},
	           {"suite":"balttl","id":"BenchmarkTTL","benchmark":"BenchmarkTTL"}]}`
	s, err := summary.Load(strings.NewReader(newestWins))
	if err != nil {
		t.Fatalf("a document an older build wrote should still be readable: %v", err)
	}
	if s.Commit != summary.SeveralRevisions {
		t.Fatalf("runs measured against two trees leave the directory corresponding to neither, got %q", s.Commit)
	}

	// A field that contradicts runs which agree is a document nobody can say
	// corresponds to a revision either, and picking the runs' value would be
	// choosing a side of a disagreement rather than reporting it.
	contradicted := `{"schema":2,"machine":{"name":"refbox-amd64"},"commit":"ccc","timestamp":"2000-01-02T09:05:00Z",
	  "runs":[{"suite":"sentinel","timestamp":"2000-01-02T09:00:00Z","commit":"aaa","cells":1},
	          {"suite":"balttl","timestamp":"2000-01-02T09:05:00Z","commit":"aaa","cells":1}],
	  "cells":[{"suite":"sentinel","id":"BenchmarkMapGet","benchmark":"BenchmarkMapGet"},
	           {"suite":"balttl","id":"BenchmarkTTL","benchmark":"BenchmarkTTL"}]}`
	s, err = summary.Load(strings.NewReader(contradicted))
	if err != nil {
		t.Fatalf("a contradictory document should be read rather than refused: %v", err)
	}
	if s.Commit != summary.SeveralRevisions {
		t.Fatalf("a commit its own runs do not support is not the directory's, got %q", s.Commit)
	}

	// Dirtiness only ever gains, so a run that measured an unclean tree cannot
	// be made clean by the field above it.
	hidden := `{"schema":2,"machine":{"name":"refbox-amd64"},"commit":"aaa","dirty":false,"timestamp":"2000-01-02T09:00:00Z",
	  "runs":[{"suite":"sentinel","timestamp":"2000-01-02T09:00:00Z","commit":"aaa","dirty":true,"cells":1}],
	  "cells":[{"suite":"sentinel","id":"BenchmarkMapGet","benchmark":"BenchmarkMapGet"}]}`
	s, err = summary.Load(strings.NewReader(hidden))
	if err != nil {
		t.Fatal(err)
	}
	if !s.Dirty {
		t.Fatal("a directory holding a run that measured an unclean tree is not reproducible from the commit it names")
	}

	// A document whose field and records agree is left saying what it says,
	// which is what keeps every artifact already recorded readable.
	agreed := `{"schema":1,"suite":"release","commit":"aaa","timestamp":"2000-01-02T09:00:00Z",
	  "machine":{"name":"refbox-amd64"},"cells":[{"id":"BenchmarkMapGet","benchmark":"BenchmarkMapGet"}]}`
	s, err = summary.Load(strings.NewReader(agreed))
	if err != nil {
		t.Fatal(err)
	}
	if s.Commit != "aaa" {
		t.Fatalf("one run's revision is the directory's, got %q", s.Commit)
	}
}
