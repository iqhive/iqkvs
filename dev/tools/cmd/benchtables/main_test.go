package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/dev/bench/summary"
)

// layoutGet is the cell the campaign has two of. The layout suite and the
// zerocopy suite both match BenchmarkLayoutGet, the second under a build tag,
// so a directory a campaign has run into holds one of these per suite with one
// identifier between them.
func layoutGet(suite string, ns float64) summary.Cell {
	return summary.Cell{
		Suite:     suite,
		ID:        "BenchmarkLayoutGet/engine=balanced/val=64",
		Benchmark: "BenchmarkLayoutGet",
		Params:    map[string]string{"engine": "balanced", "val": "64"},
		Samples:   5,
		Metrics:   map[string]float64{"ns_op": ns},
	}
}

func layoutSpec(suite string) tableSpec {
	return tableSpec{
		Results:   "dev/bench/results/bakeoff-20250512/refbox-amd64",
		Suite:     suite,
		Benchmark: "BenchmarkLayoutGet",
		Row:       "val",
		Column:    "engine",
		Metric:    "ns_op",
		Unit:      "ns/op",
		Label:     "measured",
	}
}

func twoSuites() summary.Summary {
	return summary.Summary{
		Schema:    summary.Schema,
		Machine:   summary.Machine{Name: "refbox-amd64"},
		Commit:    "aaa",
		Timestamp: "2025-05-12T09:00:00Z",
		Runs: []summary.Run{
			{Suite: "layout", Timestamp: "2025-05-12T09:00:00Z", Commit: "aaa", Cells: 1},
			{Suite: "zerocopy", Timestamp: "2025-05-12T09:10:00Z", Commit: "aaa", Cells: 1},
		},
		Cells: []summary.Cell{layoutGet("layout", 111), layoutGet("zerocopy", 222)},
	}
}

// TestRenderPivotRefusesAPlaceTwoSuitesBothClaim is the hazard a merged
// directory creates: before a directory could hold two suites the collision
// could not arise, and rendering one of the two would put the zero-copy build's
// figure under the copying build's name with nothing in the table to say so.
func TestRenderPivotRefusesAPlaceTwoSuitesBothClaim(t *testing.T) {
	out, err := renderPivot(layoutSpec(""), twoSuites())
	if err == nil {
		t.Fatalf("a table drawn from two suites' cells should not render, got:\n%s", out)
	}
	if out != "" {
		t.Fatalf("a refused table should render nothing, got:\n%s", out)
	}
	for _, want := range []string{"layout", "zerocopy", "suite"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("the refusal should name both suites and how to choose between them, got %v", err)
		}
	}
}

// TestRenderPivotDrawsTheSuiteTheSpecNames is the other half: naming the suite
// is what makes the table renderable again, and each name has to draw its own
// figure rather than whichever the artifact lists last.
func TestRenderPivotDrawsTheSuiteTheSpecNames(t *testing.T) {
	for suite, want := range map[string]string{"layout": "111", "zerocopy": "222"} {
		out, err := renderPivot(layoutSpec(suite), twoSuites())
		if err != nil {
			t.Fatalf("%s: %v", suite, err)
		}
		if !strings.Contains(out, want) {
			t.Fatalf("the table for %s should show that suite's figure, got:\n%s", suite, out)
		}
	}
	// The suites are ordered so that the alphabetically last one is the one a
	// last-cell-wins render would have shown. A table of the other suite that
	// still showed it would mean the selection did nothing.
	out, err := renderPivot(layoutSpec("layout"), twoSuites())
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out, "222") {
		t.Fatalf("the layout table should not carry the zerocopy suite's figure, got:\n%s", out)
	}
}

// TestRenderPivotRefusesTwoCellsOfOneSuiteInOnePlace covers the same silent
// overwrite within a suite: a row and a column that do not identify a
// measurement leave the table showing one cell and hiding another.
func TestRenderPivotRefusesTwoCellsOfOneSuiteInOnePlace(t *testing.T) {
	wide := layoutGet("layout", 111)
	wide.ID = "BenchmarkLayoutGet/engine=balanced/val=64/keys=1e6"
	wide.Params = map[string]string{"engine": "balanced", "val": "64", "keys": "1e6"}
	sum := summary.Summary{
		Schema:  summary.Schema,
		Machine: summary.Machine{Name: "refbox-amd64"},
		Runs:    []summary.Run{{Suite: "layout", Timestamp: "2025-05-12T09:00:00Z", Cells: 2}},
		Cells:   []summary.Cell{layoutGet("layout", 111), wide},
	}
	_, err := renderPivot(layoutSpec("layout"), sum)
	if err == nil {
		t.Fatal("two cells of one suite in one place should stop the render rather than be resolved by order")
	}
	if !strings.Contains(err.Error(), "filter") {
		t.Fatalf("the refusal should say what would make the place identify a measurement, got %v", err)
	}
}

// TestFooterSaysWhenADirectoryCorrespondsToNoRevision keeps the footer from
// shortening a value that is not a revision into something that looks like one.
func TestFooterSaysWhenADirectoryCorrespondsToNoRevision(t *testing.T) {
	sum := twoSuites()
	// The runs are made to disagree as well as the field, because a summary
	// loaded from a directory derives the one from the other and a test whose
	// document could not come out of a load is testing a shape nothing writes.
	sum.Runs[1].Commit = "bbb"
	sum.Commit = summary.SeveralRevisions
	out, err := renderPivot(layoutSpec("layout"), sum)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "several revisions") {
		t.Fatalf("the footer should say the figures correspond to no one revision, got:\n%s", out)
	}
	if strings.Contains(out, "commit `") {
		t.Fatalf("the footer should not name a revision the directory does not have, got:\n%s", out)
	}
}

// TestFooterNamesTheSuiteTheFiguresCameFrom is the reader's half of the same
// hazard the spec's suite field answers for the author. Two suites measuring
// one benchmark under opposite build tags produce two tables from one
// directory, and a reader holding a rendered table has the footer and nothing
// else to tell them apart: without the name the two are typographically
// identical and the figure in front of them is unattributable.
func TestFooterNamesTheSuiteTheFiguresCameFrom(t *testing.T) {
	for _, suite := range []string{"layout", "zerocopy"} {
		out, err := renderPivot(layoutSpec(suite), twoSuites())
		if err != nil {
			t.Fatalf("%s: %v", suite, err)
		}
		if !strings.Contains(out, "suite `"+suite+"`") {
			t.Fatalf("the footer should name the suite the figures were measured by, got:\n%s", out)
		}
		other := "layout"
		if suite == "layout" {
			other = "zerocopy"
		}
		if strings.Contains(out, "suite `"+other+"`") {
			t.Fatalf("the footer should name one suite, and it should be the one drawn, got:\n%s", out)
		}
	}
}

// TestRenderPivotRefusesASpecNamingASuiteTheArtifactDoesNotHold closes the way
// out of the collision refusal. The refusal tells the author to name the suite
// in the spec, and a name with a typo in it matched no cells, left the table
// empty and rendered the pending placeholder: a measured table quietly became
// a target, and because the check compares the documents against this same
// render, committing the placeholder made it the expected output.
func TestRenderPivotRefusesASpecNamingASuiteTheArtifactDoesNotHold(t *testing.T) {
	out, err := renderPivot(layoutSpec("layoutt"), twoSuites())
	if err == nil {
		t.Fatalf("a table naming a suite the artifact does not hold should not render, got:\n%s", out)
	}
	if out != "" {
		t.Fatalf("a refused table should render nothing, got:\n%s", out)
	}
	for _, want := range []string{"layoutt", "layout, zerocopy"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("the refusal should name what was asked for and what is there, got %v", err)
		}
	}
}

// TestRenderPivotRefusesATableDrawnFromTwoSuites covers what the collision
// check cannot see. Two cells collide only where they land in the same place,
// so two suites whose cells are separated by the row, the column or the filter
// draw one table between them with no place claimed twice, and the footer then
// has one name for two measurements.
func TestRenderPivotRefusesATableDrawnFromTwoSuites(t *testing.T) {
	small, wide := layoutGet("layout", 111), layoutGet("zerocopy", 222)
	wide.ID = "BenchmarkLayoutGet/engine=balanced/val=4096"
	wide.Params = map[string]string{"engine": "balanced", "val": "4096"}
	sum := twoSuites()
	sum.Cells = []summary.Cell{small, wide}

	out, err := renderPivot(layoutSpec(""), sum)
	if err == nil {
		t.Fatalf("a table whose rows came from two suites should not render, got:\n%s", out)
	}
	for _, want := range []string{"layout", "zerocopy", "suite"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("the refusal should name both suites and how to choose between them, got %v", err)
		}
	}
}

// TestRenderPivotRefusesCellsThatNameNoSuite holds the footer to having
// something to say. Every cell a summary is loaded from is attributed to a
// suite, so this is the shape a summary built in code can have and a loaded one
// cannot, and rendering it would print a footer with a blank where the
// attribution belongs.
func TestRenderPivotRefusesCellsThatNameNoSuite(t *testing.T) {
	sum := twoSuites()
	sum.Cells = []summary.Cell{layoutGet("", 111)}
	sum.Runs = []summary.Run{{Suite: "", Timestamp: "2025-05-12T09:00:00Z", Cells: 1}}
	out, err := renderPivot(layoutSpec(""), sum)
	if err == nil {
		t.Fatalf("a figure nothing attributes should not be published, got:\n%s", out)
	}
	if !strings.Contains(err.Error(), "no suite") {
		t.Fatalf("the refusal should say what the footer cannot report, got %v", err)
	}
}

// repoRoot is where the committed specs and artifacts are, relative to the
// package this test runs in.
const repoRoot = "../../../.."

// TestEverySpecRendersFromTheArtifactItNames is the only test that goes
// through the whole path the check runs: a committed spec, a committed
// artifact read off the disk through [summary.Load], and a table rendered from
// it. Every other test here builds its summary in code, so the upgrade of an
// older artifact and the derivation of the fields a footer prints were held
// only against literals, and a spec whose suite or benchmark no longer exists
// in the directory it names would have been found by a person running the
// generator rather than by anything here.
func TestEverySpecRendersFromTheArtifactItNames(t *testing.T) {
	entries, err := os.ReadDir(filepath.Join(repoRoot, tablesDir))
	if err != nil {
		t.Fatalf("the committed specs should be where the generator looks for them: %v", err)
	}
	rendered := 0
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		t.Run(e.Name(), func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join(repoRoot, tablesDir, e.Name()))
			if err != nil {
				t.Fatal(err)
			}
			var kind struct {
				Kind string `json:"kind"`
			}
			if err := json.Unmarshal(raw, &kind); err != nil {
				t.Fatalf("a committed spec should parse: %v", err)
			}
			if kind.Kind != "" {
				// A spec of another kind is rendered by another function and
				// held by another test. Rendering it as a pivot here would
				// report that a table nobody draws that way cannot be drawn.
				t.Skipf("this spec is of kind %q, which is rendered elsewhere", kind.Kind)
			}
			var spec tableSpec
			if err := json.Unmarshal(raw, &spec); err != nil {
				t.Fatalf("a committed spec should parse: %v", err)
			}
			f, err := os.Open(filepath.Join(repoRoot, spec.Results, "summary.json"))
			if err != nil {
				// A spec may name an artifact no campaign has produced yet,
				// which the generator renders as a target rather than a
				// failure. There is nothing to render, so there is nothing to
				// hold here.
				t.Skipf("no artifact at %s yet: %v", spec.Results, err)
			}
			defer f.Close()
			sum, err := summary.Load(f)
			if err != nil {
				t.Fatalf("the committed artifact at %s should load: %v", spec.Results, err)
			}
			out, err := renderPivot(spec, sum)
			if err != nil {
				t.Fatalf("the table this spec defines should render from the artifact it names: %v", err)
			}
			if !strings.Contains(out, "from suite `") {
				t.Fatalf("a rendered table should say what measured its figures, got:\n%s", out)
			}
			if strings.Contains(out, "is `[target]` until") {
				t.Fatalf("a spec pointing at an artifact that exists should draw from it rather than stand in for it, got:\n%s", out)
			}
			rendered++
		})
	}
	if rendered == 0 {
		t.Skip("no committed benchmark artifacts are retained; no artifact rendering was validated")
	}
}
