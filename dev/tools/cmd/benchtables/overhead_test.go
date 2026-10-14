package main

import (
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/dev/bench/summary"
	"github.com/iqhive/iqkvs/dev/tools/markers"
)

// markerRegion is one generated region as the scanner would have found it.
func markerRegion(suite, cell, body string) markers.Region {
	return markers.Region{Suite: suite, Cell: cell, Body: body}
}

// overheadCell builds one arm of an overhead cell as the parser would have
// produced it.
func overheadCell(suite, driver, arm string, ns, over float64) summary.Cell {
	return summary.Cell{
		Suite:     suite,
		ID:        "BenchmarkSampleOverhead/driver=" + driver + "/op=hit/arm=" + arm,
		Benchmark: "BenchmarkSampleOverhead",
		Params:    map[string]string{"driver": driver, "op": "hit", "arm": arm},
		Samples:   5,
		Metrics:   map[string]float64{metricNs: ns, metricOverNs: over},
	}
}

func overheadSummary(cells ...summary.Cell) summary.Summary {
	return summary.Summary{
		Schema:    summary.Schema,
		Machine:   summary.Machine{Name: "refbox-amd64"},
		Commit:    "aaa",
		Timestamp: "2000-01-01T00:00:00Z",
		Runs:      []summary.Run{{Suite: "sample", Timestamp: "2000-01-01T00:00:00Z", Commit: "aaa", Cells: len(cells)}},
		Cells:     cells,
	}
}

func oneRow() (overheadSpec, overheadRowSpec) {
	row := overheadRowSpec{
		Label:     "`driver/sample`",
		Raw:       "example.org/sample-client",
		Suite:     "sample",
		Benchmark: "BenchmarkSampleOverhead",
		Filter:    map[string]string{"driver": "sample-a"},
	}
	return overheadSpec{
		Kind:    kindOverhead,
		Results: "testdata/results/overhead",
		Filter:  map[string]string{"op": "hit"},
		Rows:    []overheadRowSpec{row},
	}, row
}

// TestARowIsOneAdapterAgainstOneRawArm is the property that makes a published
// overhead figure mean anything: the two numbers either side of a difference
// came from one invocation of one cell, so a row that resolved to several, or
// to an adapter with no client beside it, is a fault in the table rather than
// something to settle by taking the last one.
func TestARowIsOneAdapterAgainstOneRawArm(t *testing.T) {
	spec, row := oneRow()

	sum := overheadSummary(
		overheadCell("sample", "sample-a", "adapter", 100, 10),
		overheadCell("sample", "sample-a", "raw", 90, 0),
	)
	pair, err := findArms(spec, row, sum)
	if err != nil {
		t.Fatalf("a cell with both arms should resolve: %v", err)
	}
	if pair.Adapter.Metrics[metricNs] != 100 || pair.Raw.Metrics[metricNs] != 90 {
		t.Fatalf("the arms should be taken from the cell they were measured in, got %v and %v", pair.Adapter, pair.Raw)
	}

	for _, missing := range []string{"adapter", "raw"} {
		alone := overheadSummary(overheadCell("sample", "sample-a", missing, 100, 10))
		if _, err := findArms(spec, row, alone); err == nil {
			t.Errorf("a row with only the %s arm should be refused rather than published", missing)
		}
	}

	doubled := overheadSummary(
		overheadCell("sample", "sample-a", "adapter", 100, 10),
		overheadCell("sample", "sample-a", "adapter", 200, 20),
		overheadCell("sample", "sample-a", "raw", 90, 0),
	)
	if _, err := findArms(spec, row, doubled); err == nil {
		t.Error("a row matching two adapter cells should be refused rather than drawn from whichever came last")
	}
}

// TestARowTakesOnlyItsOwnDriversCells is the mistake a filter is there to
// prevent: two drivers are measured by one suite under one benchmark, and a row
// that took both would publish one driver's adapter against the other's client.
func TestARowTakesOnlyItsOwnDriversCells(t *testing.T) {
	spec, row := oneRow()
	sum := overheadSummary(
		overheadCell("sample", "sample-a", "adapter", 100, 10),
		overheadCell("sample", "sample-a", "raw", 90, 0),
		overheadCell("sample", "sample-b", "adapter", 300, 30),
		overheadCell("sample", "sample-b", "raw", 280, 0),
	)
	pair, err := findArms(spec, row, sum)
	if err != nil {
		t.Fatalf("a row naming one driver should resolve where the suite measured two: %v", err)
	}
	if pair.Adapter.Param("driver") != "sample-a" || pair.Raw.Param("driver") != "sample-a" {
		t.Fatalf("both arms should be the driver the row names, got %q and %q",
			pair.Adapter.Param("driver"), pair.Raw.Param("driver"))
	}
}

// TestTheCommittedOverheadTablesRenderFromTheArtifact runs the whole path the
// check runs, so that a spec naming a cell the campaign did not run is a
// failure here rather than a surprise in `go run ./dev/tools/cmd/benchtables --check`.
func TestTheCommittedOverheadTablesRenderFromTheArtifact(t *testing.T) {
	t.Chdir(repoRoot)
	for _, name := range []string{"drivers.read", "drivers.write", "drivers.batch", "drivers.history"} {
		t.Run(name, func(t *testing.T) {
			spec, _, err := loadSpec("dev/bench/tables/" + name + ".json")
			if err != nil {
				t.Fatalf("the committed spec should parse: %v", err)
			}
			requireRetainedBenchmark(t, spec.Results)
			var out string
			switch spec.Kind {
			case kindOverhead:
				out, err = renderOverhead(spec)
			case kindOverheadHistory:
				out, err = renderOverheadHistory(spec)
			default:
				t.Fatalf("this spec is of kind %q and this test only renders the overhead kinds", spec.Kind)
			}
			if err != nil {
				t.Fatalf("the table this spec defines should render: %v", err)
			}
			if strings.Contains(out, "is `[target]` until") {
				t.Fatalf("a spec pointing at an artifact that exists should draw from it, got:\n%s", out)
			}
			if !strings.Contains(out, "`[measured]`") {
				t.Fatalf("a rendered table should carry its epistemic label, got:\n%s", out)
			}
			if len(spec.Rows) < 4 {
				t.Fatalf("the overhead tables are the four drivers against their raw clients, and this one has %d rows", len(spec.Rows))
			}
		})
	}
}

// TestThePublishedOverheadSaysWhichMachineItCameFrom is the clause of 3.6c that
// the table itself has to keep: a figure from a container on a shared host is
// not authoritative, and a reader meets the table rather than the benchmark policy.
func TestThePublishedOverheadSaysWhichMachineItCameFrom(t *testing.T) {
	t.Chdir(repoRoot)
	spec, _, err := loadSpec("dev/bench/tables/drivers.read.json")
	if err != nil {
		t.Fatal(err)
	}
	requireRetainedBenchmark(t, spec.Results)
	out, err := renderOverhead(spec)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"provisional machine", "Not authoritative", "refbox-amd64"} {
		if !strings.Contains(out, want) {
			t.Errorf("the published table should say %q where a reader sees it, got:\n%s", want, out)
		}
	}
}

// TestANegativeDifferenceIsPrintedAsOne is what a provisional machine
// produces: an adapter that measured faster than the client it wraps. Printing
// it at two decimal places would give a reader the impression of a precision
// the run does not have, and hiding it would be worse.
func TestANegativeDifferenceIsPrintedAsOne(t *testing.T) {
	cell := summary.Cell{
		Metrics: map[string]float64{metricOverNs: -20876},
		CI95:    map[string]float64{metricOverNs: 1450.7},
	}
	if got := figure(cell, metricOverNs); got != "-20876 ±1451" {
		t.Errorf("a negative difference should render at the precision of its size, got %q", got)
	}
	flat := summary.Cell{
		Metrics: map[string]float64{metricOverAlloc: 1},
		CI95:    map[string]float64{metricOverAlloc: 0.0006},
	}
	if got := figure(flat, metricOverAlloc); got != "1.00" {
		t.Errorf("a spread too small to matter should not be printed, got %q", got)
	}
	swung := summary.Cell{
		Metrics: map[string]float64{metricOverAlloc: 0},
		CI95:    map[string]float64{metricOverAlloc: 0.03},
	}
	if got := figure(swung, metricOverAlloc); got != "0 ±0.03" {
		t.Errorf("a cell that did not always allocate the same should say so, got %q", got)
	}
}

// TestRenderingTheMatrixAloneLeavesTheOtherRegions is what the flag the conformance criteria
// names has to be true of: a person with the integration stack up who
// regenerates the matrix must not also rewrite a benchmark table from an
// artifact they have not looked at.
func TestRenderingTheMatrixAloneLeavesTheOtherRegions(t *testing.T) {
	t.Chdir(repoRoot)
	held, err := renderMatrixOnly(markerRegion("release", "headline", "a body nothing here should touch"))
	if err != nil {
		t.Fatalf("a region this run does not render should be left alone: %v", err)
	}
	if held != "a body nothing here should touch" {
		t.Errorf("the region should be returned as the file has it, got %q", held)
	}
	matrix, err := renderMatrixOnly(markerRegion("matrix", "capabilities", "stale"))
	if err != nil {
		t.Fatalf("the matrix region should render: %v", err)
	}
	if !strings.Contains(matrix, "| Capability |") {
		t.Errorf("the matrix region should be regenerated, got %q", matrix)
	}
}
