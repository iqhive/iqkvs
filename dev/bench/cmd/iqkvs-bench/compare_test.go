package main

import (
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/dev/bench/summary"
)

// cell builds one measurement for the comparison tests.
func cell(suite, id, benchmark string, metrics map[string]float64) summary.Cell {
	return summary.Cell{Suite: suite, ID: id, Benchmark: benchmark, Metrics: metrics}
}

// artifact builds a summary of one machine holding the given cells.
func artifact(machine, commit string, cells ...summary.Cell) summary.Summary {
	return summary.Summary{Machine: summary.Machine{Name: machine}, Commit: commit, Cells: cells}
}

// TestAComparisonAcrossMachinesIsRefused is the one case where rendering the
// table would be worse than writing nothing.
//
// Two machines differ by more than any revision does, so a delta between them
// is a number about the hardware wearing the name of a change.
func TestAComparisonAcrossMachinesIsRefused(t *testing.T) {
	base := artifact("refbox-amd64", "a", cell("release", "BenchmarkX/p=1", "BenchmarkX", map[string]float64{"ns_op": 100}))
	now := artifact("refbox-arm64", "b", cell("release", "BenchmarkX/p=1", "BenchmarkX", map[string]float64{"ns_op": 100}))
	if _, err := compare("old", "new", base, now); err == nil {
		t.Fatal("two machines were compared and the difference was published as a change")
	}
}

// TestTheCellsOnlyOneArtifactHoldsAreNamed is the difference a table of deltas
// cannot show.
func TestTheCellsOnlyOneArtifactHoldsAreNamed(t *testing.T) {
	base := artifact("m", "a",
		cell("release", "BenchmarkKept", "BenchmarkKept", map[string]float64{"ns_op": 100}),
		cell("release", "BenchmarkDropped", "BenchmarkDropped", map[string]float64{"ns_op": 100}))
	now := artifact("m", "b",
		cell("release", "BenchmarkKept", "BenchmarkKept", map[string]float64{"ns_op": 100}),
		cell("release", "BenchmarkAdded", "BenchmarkAdded", map[string]float64{"ns_op": 100}))

	c, err := compare("old", "new", base, now)
	if err != nil {
		t.Fatalf("comparing: %v", err)
	}
	if len(c.Paired) != 1 || c.Paired[0].ID != "BenchmarkKept" {
		t.Fatalf("the paired cells are %v", c.Paired)
	}
	report := string(renderRegressions(c, gate{Machine: "m"}))
	for _, want := range []string{"BenchmarkDropped", "BenchmarkAdded"} {
		if !strings.Contains(report, want) {
			t.Errorf("the report does not name %s, which only one artifact holds", want)
		}
	}
}

// TestACountedIncreaseIsReportedWithoutAThreshold holds the rule the gates
// README states: an allocation is a discrete event, so an increase in one is
// decidable on a machine that can decide nothing else.
func TestACountedIncreaseIsReportedWithoutAThreshold(t *testing.T) {
	base := artifact("m", "a", cell("release", "BenchmarkX", "BenchmarkX", map[string]float64{"allocs_op": 1, "ns_op": 100}))
	now := artifact("m", "b", cell("release", "BenchmarkX", "BenchmarkX", map[string]float64{"allocs_op": 2, "ns_op": 100}))

	c, err := compare("old", "new", base, now)
	if err != nil {
		t.Fatalf("comparing: %v", err)
	}
	cannotGate := gate{Machine: "m", Read: true, Usable: false, Assessment: "too noisy", FixedGatePct: map[string]float64{criticalCell: 7}}
	report := string(renderRegressions(c, cannotGate))
	counted, _, _ := strings.Cut(report, "## Timed differences")
	if !strings.Contains(counted, "allocations per operation") {
		t.Error("an allocation was added and the counted section does not say so")
	}
	if strings.Contains(counted, "Nothing rose") {
		t.Error("an allocation was added and the counted section says nothing rose")
	}
}

// TestAMachineThatCannotGateCallsNothingARegression holds the report to what
// the benchmark policy concluded about this machine.
//
// A timed difference past the threshold is still worth a row, because it is
// what somebody looks at; what it may not be called is a result.
func TestAMachineThatCannotGateCallsNothingARegression(t *testing.T) {
	base := artifact("m", "a", cell("release", "BenchmarkX", "BenchmarkX", map[string]float64{"ns_op": 100}))
	now := artifact("m", "b", cell("release", "BenchmarkX", "BenchmarkX", map[string]float64{"ns_op": 150}))

	c, err := compare("old", "new", base, now)
	if err != nil {
		t.Fatalf("comparing: %v", err)
	}
	cannotGate := gate{Machine: "m", Read: true, Usable: false, Assessment: "too noisy", FixedGatePct: map[string]float64{criticalCell: 7}}
	report := string(renderRegressions(c, cannotGate))
	if !strings.Contains(report, "unmeasured") {
		t.Error("a timed difference on a machine that cannot gate is not labelled unmeasured")
	}
	if strings.Contains(report, "slower, past") {
		t.Error("a machine whose calibration says it cannot gate called a timed difference a regression")
	}

	canGate := gate{Machine: "m", Read: true, Usable: true, FixedGatePct: map[string]float64{criticalCell: 7}}
	if judged := string(renderRegressions(c, canGate)); !strings.Contains(judged, "slower, past") {
		t.Error("a machine whose calibration can gate did not call a difference past the gate a regression")
	}
}

// TestATimedDifferenceInsideTheGateIsNotARow keeps the report to what has to
// be looked at, with the whole table in the paired file beside it.
func TestATimedDifferenceInsideTheGateIsNotARow(t *testing.T) {
	base := artifact("m", "a", cell("release", "BenchmarkX", "BenchmarkX", map[string]float64{"ns_op": 100}))
	now := artifact("m", "b", cell("release", "BenchmarkX", "BenchmarkX", map[string]float64{"ns_op": 101}))

	c, err := compare("old", "new", base, now)
	if err != nil {
		t.Fatalf("comparing: %v", err)
	}
	report := string(renderRegressions(c, gate{Machine: "m", Read: true, FixedGatePct: map[string]float64{criticalCell: 7}}))
	if !strings.Contains(report, "No timed figure moved by enough") {
		t.Error("a one per cent change against a seven per cent gate was given a row")
	}
	if paired := string(renderPairs(c)); !strings.Contains(paired, "+1.0%") {
		t.Error("the paired table does not hold the change the report left out")
	}
}

// TestAMetricOnlyOneMeasurementCarriesIsNotDifferenced stops a cell that
// started reporting a figure from reading as a cell whose figure moved.
func TestAMetricOnlyOneMeasurementCarriesIsNotDifferenced(t *testing.T) {
	base := artifact("m", "a", cell("release", "BenchmarkX", "BenchmarkX", map[string]float64{"ns_op": 100}))
	now := artifact("m", "b", cell("release", "BenchmarkX", "BenchmarkX", map[string]float64{"ns_op": 100, "allocs_op": 3}))

	c, err := compare("old", "new", base, now)
	if err != nil {
		t.Fatalf("comparing: %v", err)
	}
	if len(c.Paired) != 1 {
		t.Fatalf("the paired cells are %v", c.Paired)
	}
	for _, m := range c.Paired[0].Metrics {
		if m.Unit == "allocs_op" {
			t.Error("a metric the baseline never measured was differenced against nothing")
		}
	}
}
