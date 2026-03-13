package main

import (
	"fmt"
	"time"

	"github.com/iqhive/iqkvs/dev/bench/suites"
	"github.com/iqhive/iqkvs/dev/bench/summary"
)

// accounting is what a run produced, set against what it was admitted on.
//
// Everything here is written into the manifest entry, so that the comparison
// is a fact of the artifact rather than a line in a log nobody kept.
type accounting struct {
	// Status is [summary.Complete] when the run finished and
	// [summary.Incomplete] when it did not.
	Status string `json:"status"`
	// Declared is the cell count the registration states and the projection
	// was computed from; Measured, Skipped and Failed are what the run
	// produced, and Unaccounted is what is left over.
	Declared    int `json:"cells_declared"`
	Measured    int `json:"cells_measured"`
	Skipped     int `json:"cells_skipped"`
	Failed      int `json:"cells_failed"`
	Unaccounted int `json:"cells_unaccounted"`
	// Outcomes names each cell that produced no measurement and says what it
	// printed. A count alone would tell a reader that the sweep is short and
	// not which arm of it is missing, and in two of the first campaign's
	// suites the missing arm was the argument the decision turns on.
	Outcomes []summary.Outcome `json:"outcomes,omitempty"`
	// Projected and Elapsed are what the suite was admitted at and what it
	// spent, and Reserved is the projection scaled to the cells that actually
	// ran, which is what the elapsed time is compared with.
	Projected string `json:"projected"`
	Reserved  string `json:"reserved_for_the_cells_that_ran"`
	Elapsed   string `json:"elapsed"`
	// SetupCharge is what the projection charged one setup and SetupMean what
	// the guard reported over the run's cells, or empty where no cell reported
	// the metric at all.
	SetupCharge string `json:"setup_charge"`
	SetupMean   string `json:"setup_mean,omitempty"`
	// Notes are the sentences a reader of the manifest is owed, in the words
	// the runner printed them.
	Notes []string `json:"notes"`
}

// underspendFactor is how far under the time reserved for the cells that ran a
// suite may come in before the run is refused.
//
// The projection is an allowance and not an estimate, so a run inside it says
// nothing; every suite comes in under. What this catches is the other
// direction of the same defect the setup check catches upwards: a registration
// whose declared cost reserves campaign time that no run of it spends, taken
// from the suites that would have used it.
//
// The factor is deliberately far from where the machine could decide it. Every
// run of a suite sits somewhere in a range, because the machine is shared and
// a preparation over a socket is not the same work twice, and a threshold
// inside that range would refuse a suite on Tuesday and pass it on Wednesday
// with nothing changed. This one is outside it: a suite that spends an eighth
// of what it reserved did not get there by being unlucky. What that leaves is
// the milder case, a suite reserving a few times what it spends, which is
// reported in the run's accounting and in the manifest and is not refused,
// because the campaign's ceiling can carry it while a declaration wrong by an
// order of magnitude cannot.
const underspendFactor = 8

// reconcile compares what the run produced with what it was admitted on.
func reconcile(s suites.Suite, p suites.Projection, cells []summary.Cell, outcomes []summary.Outcome, took time.Duration, failed bool) accounting {
	a := accounting{
		Status:      summary.Complete,
		Declared:    p.Cells,
		Measured:    len(cells),
		Outcomes:    outcomes,
		Projected:   p.Duration.Round(time.Second).String(),
		Elapsed:     took.Round(time.Second).String(),
		SetupCharge: p.SetupCharge.Round(time.Millisecond).String(),
	}
	if failed {
		a.Status = summary.Incomplete
	}
	// A cell is counted once, by what it produced. The suites run each cell
	// several times over, so one can report rows on an early repeat and stop
	// on a later one; counting it in both columns would make the accounting
	// say the suite ran cells its registration does not declare, which is a
	// different finding from the one it would be reporting.
	rows := make(map[string]bool, len(cells))
	for _, c := range cells {
		rows[c.ID] = true
	}
	stopped := 0
	for _, o := range outcomes {
		if rows[o.ID] {
			stopped++
			continue
		}
		switch o.Kind {
		case summary.Skipped:
			a.Skipped++
		case summary.Failed:
			a.Failed++
		}
	}
	a.Unaccounted = a.Declared - a.Measured - a.Skipped - a.Failed
	a.Reserved = reserved(p, a).Round(time.Second).String()
	if mean, n, _, _ := setupOf(cells); n > 0 {
		a.SetupMean = mean.Round(time.Millisecond).String()
	}

	a.Notes = append(a.Notes, fmt.Sprintf(
		"the registration declares %d cell(s); the run measured %d, %d skipped and %d failed",
		a.Declared, a.Measured, a.Skipped, a.Failed))
	if stopped > 0 {
		a.Notes = append(a.Notes, fmt.Sprintf(
			"%d cell(s) reported on one repeat and stopped on another; each is counted as measured and what it said is below, "+
				"and a figure taken from such a cell rests on fewer samples than the rest of the table",
			stopped))
	}
	for _, o := range outcomes {
		a.Notes = append(a.Notes, fmt.Sprintf("%s: %s", o.ID, outcomeLine(o)))
	}
	if a.Status == summary.Incomplete {
		a.Notes = append(a.Notes, "the suite did not finish, so what is recorded here is what it managed before it stopped")
	}
	return a
}

// outcomeLine renders one cell's fate for a person.
func outcomeLine(o summary.Outcome) string {
	verb := "skipped"
	if o.Kind == summary.Failed {
		verb = "failed"
	}
	if o.Reason == "" {
		return verb + ", printing no reason"
	}
	return verb + ", saying: " + o.Reason
}

// reserved is the projection scaled to the cells that produced a measurement.
//
// A suite whose cells skip has not spent the time reserved for them and should
// not be reported as having under-spent its projection: the skip is the
// finding there, and it is reported as one. Scaling is what keeps the two
// findings separate, so that a suite is refused for the thing that is actually
// wrong with it.
func reserved(p suites.Projection, a accounting) time.Duration {
	if p.Cells <= 0 || a.Measured <= 0 {
		return 0
	}
	return time.Duration(float64(p.Duration) * float64(a.Measured) / float64(p.Cells))
}

// unaccountedCells refuses a run whose cells went missing without a trace.
//
// A cell that skips prints its reason under the chatty flag the runner passes,
// and a cell that fails prints its failure, so every cell a suite declares is
// either measured or named. One that is neither has vanished: the match
// selected fewer cells than the registration counts, or the suite stopped
// building part of its own sweep, and either way the artifact is short of rows
// nobody can account for. A suite that produced more rows than it declares is
// the same defect the other way up, and it is worse for the campaign, because
// the ceiling every other suite is scheduled under was computed from the
// smaller number.
//
// It is checked only for a run that finished. A suite killed at the ceiling or
// stopped by a failing cell is short of rows for a reason the run already
// reports, and refusing it twice would bury that reason.
func unaccountedCells(s suites.Suite, a accounting) error {
	if a.Status != summary.Complete || a.Unaccounted == 0 {
		return nil
	}
	if a.Unaccounted > 0 {
		return fmt.Errorf("%d cell(s) of %s produced neither a measurement nor a skip: the registration declares %d and the run accounted for %d; "+
			"either the match selects fewer cells than the registration counts, or cells the sweep should build are not being built, "+
			"and a table drawn from this run is short of rows nothing explains",
			a.Unaccounted, s.Name, a.Declared, a.Declared-a.Unaccounted)
	}
	return fmt.Errorf("%s ran %d cell(s) and its registration declares %d, so the projection that admitted it to the campaign was computed from the wrong number; "+
		"the cell-count test in the suite's own package is what holds the registration to the sweep, and 'iqkvs-bench budget' says what the correction costs",
		s.Name, a.Measured+a.Skipped+a.Failed, a.Declared)
}

// underspentItsProjection refuses a run that spent a small part of the time
// its projection reserved for the cells that ran.
//
// The setup accounting is checked in one direction: a suite whose setups cost
// more than the charge is reported and refused alongside a suite that also ran
// long. The other direction had nothing at all, and a registration that
// over-reserves is a registration that was wrong in the way nobody looks for:
// the campaign has a ceiling, the ceiling is spent on projections, and time
// reserved for a cell that does not use it is time the suites still to arrive
// do not get. A cell that prepares much less than it charged for is also a
// cell measuring less than its name says, which is the reason to read the
// declaration again rather than only to reclaim the time.
//
// The comparison is against the time reserved for the cells that produced a
// measurement rather than the whole projection, so that a suite whose cells
// skipped is refused for the skip and not for this.
func underspentItsProjection(s suites.Suite, p suites.Projection, a accounting, took time.Duration) error {
	if a.Status != summary.Complete || took <= 0 {
		return nil
	}
	want := reserved(p, a)
	if want <= 0 || took*underspendFactor >= want {
		return nil
	}
	return fmt.Errorf("%s spent %v of the %v its projection reserves for the %d cell(s) that ran, which is under an eighth of it; "+
		"the registration's own declaration is what the campaign's ceiling was spent on, so either it states what these cells now cost "+
		"or the cells do the preparation it charged them for; 'iqkvs-bench budget' says what the correction gives back to the campaign",
		s.Name, took.Round(time.Second), want.Round(time.Second), a.Measured)
}

// setupOf returns what the guard reported over a run's cells: the mean, how
// many cells reported it at all, and the worst of them with its name.
//
// It is one function because two checks read the same figures and a second
// copy of the arithmetic would let them disagree about what a run's setups
// cost.
func setupOf(cells []summary.Cell) (mean time.Duration, reported int, worst time.Duration, worstCell string) {
	unit := setupUnitKey()
	total, high := 0.0, 0.0
	for _, c := range cells {
		v, ok := c.Metrics[unit]
		if !ok {
			continue
		}
		total += v
		reported++
		if v > high {
			high, worstCell = v, c.ID
		}
	}
	if reported == 0 {
		return 0, 0, 0, ""
	}
	ms := func(v float64) time.Duration { return time.Duration(v * float64(time.Millisecond)) }
	return ms(total / float64(reported)), reported, ms(high), worstCell
}
