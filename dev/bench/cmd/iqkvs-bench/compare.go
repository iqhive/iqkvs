package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/iqhive/iqkvs/dev/bench/summary"
)

// This file is the comparison between two artifacts, which is the part of
// the design a run could not produce.
//
// The section lists benchstat.txt and regressions.md among what a results
// directory holds, and no run of a suite can write either: both are a
// statement about this artifact against another one, and a run knows about one
// directory. So they are a command of their own, made after the campaign,
// against the release the campaign is meant to be compared with.
//
// What the two files are not is the output of golang.org/x/perf/cmd/benchstat.
// That tool is not a dependency of this module and the rule about what the
// development module may require is not worth bending for a text file; the
// figures it would summarise are already in each artifact's summary.json,
// medians and confidence intervals and all, because the parser that reads a
// benchmark line writes them there. So the table is rendered from those, under
// the name the design gives the file, and the file's own first lines say
// what wrote it. A reader who wants benchstat's own output has the raw files to
// run it over.
//
// What the comparison may conclude is narrower than the word "regressions"
// suggests, and the report says so in its own words rather than in a footnote.
// Without a retained usable calibration, a timed difference is recorded
// and labelled rather than enforced. What is decidable is counted rather than timed: an
// allocation is a discrete event and an increase in allocations or in bytes per
// operation is a difference nobody has to be sure about the noise to believe.

// The two files the comparison writes, as section 28 names them.
const (
	benchstatFile   = "benchstat.txt"
	regressionsFile = "regressions.md"
)

// The two places a machine's calibration lives, one relative to the development
// module and one to the repository root.
//
// Commands may run from the repository root or the development module;
// both locations must resolve the same optional calibration.
const (
	gatesDirFromModule = "bench/gates"
	gatesDirFromRoot   = "dev/bench/gates"
)

// gateFile returns the calibration's path from wherever this command was run,
// and whether it is there at all.
//
// Missing calibration and unreadable calibration need distinct reports.
func gateFile(name string) (string, bool) {
	for _, dir := range []string{gatesDirFromModule, gatesDirFromRoot} {
		path := filepath.Join(dir, name+".json")
		if _, err := os.Stat(path); err == nil {
			return path, true
		}
	}
	return "", false
}

// The metrics an artifact carries that are counted rather than timed.
//
// They are the two the gates README says block unconditionally: an allocation
// is a discrete event, so there is nothing to be noisy about, and bytes per
// operation is the size of those allocations. Everything else an artifact
// records is a duration or a rate and is subject to whatever the machine's
// calibration says about it.
var countedMetrics = map[string]string{
	"allocs_op": "allocations per operation",
	"b_op":      "bytes per operation",
}

// compareCmd writes the two files that compare one artifact with another.
func compareCmd(args []string) {
	fs := flag.NewFlagSet("compare", flag.ExitOnError)
	baseline := fs.String("baseline", "", "the artifact directory to compare against, for example dev/bench/results/v0.2.0/refbox-amd64 (required)")
	out := fs.String("out", "", "the artifact directory to compare and write the two files into (required)")
	_ = fs.Parse(args)

	if *baseline == "" || *out == "" {
		fmt.Fprintln(os.Stderr, "iqkvs-bench compare: -baseline and -out are both required")
		os.Exit(2)
	}

	base, err := readSummary(*baseline)
	if err != nil {
		fatal(err)
	}
	now, err := readSummary(*out)
	if err != nil {
		fatal(err)
	}
	c, err := compare(*baseline, *out, base, now)
	if err != nil {
		fatal(err)
	}
	g, gerr := readGate(now.Machine.Name)
	if gerr != nil {
		// A calibration that is there and unreadable stops the comparison
		// rather than being written down as an absence, because the file this
		// command publishes would otherwise tell a reader that the machine has
		// no calibration while one sits beside it.
		fatal(gerr)
	}

	if werr := writeAtomic(filepath.Join(*out, benchstatFile), renderPairs(c)); werr != nil {
		fatal(werr)
	}
	if werr := writeAtomic(filepath.Join(*out, regressionsFile), renderRegressions(c, g)); werr != nil {
		fatal(werr)
	}
	if werr := writeChecksums(*out); werr != nil {
		fatal(werr)
	}
	fmt.Printf("iqkvs-bench: %d cell(s) are in both artifacts, %d only in %s and %d only in %s; wrote %s and %s\n",
		len(c.Paired), len(c.OnlyBaseline), *baseline, len(c.OnlyCurrent), *out,
		filepath.Join(*out, benchstatFile), filepath.Join(*out, regressionsFile))
}

// pairedMetric is one metric of one cell, in both artifacts.
type pairedMetric struct {
	// Unit is the key the summary records the metric under.
	Unit string
	// Base and Now are the medians, and BaseCI and NowCI the half-widths of
	// the confidence interval of the mean, which is what says whether a
	// difference between the two means anything at all.
	Base, Now, BaseCI, NowCI float64
}

// Delta is the difference as a percentage of the baseline, and whether the
// baseline leaves one to compute.
//
// A baseline of nought has no percentage: a cell that allocated nothing and now
// allocates something is an infinite increase, which is a true statement and a
// useless number, so the report says what both figures were instead.
func (m pairedMetric) Delta() (float64, bool) {
	if m.Base == 0 {
		return 0, false
	}
	return (m.Now - m.Base) / math.Abs(m.Base) * 100, true
}

// pairedCell is one cell measured in both artifacts.
type pairedCell struct {
	Suite, ID, Benchmark string
	Metrics              []pairedMetric
}

// comparison is what the two files are rendered from.
type comparison struct {
	// BaselineDir and CurrentDir are where the two summaries were read from,
	// which is what a reader needs in order to repeat the comparison.
	BaselineDir, CurrentDir string
	// Machine is the machine both artifacts were measured on. A comparison
	// across machines is refused rather than rendered.
	Machine string
	// BaselineCommit and CurrentCommit are the revisions the two directories
	// correspond to.
	BaselineCommit, CurrentCommit string
	// Paired are the cells both artifacts hold, ordered by suite and cell.
	Paired []pairedCell
	// OnlyBaseline and OnlyCurrent name the cells one artifact holds and the
	// other does not, which is a difference between two campaigns that no
	// table of deltas would show.
	OnlyBaseline, OnlyCurrent []string
}

// compare pairs the cells of two artifacts.
//
// It refuses two machines rather than rendering them. the design
// names the reference machines and the benchmark policy concluded that this one cannot
// compare a number from one run with a number from another on the same machine;
// a table that quietly differenced two machines would be the same mistake with
// a larger error.
func compare(baselineDir, currentDir string, base, now summary.Summary) (comparison, error) {
	if len(now.Cells) == 0 {
		return comparison{}, fmt.Errorf("%s holds no cells, so there is nothing to compare with %s", currentDir, baselineDir)
	}
	if len(base.Cells) == 0 {
		return comparison{}, fmt.Errorf("%s holds no cells, so it is not an artifact anything can be compared against", baselineDir)
	}
	if base.Machine.Name != now.Machine.Name {
		return comparison{}, fmt.Errorf("%s was measured on %s and %s on %s, and a difference between two machines is not a difference between two revisions",
			baselineDir, base.Machine.Name, currentDir, now.Machine.Name)
	}

	c := comparison{
		BaselineDir: baselineDir, CurrentDir: currentDir,
		Machine:        now.Machine.Name,
		BaselineCommit: base.Commit, CurrentCommit: now.Commit,
	}
	was := map[string]summary.Cell{}
	for _, cell := range base.Cells {
		was[cellKey(cell)] = cell
	}
	seen := map[string]bool{}
	for _, cell := range now.Cells {
		key := cellKey(cell)
		seen[key] = true
		old, ok := was[key]
		if !ok {
			c.OnlyCurrent = append(c.OnlyCurrent, key)
			continue
		}
		c.Paired = append(c.Paired, pairedCell{
			Suite: cell.Suite, ID: cell.ID, Benchmark: cell.Benchmark,
			Metrics: pairMetrics(old, cell),
		})
	}
	for _, cell := range base.Cells {
		if key := cellKey(cell); !seen[key] {
			c.OnlyBaseline = append(c.OnlyBaseline, key)
		}
	}
	sort.Slice(c.Paired, func(i, j int) bool {
		if c.Paired[i].Suite != c.Paired[j].Suite {
			return c.Paired[i].Suite < c.Paired[j].Suite
		}
		return c.Paired[i].ID < c.Paired[j].ID
	})
	sort.Strings(c.OnlyBaseline)
	sort.Strings(c.OnlyCurrent)
	return c, nil
}

// cellKey is what makes a cell of one artifact the same cell as a cell of
// another: the suite that measured it and the name it was measured under.
//
// The suite is part of it because two suites may measure one benchmark under
// different build tags, and a comparison that paired those two would be
// differencing the safe build against the unsafe one.
func cellKey(c summary.Cell) string { return c.Suite + "\x00" + c.ID }

// cellSuite and cellID take a key apart for rendering.
func cellSuite(key string) string { suite, _, _ := strings.Cut(key, "\x00"); return suite }
func cellID(key string) string    { _, id, _ := strings.Cut(key, "\x00"); return id }

// pairMetrics returns every metric both measurements of a cell carry.
//
// A metric one of them does not have is left out rather than differenced
// against nought: a cell that started reporting a figure has not changed that
// figure, it has started reporting it, and a hundred per cent increase against
// a baseline that never measured it would be a number about this program.
func pairMetrics(old, now summary.Cell) []pairedMetric {
	out := make([]pairedMetric, 0, len(now.Metrics))
	for unit, value := range now.Metrics {
		before, ok := old.Metrics[unit]
		if !ok {
			continue
		}
		out = append(out, pairedMetric{
			Unit: unit, Base: before, Now: value,
			BaseCI: old.CI95[unit], NowCI: now.CI95[unit],
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Unit < out[j].Unit })
	return out
}

// gate is a machine's calibration, as dev/bench/gates holds it.
type gate struct {
	// Machine is whose calibration this is.
	Machine string `json:"machine"`
	// Usable is the calibration's own verdict on whether this machine can
	// decide that a timed difference is a regression.
	Usable bool `json:"usable_for_gating"`
	// Assessment is that verdict in words, which is what a report quotes
	// rather than restating.
	Assessment string `json:"assessment"`
	// GatePct is the per-benchmark threshold, and FixedGatePct the ones that
	// come from a rule rather than from noise.
	GatePct      map[string]float64 `json:"gate_pct"`
	FixedGatePct map[string]float64 `json:"fixed_gate_pct"`
	// Read says whether a calibration was found at all. A machine with none is
	// a machine that has decided nothing, which is different from one that has
	// decided it cannot gate.
	Read bool `json:"-"`
}

// criticalCell is the fixed gate a benchmark with no calibration of its own
// falls back to.
const criticalCell = "critical_cell"

// readGate reads a machine's calibration, and returns one that says it was not
// found rather than failing.
//
// A comparison is still worth writing on a machine nobody has calibrated: what
// changes is what the report may conclude, and saying that is the report's job.
func readGate(name string) (gate, error) {
	g := gate{Machine: name}
	path, found := gateFile(name)
	if !found {
		return g, nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return g, fmt.Errorf("%s is the calibration for %s and cannot be read: %w", path, name, err)
	}
	if err := json.Unmarshal(b, &g); err != nil {
		return gate{Machine: name}, fmt.Errorf("%s is the calibration for %s and does not parse: %w", path, name, err)
	}
	g.Machine, g.Read = name, true
	return g, nil
}

// pct is the threshold a timed difference of this benchmark has to pass before
// the machine's own calibration will call it anything.
func (g gate) pct(benchmark string) (float64, bool) {
	if v, ok := g.GatePct[benchmark]; ok {
		return v, true
	}
	v, ok := g.FixedGatePct[criticalCell]
	return v, ok
}

// decides reports whether this machine's calibration lets a timed difference
// be called a regression at all.
func (g gate) decides() bool { return g.Read && g.Usable }

// renderPairs writes the paired table.
func renderPairs(c comparison) []byte {
	var b strings.Builder
	fmt.Fprintf(&b, "%s\n", strings.Repeat("=", 78))
	fmt.Fprintf(&b, "Paired figures for every cell both artifacts hold.\n\n")
	fmt.Fprintf(&b, "Written by 'iqkvs-bench compare' from the two summary.json files below, and\n")
	fmt.Fprintf(&b, "not by golang.org/x/perf/cmd/benchstat, which this module does not require.\n")
	fmt.Fprintf(&b, "It carries the name the design gives the file. The raw output\n")
	fmt.Fprintf(&b, "each artifact holds under raw/ is what to run that tool over.\n\n")
	fmt.Fprintf(&b, "baseline: %s (commit %s)\n", c.BaselineDir, orNone(c.BaselineCommit))
	fmt.Fprintf(&b, "this one: %s (commit %s)\n", c.CurrentDir, orNone(c.CurrentCommit))
	fmt.Fprintf(&b, "machine:  %s\n\n", c.Machine)
	fmt.Fprintf(&b, "Each figure is the median of the samples, followed by the half-width of the\n")
	fmt.Fprintf(&b, "95 per cent confidence interval of the mean. The last column is the change as\n")
	fmt.Fprintf(&b, "a percentage of the baseline, positive where the figure rose. Whether a change\n")
	fmt.Fprintf(&b, "means anything on this machine is what %s says.\n", regressionsFile)
	fmt.Fprintf(&b, "%s\n\n", strings.Repeat("=", 78))

	suite := ""
	for _, cell := range c.Paired {
		if cell.Suite != suite {
			suite = cell.Suite
			fmt.Fprintf(&b, "\n## suite %s\n\n", orNone(suite))
		}
		fmt.Fprintf(&b, "%s\n", cell.ID)
		for _, m := range cell.Metrics {
			fmt.Fprintf(&b, "  %-18s %16s %16s  %s\n", m.Unit,
				figure(m.Base, m.BaseCI), figure(m.Now, m.NowCI), delta(m))
		}
	}
	if len(c.OnlyBaseline)+len(c.OnlyCurrent) > 0 {
		fmt.Fprintf(&b, "\n%d cell(s) are in one artifact and not the other and are listed in %s.\n",
			len(c.OnlyBaseline)+len(c.OnlyCurrent), regressionsFile)
	}
	return []byte(b.String())
}

// figure renders a median with its confidence interval.
func figure(v, ci float64) string {
	if ci == 0 {
		return trim(v)
	}
	return trim(v) + "±" + trim(ci)
}

// delta renders the change as a percentage, or says why there is none.
func delta(m pairedMetric) string {
	d, ok := m.Delta()
	if !ok {
		return "baseline is zero"
	}
	return fmt.Sprintf("%+.1f%%", d)
}

// trim renders a figure without trailing noise, because a column of numbers is
// read by its shape before it is read by its value.
func trim(v float64) string {
	s := fmt.Sprintf("%.4g", v)
	return s
}

// orNone renders an empty field as something a reader can tell from a blank.
func orNone(s string) string {
	if s == "" {
		return "(not recorded)"
	}
	return s
}

// renderRegressions writes the report.
func renderRegressions(c comparison, g gate) []byte {
	var b strings.Builder
	b.WriteString("# Regressions\n\n")
	fmt.Fprintf(&b, "`%s` against `%s`, on %s, written by `iqkvs-bench compare`.\n\n",
		c.CurrentDir, c.BaselineDir, c.Machine)
	fmt.Fprintf(&b, "- baseline commit: %s\n- this commit: %s\n- cells in both: %d\n\n",
		orNone(c.BaselineCommit), orNone(c.CurrentCommit), len(c.Paired))

	b.WriteString("## What this machine can decide\n\n")
	switch {
	case !g.Read:
		fmt.Fprintf(&b, "No calibration was found for %s under `%s`. Until one exists, nothing\n", c.Machine, gatesDirFromRoot)
		b.WriteString("here is a regression: the timed differences below are recorded and not\n")
		b.WriteString("judged, and only the counted ones are decidable.\n\n")
	case !g.Usable:
		b.WriteString("The calibration for this machine says it cannot decide whether a timed\n")
		b.WriteString("difference is a regression, in these words:\n\n")
		fmt.Fprintf(&b, "> %s\n\n", g.Assessment)
		b.WriteString("So every timed difference below is recorded as unmeasured. What is still\n")
		b.WriteString("decidable is counted rather than timed: an allocation is a discrete event\n")
		b.WriteString("and does not need a threshold.\n\n")
	default:
		b.WriteString("The calibration for this machine gives a threshold per benchmark, and a\n")
		b.WriteString("timed difference past it is reported below as a regression.\n\n")
	}

	renderCounted(&b, c)
	renderTimed(&b, c, g)
	renderMissing(&b, c)
	return []byte(b.String())
}

// figureRow is one metric of one paired cell, ready to be put in a table.
//
// It exists so that the two reports that render these rows, the regressions
// file this file writes and the pull request comment ab.go writes, take the
// same rows in the same order from the same place. The two differ in what they
// say about a row and in which rows they leave out, and neither of those is a
// reason for two pieces of code to decide separately what a row is.
type figureRow struct {
	Suite, ID, Benchmark, Unit string
	Base, Now, BaseCI, NowCI   float64
	// Change is the difference as a percentage of the baseline, and
	// Comparable says whether there was a baseline to take it against.
	Change     float64
	Comparable bool
}

// ChangeText renders the change, or says what happened instead where there is
// no percentage to give.
//
// A baseline of nought has no percentage, and the two figures said plainly are
// what a reader can act on: a cell that allocated nothing and now allocates
// something is an infinite increase, which is true and useless.
func (f figureRow) ChangeText() string {
	switch {
	case f.Base == f.Now:
		return "none"
	case !f.Comparable:
		return "from zero to " + trim(f.Now)
	default:
		return fmt.Sprintf("%+.1f%%", f.Change)
	}
}

// figureRows returns every metric of every paired cell, taking the counted
// ones or the timed ones according to what the caller asks for.
func figureRows(c comparison, counted bool) []figureRow {
	var out []figureRow
	for _, cell := range c.Paired {
		for _, m := range cell.Metrics {
			if _, isCounted := countedMetrics[m.Unit]; isCounted != counted {
				continue
			}
			// Not named comparable, which is a predeclared identifier and
			// would be shadowed here for no gain.
			change, haveBase := m.Delta()
			out = append(out, figureRow{
				Suite: cell.Suite, ID: cell.ID, Benchmark: cell.Benchmark, Unit: m.Unit,
				Base: m.Base, Now: m.Now, BaseCI: m.BaseCI, NowCI: m.NowCI,
				Change: change, Comparable: haveBase,
			})
		}
	}
	return out
}

// countedFigures are the metrics no threshold applies to, wherever the two
// measurements differ at all.
//
// The difference is taken in both directions, because these are the figures a
// machine's noise cannot touch and a fall in them is as much a fact as a rise.
// A report that wants only the rises, as the regressions file does, says so
// where it renders them.
func countedFigures(c comparison) []figureRow {
	var out []figureRow
	for _, f := range figureRows(c, true) {
		if f.Base != f.Now {
			out = append(out, f)
		}
	}
	return out
}

// timedFigures are every timed metric both measurements carry, unfiltered,
// because what a report leaves out of them depends on what it may conclude.
func timedFigures(c comparison) []figureRow { return figureRows(c, false) }

// renderCounted writes the differences that need no threshold.
func renderCounted(b *strings.Builder, c comparison) {
	b.WriteString("## Counted differences\n\n")
	b.WriteString("Allocations and bytes per operation, wherever either rose. These block\n")
	b.WriteString("unconditionally under the rule in `dev/bench/gates/README.md`.\n\n")
	rows := 0
	var table strings.Builder
	table.WriteString("| Suite | Cell | Metric | Baseline | This run |\n|---|---|---|---|---|\n")
	// The rises only, because this is a report of what somebody has to answer
	// for and a cell that allocates less than it did is not that. The pull
	// request comment takes the same rows in both directions, because it
	// reports rather than accuses.
	for _, f := range countedFigures(c) {
		if f.Now <= f.Base {
			continue
		}
		rows++
		fmt.Fprintf(&table, "| %s | `%s` | %s | %s | %s |\n",
			orNone(f.Suite), f.ID, countedMetrics[f.Unit], trim(f.Base), trim(f.Now))
	}
	if rows == 0 {
		b.WriteString("Nothing rose.\n\n")
		return
	}
	b.WriteString(table.String())
	b.WriteString("\n")
}

// renderTimed writes the timed differences, judged or not according to what
// the machine's calibration says it can do.
func renderTimed(b *strings.Builder, c comparison, g gate) {
	b.WriteString("## Timed differences\n\n")
	b.WriteString("Every timed figure a paired cell reports, wherever it moved by more than the\n")
	b.WriteString("threshold for that benchmark, with the threshold in the last column. The\n")
	b.WriteString("preparation guard's own figure is among them: a cell whose setup moved has not\n")
	b.WriteString("changed what it measures, and it is here because it is what the registration\n")
	b.WriteString("that admitted the suite is held to.\n\n")
	rows := 0
	var table strings.Builder
	table.WriteString("| Suite | Cell | Metric | Baseline | This run | Change | Standing and gate |\n|---|---|---|---|---|---|---|\n")
	for _, f := range timedFigures(c) {
		if !f.Comparable {
			continue
		}
		standing, report := timedStanding(g, f.Benchmark, f.Change)
		if !report {
			continue
		}
		rows++
		fmt.Fprintf(&table, "| %s | `%s` | %s | %s | %s | %+.1f%% | %s |\n",
			orNone(f.Suite), f.ID, f.Unit, trim(f.Base), trim(f.Now), f.Change, standing)
	}
	if rows == 0 {
		b.WriteString("No timed figure moved by enough for this machine to say anything about it.\n\n")
		return
	}
	b.WriteString(table.String())
	b.WriteString("\n")
}

// timedStanding says what the machine's calibration makes of one timed change,
// and whether the change is worth a row at all.
//
// A change under the threshold is left out whatever the machine can decide,
// because a report of every cell is the paired table and this is the report of
// what somebody has to look at.
func timedStanding(g gate, benchmark string, change float64) (string, bool) {
	threshold, ok := g.pct(benchmark)
	if !ok {
		return "recorded, with no threshold to hold it to", math.Abs(change) > 0
	}
	if math.Abs(change) < threshold {
		return "", false
	}
	if !g.decides() {
		return fmt.Sprintf("unmeasured, gate %.1f%%", threshold), true
	}
	if change > 0 {
		return fmt.Sprintf("slower, past the %.1f%% gate", threshold), true
	}
	return fmt.Sprintf("faster, past the %.1f%% gate", threshold), true
}

// renderMissing writes the cells one artifact holds and the other does not.
//
// A cell that stopped being measured is the difference a table of deltas
// cannot show, and it is the one that decides whether two campaigns are
// comparable at all.
func renderMissing(b *strings.Builder, c comparison) {
	b.WriteString("## Cells only one artifact holds\n\n")
	if len(c.OnlyBaseline)+len(c.OnlyCurrent) == 0 {
		b.WriteString("Both artifacts hold the same cells.\n")
		return
	}
	fmt.Fprintf(b, "%d cell(s) are in the baseline and not here, and %d are here and not in the\n",
		len(c.OnlyBaseline), len(c.OnlyCurrent))
	b.WriteString("baseline. A cell in the first list is one this campaign stopped measuring;\n")
	b.WriteString("one in the second is a cell the baseline cannot be compared against.\n\n")
	renderMissingList(b, "In the baseline and not here", c.OnlyBaseline)
	renderMissingList(b, "Here and not in the baseline", c.OnlyCurrent)
}

// missingListed is how many of each list the report names before it counts the
// rest.
//
// A campaign that added a thousand cells would otherwise bury everything above
// it, and the ones a reader needs are the first list, which is short whenever
// anything is wrong.
const missingListed = 50

func renderMissingList(b *strings.Builder, heading string, keys []string) {
	if len(keys) == 0 {
		return
	}
	fmt.Fprintf(b, "### %s\n\n", heading)
	for i, key := range keys {
		if i == missingListed {
			fmt.Fprintf(b, "- and %d more\n", len(keys)-missingListed)
			break
		}
		fmt.Fprintf(b, "- %s: `%s`\n", orNone(cellSuite(key)), cellID(key))
	}
	b.WriteString("\n")
}
