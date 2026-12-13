package main

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/iqhive/iqkvs/dev/bench/summary"
)

// The kinds of table a spec can describe. A spec with no kind is the pivot the
// generator started with, so that every table written before these existed
// goes on rendering.
const (
	kindPivot = ""
	// kindOverhead is one operation, one row per adapter, with the raw client
	// it was measured against beside it.
	kindOverhead = "overhead"
	// kindOverheadHistory is one figure per release, which is the history
	// section 28 asks a released document to carry.
	kindOverheadHistory = "overhead-history"
	// kindMatrix is the capability matrix, which is rendered from descriptors
	// rather than from an artifact and is reached by its own region name.
	kindMatrix = "matrix"
)

// overheadSpec describes a table of what an adapter costs over the client it
// is built on.
//
// It is a shape of its own rather than a pivot because of what the artifact
// holds: an overhead cell runs both arms in one invocation and reports the
// difference beside them, so a row is three measurements of one cell rather
// than one measurement per square. A pivot would have to draw the arms as two
// rows and leave the reader to subtract, which is the arithmetic the cell
// already did under conditions the reader cannot reconstruct.
//
// It also draws from several suites on purpose. Each driver's cells were
// measured by its own suite, and the drivers are the rows, so the footer names
// the suite per row rather than once for the table, which is the collision the
// pivot refuses to guess at.
type overheadSpec struct {
	Kind        string `json:"kind"`
	Title       string `json:"title"`
	Description string `json:"description"`
	// Results is the artifact directory, which for a history is the most
	// recent release and the one whose machine the earlier releases are read
	// from.
	Results string `json:"results"`
	// Filter is applied to every row, and is where the cell of the sweep this
	// table shows is pinned down.
	Filter map[string]string `json:"filter"`
	// Rows are the adapters, in the order they are shown.
	Rows []overheadRowSpec `json:"rows"`
	// Metric and Unit are the figure a history shows, which is one figure per
	// release rather than the six an overhead table shows.
	Metric string `json:"metric"`
	Unit   string `json:"unit"`
}

// overheadRowSpec is one adapter and the client it is measured against.
type overheadRowSpec struct {
	// Label names the adapter as a reader of the document knows it.
	Label string `json:"label"`
	// Raw names the client library the raw arm of this cell is.
	Raw string `json:"raw"`
	// Suite and Benchmark say which cells are this row's, and Filter picks
	// this row out of the sweep the suite ran.
	Suite     string            `json:"suite"`
	Benchmark string            `json:"benchmark"`
	Filter    map[string]string `json:"filter"`
}

// The metrics an overhead cell reports. The names are the summary's, which are
// the benchmark's own metric names with the punctuation replaced.
const (
	metricNs        = "ns_op"
	metricOverNs    = "over_ns_op"
	metricOverAlloc = "over_allocs_op"
	metricOverRT    = "over_rt_op"
	metricOverReq   = "over_req_op"
	// The same two figures under the names a cell gives them when it charged
	// them rather than observed them at the client.
	//
	// A cell whose client can be asked how many times it waited records the
	// first pair; one whose client cannot charges one round trip per portable
	// operation on both arms and records the second, so that a reader of the
	// artefact can tell a measurement from a model. The renderer takes either,
	// because an artefact written before that distinction existed carries only
	// the first, and a column that silently became a dash would read as a cell
	// that produced nothing.
	metricModelOverRT  = "model_over_rt_op"
	metricModelOverReq = "model_over_req_op"
)

// arms is the pair of measurements one overhead cell produced.
type arms struct {
	Adapter summary.Cell
	Raw     summary.Cell
}

// findArms resolves one row to the two arms of a single cell.
//
// It refuses anything but one of each. A row drawn from several cells would be
// a figure the reader could not reproduce, and a row drawn from an adapter arm
// with no raw arm beside it would be a cost with nothing to be a cost over.
func findArms(spec overheadSpec, row overheadRowSpec, sum summary.Summary) (arms, error) {
	var found arms
	var adapters, raws int
	for _, c := range sum.FindSuite(row.Suite, row.Benchmark) {
		if !matches(c, spec.Filter) || !matches(c, row.Filter) {
			continue
		}
		switch c.Param("arm") {
		case "adapter":
			found.Adapter, adapters = c, adapters+1
		case "raw":
			found.Raw, raws = c, raws+1
		}
	}
	if adapters != 1 || raws != 1 {
		return arms{}, fmt.Errorf(
			"the row %q resolves to %d adapter cells and %d raw cells of %s in suite %q, and a row is one of each; "+
				"narrow this table's filter until it is",
			row.Label, adapters, raws, row.Benchmark, row.Suite)
	}
	return found, nil
}

// renderOverhead draws one operation's table.
func renderOverhead(spec overheadSpec) (string, error) {
	if spec.Results == "" {
		return pending("No retained benchmark artifact is configured for this comparison."), nil
	}
	sum, err := loadSummary(spec.Results)
	if err != nil {
		if !os.IsNotExist(err) {
			return "", err
		}
		return pending(fmt.Sprintf(
			"No benchmark artifact exists at %s, so there is nothing to render.", spec.Results)), nil
	}

	var b strings.Builder
	if spec.Description != "" {
		b.WriteString(spec.Description + "\n\n")
	}
	b.WriteString("| Adapter | Raw client | adapter ns/op | raw ns/op | difference | allocs over raw | round trips | requests | suite |\n")
	b.WriteString("|---|---|---:|---:|---:|---:|---:|---:|---|\n")

	for _, row := range spec.Rows {
		pair, ferr := findArms(spec, row, sum)
		if ferr != nil {
			return "", ferr
		}
		fmt.Fprintf(&b, "| %s | `%s` | %s | %s | %s | %s | %s | %s | `%s` |\n",
			row.Label, row.Raw,
			figure(pair.Adapter, metricNs),
			figure(pair.Raw, metricNs),
			figure(pair.Adapter, metricOverNs),
			figure(pair.Adapter, metricOverAlloc),
			eitherFigure(pair.Adapter, metricOverRT, metricModelOverRT),
			eitherFigure(pair.Adapter, metricOverReq, metricModelOverReq),
			pair.Adapter.Suite)
	}

	b.WriteString("\nThe two timed columns are `[measured]` nanoseconds per operation for each arm of one\n")
	b.WriteString("invocation, and the difference is the median of the differences the cell reported\n")
	b.WriteString("between them, which is not the difference of the two medians beside it.\n\n")
	b.WriteString("The round trips and the requests are two of the section 10 seam figures, and how\n")
	b.WriteString("far each is evidence differs by row. A cell asserts that its two arms held one\n")
	b.WriteString("conversation and fails rather than publishing a difference that is two different\n")
	b.WriteString("programs, and it compares the connections always, the bytes where both arms speak\n")
	b.WriteString("one protocol, and the round trips only where both arms learned them from the\n")
	b.WriteString("client. Where a client cannot be asked how many times it waited, the cell charges\n")
	b.WriteString("one round trip per portable operation on both arms, so the column is a model and\n")
	b.WriteString("a zero in it says the cell was driven the same number of times rather than that\n")
	b.WriteString("the adapter held no extra exchange with the server. The request count is never\n")
	b.WriteString("compared: the pipelined cells exist so that the two arms issue the work\n")
	b.WriteString("differently, and the count is how that is reported.\n")
	b.WriteString("\n" + artifactFooter(sum, spec.Results))
	return b.String(), nil
}

// renderOverheadHistory draws one figure per release.
//
// Section 28 asks a released document for a headline and a history, and a
// history of an overhead is the only thing that makes a single figure mean
// anything on a machine whose own calibration says it cannot decide a small
// difference: one release's number is noise with a name, and the same cell
// across releases is a direction.
func renderOverheadHistory(spec overheadSpec) (string, error) {
	if spec.Results == "" {
		return pending("No retained benchmark artifact is configured for this comparison."), nil
	}
	releases, machine, err := releaseDirs(spec.Results)
	if err != nil {
		return "", err
	}
	if len(releases) == 0 {
		return pending(fmt.Sprintf("No release artifact exists under %s.", filepath.Dir(filepath.Dir(spec.Results)))), nil
	}

	var b strings.Builder
	if spec.Description != "" {
		b.WriteString(spec.Description + "\n\n")
	}
	b.WriteString("| Release |")
	for _, row := range spec.Rows {
		b.WriteString(" " + row.Label + " |")
	}
	b.WriteString("\n|---" + strings.Repeat("|---:", len(spec.Rows)) + "|\n")

	measured := 0
	for _, release := range releases {
		dir := filepath.Join(release, machine)
		sum, lerr := loadSummary(dir)
		if lerr != nil && !os.IsNotExist(lerr) {
			return "", lerr
		}
		fmt.Fprintf(&b, "| `%s` |", filepath.Base(release))
		for _, row := range spec.Rows {
			if lerr != nil {
				b.WriteString(" – |")
				continue
			}
			pair, ferr := findArms(spec, row, sum)
			if ferr != nil {
				// A release whose campaign did not run this suite has no cell
				// to show, which is a fact about that release rather than a
				// fault in this table.
				b.WriteString(" – |")
				continue
			}
			b.WriteString(" " + figure(pair.Adapter, spec.Metric) + " |")
			measured++
		}
		b.WriteString("\n")
	}
	if measured == 0 {
		return pending(fmt.Sprintf(
			"No release artifact under %s holds the cells this history shows.", filepath.Dir(filepath.Dir(spec.Results)))), nil
	}

	fmt.Fprintf(&b, "\nAll figures `[measured]` in %s, on `%s`. A dash is a release whose campaign did not\n", spec.Unit, machine)
	b.WriteString("run the suite, which is every release before the drivers existed.\n")
	return b.String(), nil
}

// releaseDirs lists the release artifact directories, oldest first, and the
// machine directory inside them that the table is drawn from.
//
// The machine is taken from the directory the table names rather than chosen
// here, because a history that mixed two machines would be a line drawn
// through two different sets of hardware.
func releaseDirs(results string) (dirs []string, machine string, err error) {
	machine = filepath.Base(results)
	root := filepath.Dir(filepath.Dir(results))
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, "", err
	}
	for _, e := range entries {
		// Only released versions, because a bake-off directory is a run made
		// to decide something and not a release anybody can quote.
		if e.IsDir() && strings.HasPrefix(e.Name(), "v") {
			dirs = append(dirs, filepath.Join(root, e.Name()))
		}
	}
	sort.Strings(dirs)
	return dirs, machine, nil
}

// openSummary opens one artifact directory's summary, and reports a missing
// one with an error [os.IsNotExist] recognises.
//
// Windows gives that same error for a path beneath a regular file, where other
// systems say the parent is not a directory. A file standing where the
// artifact directory belongs is a broken artifact rather than an absent one,
// and the render would otherwise publish that nothing had been measured.
func openSummary(dir string) (*os.File, error) {
	f, err := os.Open(filepath.Join(dir, "summary.json"))
	if os.IsNotExist(err) {
		if info, serr := os.Stat(dir); serr == nil && !info.IsDir() {
			return nil, fmt.Errorf("%s is not a results directory", dir)
		}
	}
	return f, err
}

// loadSummary reads one artifact directory's summary.
func loadSummary(dir string) (summary.Summary, error) {
	f, err := openSummary(dir)
	if err != nil {
		return summary.Summary{}, err
	}
	defer f.Close()
	sum, err := summary.Load(f)
	if err != nil {
		return summary.Summary{}, fmt.Errorf("%s: %w", dir, err)
	}
	return sum, nil
}

// figure renders one metric with its uncertainty, when there is enough of a
// spread to be worth showing.
//
// The spread is worth showing here more often than in a pivot of the memory
// engines, and that is the point: a difference between two arms over a loopback
// carries the noise of both, and a reader who cannot see it would take a figure
// from this machine for a measurement it is not.
// eitherFigure renders whichever of two names a cell carries the figure under.
//
// The pair exists because one artefact may hold both: a cell that observed a
// seam figure records it under the plain name and one that charged it records
// the modelled name, and an artefact written before the distinction carries
// only the plain one. Rendering a dash for the other would say the cell
// produced nothing, which is the opposite of what a modelled figure means.
func eitherFigure(c summary.Cell, observed, modelled string) string {
	if _, ok := c.Metrics[observed]; ok {
		return figure(c, observed)
	}
	return figure(c, modelled)
}

func figure(c summary.Cell, metric string) string {
	v, ok := c.Metrics[metric]
	if !ok {
		return "–"
	}
	out := trimNumber(v)
	if half, ok := c.CI95[metric]; ok && worthShowing(v, half) {
		out += " ±" + trimNumber(half)
	}
	return out
}

// worthShowing reports whether a spread is large enough beside its figure to
// be worth printing.
//
// A figure of zero is the case that matters here and is why this is not the
// ratio alone: a difference of no allocations that swung by a third of one
// between samples is a cell that did not always allocate the same, and a table
// that printed it as a flat zero would hide the one thing a reader of an
// allocation column is looking for.
func worthShowing(v, half float64) bool {
	if half == 0 {
		return false
	}
	if v == 0 {
		return half > 0.005
	}
	return math.Abs(half/v) > 0.01
}

// artifactFooter is what every table drawn from an artifact says about where
// its figures came from.
func artifactFooter(sum summary.Summary, results string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s, %s, %s", sum.Machine.Name, sum.Go.Version, sum.Timestamp)
	if p := provenance(sum); p != "" {
		b.WriteString(", " + p)
	}
	if sum.Machine.Provisional {
		b.WriteString(" — **provisional machine**")
	}
	b.WriteString(".\n")
	if sum.Machine.Caveat != "" {
		fmt.Fprintf(&b, "\n%s\n", sum.Machine.Caveat)
	}
	if sum.Dirty {
		b.WriteString("\nThe working tree was not clean when this ran, so the result cannot be reproduced from the commit named above.\n")
	}
	fmt.Fprintf(&b, "\nRaw output: `%s/raw/`.\n", results)
	return b.String()
}

// loadSpec reads one table's spec and says what kind it is.
func loadSpec(path string) (overheadSpec, []byte, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return overheadSpec{}, nil, err
	}
	var spec overheadSpec
	if uerr := json.Unmarshal(raw, &spec); uerr != nil {
		return overheadSpec{}, nil, fmt.Errorf("%s: %w", path, uerr)
	}
	return spec, raw, nil
}
