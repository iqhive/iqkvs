// Command benchtables renders documentation tables from their definitions.
//
// The capability matrix opens stores that can run locally. Remote columns need
// separately captured descriptors; a render cannot establish their freshness.
// The committed matrix currently uses stores that can be opened locally.
// A remote capture must retain its source revision, dirty status, client
// identity and backend image so its column can be reviewed.
//
// Usage:
//
//	go run ./dev/tools/cmd/benchtables --check
//	go run ./dev/tools/cmd/benchtables --matrix
//	go run ./dev/tools/cmd/benchtables --capture
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/iqhive/iqkvs/dev/bench/summary"
	"github.com/iqhive/iqkvs/dev/tools/markers"
)

// scanned lists where generated regions may appear.
var scanned = []string{"README.md", "docs"}

const machinesDir = "dev/bench/machines"

func main() {
	var check, capturing, matrixOnly bool
	flag.BoolVar(&check, "check", false, "fail if a generated table is out of date instead of rewriting it")
	flag.BoolVar(&capturing, "capture", false, "open each remote driver against the running integration stack and write its descriptor down")
	only := flag.String("only", "", "with -capture, the comma-separated column keys to capture, leaving every other snapshot as it is")
	flag.BoolVar(&matrixOnly, "matrix", false, "render only the capability matrix, leaving every other region as it is")
	flag.Parse()

	if capturing {
		var keys []string
		if *only != "" {
			keys = strings.Split(*only, ",")
		}
		if err := capture(keys); err != nil {
			fatal(err)
		}
		return
	}

	// the conformance criteria names this flag as what generates the matrix, so it exists
	// and does only that. The ordinary run generates it too, along with
	// everything else, which is what `make generate` and `make generate-check`
	// call and is why the flag is a convenience rather than a second path.
	renderer := render
	if matrixOnly {
		renderer = renderMatrixOnly
	}

	files, err := markers.Scan(".", scanned)
	if err != nil {
		fatal(err)
	}
	if len(files) == 0 {
		fmt.Println("benchtables: no generated regions found")
		return
	}

	regions, changed := 0, 0
	for _, f := range files {
		regions += len(f.Regions)
		want, rerr := f.Render(renderer)
		if rerr != nil {
			fatal(rerr)
		}
		if bytes.Equal(want, f.Original()) {
			continue
		}
		changed++
		if check {
			fmt.Fprintf(os.Stderr, "benchtables: %s is out of date\n", f.Path)
			continue
		}
		if werr := os.WriteFile(f.Path, want, 0o644); werr != nil {
			fatal(werr)
		}
		fmt.Printf("benchtables: rewrote %s\n", f.Path)
	}

	if check && changed > 0 {
		fmt.Fprintf(os.Stderr, "\n%d file(s) are out of date; run 'go run ./dev/tools/cmd/benchtables'\n", changed)
		os.Exit(1)
	}
	if !check {
		fmt.Printf("benchtables: %d region(s) in %d file(s)\n", regions, len(files))
	}
}

// renderMatrixOnly leaves every region but the matrix exactly as the file has
// it, so that a person regenerating the matrix on a machine with the stack up
// does not also rewrite a table from an artifact they have not looked at.
func renderMatrixOnly(r markers.Region) (string, error) {
	if r.Suite+":"+r.Cell != matrixRegion {
		return r.Body, nil
	}
	return render(r)
}

// matrixRegion is where the capability matrix is written.
const matrixRegion = "matrix:capabilities"

func render(r markers.Region) (string, error) {
	switch r.Suite + ":" + r.Cell {
	case "machines:profiles":
		return renderMachines()
	case matrixRegion:
		return renderMatrix()
	default:
		return renderResults(r)
	}
}

// pending is the body used wherever the artifact a table needs does not exist.
// It is deterministic, so an absent artifact is a stable state rather than a
// source of drift, and it says plainly that there is nothing to show.
func pending(reason string) string {
	return "_" + reason + "_\n\nPerformance figures require a retained benchmark run and raw output before publication."
}

// tableSpec describes one generated table.
//
// The spec is committed and the numbers are not: a table is a view of an
// artifact, so changing what is shown is a change to this file and changing
// the numbers requires a new benchmark run.
type tableSpec struct {
	Title       string `json:"title"`
	Description string `json:"description"`
	Results     string `json:"results"`
	// Suite names the benchmark suite whose cells this table shows, and is
	// needed once the directory holds more than one suite that measures the
	// benchmark. Two suites built under opposite tags measure one function
	// under one identifier, so without this the table would be drawn from
	// whichever of them the artifact happened to list last. It may be left out
	// while only one suite in the directory measures the benchmark, which is
	// checked rather than assumed.
	Suite     string            `json:"suite"`
	Benchmark string            `json:"benchmark"`
	Row       string            `json:"row"`
	Column    string            `json:"column"`
	Metric    string            `json:"metric"`
	Unit      string            `json:"unit"`
	Label     string            `json:"label"`
	Filter    map[string]string `json:"filter"`
}

const tablesDir = "dev/bench/tables"

func renderResults(r markers.Region) (string, error) {
	specPath := filepath.Join(tablesDir, r.Suite+"."+r.Cell+".json")
	kind, raw, err := loadSpec(specPath)
	if err != nil {
		if os.IsNotExist(err) {
			return pending(fmt.Sprintf(
				"No table is defined for suite %q, cell %q; add %s.", r.Suite, r.Cell, specPath)), nil
		}
		return "", err
	}
	switch kind.Kind {
	case kindOverhead:
		return renderOverhead(kind)
	case kindOverheadHistory:
		return renderOverheadHistory(kind)
	case kindPivot:
	default:
		return "", fmt.Errorf("%s: this table is of kind %q, which nothing here renders", specPath, kind.Kind)
	}

	var spec tableSpec
	if err := json.Unmarshal(raw, &spec); err != nil {
		return "", fmt.Errorf("%s: %w", specPath, err)
	}

	if spec.Results == "" {
		return pending(fmt.Sprintf(
			"No retained benchmark artifact is configured for suite %q, cell %q.",
			r.Suite, r.Cell)), nil
	}

	f, err := os.Open(filepath.Join(spec.Results, "summary.json"))
	if err != nil {
		if !os.IsNotExist(err) {
			return "", err
		}
		return pending(fmt.Sprintf(
			"No benchmark artifact exists at %s, so there is nothing to render for suite %q, cell %q.",
			spec.Results, r.Suite, r.Cell)), nil
	}
	defer f.Close()

	sum, err := summary.Load(f)
	if err != nil {
		return "", fmt.Errorf("%s: %w", spec.Results, err)
	}
	return renderPivot(spec, sum)
}

// renderPivot lays the cells out as a table of one parameter against another.
//
// A results directory holds every suite a campaign ran into it, and two suites
// may measure one benchmark: the same function built under opposite build
// tags, or two name patterns that overlap. Their cells then carry one
// identifier, so which suite a figure came from is settled twice here, once
// for the author and once for the reader. For the author, the spec names the
// suite it means and a place in the table that two cells both claim ends the
// render, because taking the last one would publish one suite's figure under
// the other's name. For the reader, the footer names the suite the figures
// were measured by, so that two tables drawn from one directory are told apart
// on the page rather than only in the spec that is not printed beside them.
//
// The two are not the same check, and the table is what the reader has: cells
// a filter or a missing parameter keeps out of the table never reach the
// collision, so a table can be drawn from two suites without any place being
// claimed twice. What holds there is the footer's, which is why the render
// ends when the cells it has laid out came from more than one suite.
func renderPivot(spec tableSpec, sum summary.Summary) (string, error) {
	var rows, cols []string
	seenRow, seenCol := map[string]bool{}, map[string]bool{}
	values := map[string]summary.Cell{}
	var drawnFrom []string
	seenSuite := map[string]bool{}

	cells := sum.Find(spec.Benchmark)
	if spec.Suite != "" {
		if held := sum.Suites(); !slices.Contains(held, spec.Suite) {
			return "", fmt.Errorf(
				"this table names suite %q and the artifact at %s holds no run of it, so there is nothing of that suite to draw; "+
					"it holds %s",
				spec.Suite, spec.Results, readable(held))
		}
		cells = sum.FindSuite(spec.Suite, spec.Benchmark)
	}
	for _, c := range cells {
		if !matches(c, spec.Filter) {
			continue
		}
		row, col := c.Param(spec.Row), c.Param(spec.Column)
		if row == "" || col == "" {
			continue
		}
		if !seenRow[row] {
			seenRow[row] = true
			rows = append(rows, row)
		}
		if !seenCol[col] {
			seenCol[col] = true
			cols = append(cols, col)
		}
		if held, taken := values[row+"\x00"+col]; taken {
			return "", contested(spec, held, c, row, col)
		}
		values[row+"\x00"+col] = c
		if !seenSuite[c.Suite] {
			seenSuite[c.Suite] = true
			drawnFrom = append(drawnFrom, c.Suite)
		}
	}
	if len(rows) == 0 {
		return pending(fmt.Sprintf(
			"The artifact at %s holds no cells of %s matching this table's filter.",
			spec.Results, spec.Benchmark)), nil
	}
	if len(drawnFrom) > 1 {
		sort.Strings(drawnFrom)
		return "", fmt.Errorf(
			"this table's cells were measured by %d suites (%s) and its footer can name only the suite the figures came from, so a reader would be given one name for two measurements; "+
				"name the one this table means in the spec's \"suite\" field",
			len(drawnFrom), readable(drawnFrom))
	}
	// Every cell a summary is loaded from names its suite, so an unnamed one
	// here is a summary that did not come through [summary.Load]. The footer
	// is the reader's only account of where a figure came from, and a blank in
	// it would read as a table nobody had to answer for.
	if drawnFrom[0] == "" {
		return "", fmt.Errorf(
			"the cells of %s in the artifact at %s name no suite, so the table's footer cannot say what measured these figures",
			spec.Benchmark, spec.Results)
	}
	sort.Strings(cols)
	sortRows(rows)

	var b strings.Builder
	if spec.Description != "" {
		b.WriteString(spec.Description + "\n\n")
	}
	fmt.Fprintf(&b, "| %s | %s |\n", spec.Row, strings.Join(cols, " | "))
	b.WriteString("|---" + strings.Repeat("|---:", len(cols)) + "|\n")

	for _, row := range rows {
		fmt.Fprintf(&b, "| `%s`", row)
		for _, col := range cols {
			c, ok := values[row+"\x00"+col]
			if !ok {
				b.WriteString(" | –")
				continue
			}
			fmt.Fprintf(&b, " | %s", formatMetric(c, spec))
		}
		b.WriteString(" |\n")
	}

	fmt.Fprintf(&b, "\nAll figures `[%s]` in %s, from suite `%s`. ", spec.Label, spec.Unit, drawnFrom[0])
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
	fmt.Fprintf(&b, "\nRaw output: `%s/raw/`.\n", spec.Results)
	return b.String(), nil
}

// contested reports two cells claiming one place in a table.
//
// Which suite a figure came from is not something a reader can recover from a
// rendered table, and neither is the fact that a second figure was dropped, so
// a spec that does not pin one cell down is a fault in the spec rather than
// something to settle by order. The advice differs because the two causes do:
// two suites need the table to say which it means, while one suite with two
// cells in a place has a row and a column that do not identify a measurement.
func contested(spec tableSpec, held, found summary.Cell, row, col string) error {
	where := fmt.Sprintf("%s at %s=%s, %s=%s", spec.Benchmark, spec.Row, row, spec.Column, col)
	if held.Suite != found.Suite {
		return fmt.Errorf(
			"%s was measured by suite %q and by suite %q, and a table showing one of them would put one suite's figure under the other's name; "+
				"name the one this table means in the spec's \"suite\" field",
			where, held.Suite, found.Suite)
	}
	return fmt.Errorf(
		"%s matches both %s and %s in suite %q, so this table's row and column do not identify a measurement; "+
			"add to the spec's filter until they do",
		where, held.ID, found.ID, held.Suite)
}

// readable renders a list of names for a message a person has to act on. An
// empty list is named as such, because a directory with no runs in it is a
// different fault from a directory with the wrong ones.
func readable(names []string) string {
	if len(names) == 0 {
		return "no suites at all"
	}
	return strings.Join(names, ", ")
}

// formatMetric renders one measurement with its uncertainty, when there is
// enough of a spread to be worth showing.
func formatMetric(c summary.Cell, spec tableSpec) string {
	v, ok := c.Metrics[spec.Metric]
	if !ok {
		return "–"
	}
	out := trimNumber(v)
	if half, ok := c.CI95[spec.Metric]; ok && v != 0 && half/v > 0.01 {
		out += " ±" + trimNumber(half)
	}
	return out
}

// trimNumber renders a figure at a precision that suits its size.
//
// The size is its distance from zero and not its value, because a difference
// between two arms can be negative: an adapter that measured faster than the
// client it wraps is a thing this machine produces, and rendering it to two
// decimal places would dress noise up as precision.
func trimNumber(v float64) string {
	switch magnitude := math.Abs(v); {
	case v == 0:
		return "0"
	case magnitude < 10:
		return strconv.FormatFloat(v, 'f', 2, 64)
	case magnitude < 1000:
		return strconv.FormatFloat(v, 'f', 1, 64)
	default:
		return strconv.FormatFloat(v, 'f', 0, 64)
	}
}

func matches(c summary.Cell, filter map[string]string) bool {
	for k, want := range filter {
		if c.Param(k) != want {
			return false
		}
	}
	return true
}

// sortRows orders row labels numerically where they are numbers or ratios, so
// that 1e6:1 comes before 10:1 rather than after it.
func sortRows(rows []string) {
	sort.Slice(rows, func(i, j int) bool {
		a, aok := rowValue(rows[i])
		b, bok := rowValue(rows[j])
		if aok && bok && a != b {
			return a > b
		}
		if aok != bok {
			return aok
		}
		return rows[i] < rows[j]
	})
}

// rowValue reads a row label as a number, understanding both "1e6:1" and
// "1024".
func rowValue(label string) (float64, bool) {
	head, _, _ := strings.Cut(label, ":")
	if mantissa, exp, ok := strings.Cut(head, "e"); ok {
		m, err1 := strconv.ParseFloat(mantissa, 64)
		e, err2 := strconv.Atoi(exp)
		if err1 != nil || err2 != nil {
			return 0, false
		}
		return m * math.Pow(10, float64(e)), true
	}
	v, err := strconv.ParseFloat(head, 64)
	return v, err == nil
}

// provenance is what a table's footer says its figures correspond to.
//
// A directory whose suites were measured at different revisions corresponds to
// none, and its summary says so rather than letting a reader take every figure
// for one revision's.
func provenance(sum summary.Summary) string {
	if sum.Commit == summary.SeveralRevisions {
		return "measured across several revisions, which the artifact's manifest lists"
	}
	return ""
}

// machineProfile mirrors the fields of dev/bench/machine.Profile that the table
// shows. It is declared here rather than imported so that the generator keeps
// working if the capture package grows fields the table does not display.
type machineProfile struct {
	Name        string `json:"name"`
	Role        string `json:"role"`
	Provisional bool   `json:"provisional"`
	Status      string `json:"status"`
	Caveat      string `json:"caveat"`
	CPU         struct {
		Model         string `json:"model"`
		PhysicalCores int    `json:"physical_cores"`
		Threads       int    `json:"threads"`
		SMT           bool   `json:"smt"`
	} `json:"cpu"`
	NUMA struct {
		Nodes int `json:"nodes"`
	} `json:"numa"`
	Memory struct {
		Bytes int64 `json:"bytes"`
	} `json:"memory"`
	Kernel   string `json:"kernel"`
	Governor string `json:"governor"`
	Go       struct {
		Version   string `json:"version"`
		GOARCH    string `json:"goarch"`
		ArchLevel string `json:"arch_level"`
	} `json:"go"`
}

func renderMachines() (string, error) {
	entries, err := os.ReadDir(machinesDir)
	if err != nil {
		return pending("No machine profiles have been captured."), nil
	}

	var profiles []machineProfile
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		b, rerr := os.ReadFile(filepath.Join(machinesDir, e.Name()))
		if rerr != nil {
			return "", rerr
		}
		var p machineProfile
		if uerr := json.Unmarshal(b, &p); uerr != nil {
			return "", fmt.Errorf("%s: %w", e.Name(), uerr)
		}
		profiles = append(profiles, p)
	}
	if len(profiles) == 0 {
		return pending("No machine profiles have been captured."), nil
	}
	sort.Slice(profiles, func(i, j int) bool { return profiles[i].Name < profiles[j].Name })

	var b strings.Builder
	b.WriteString("| Machine | Role | Processor | Cores | Memory | Kernel | Governor | Authoritative |\n")
	b.WriteString("|---|---|---|---|---|---|---|---|\n")
	for _, p := range profiles {
		authoritative := "yes"
		switch {
		case p.Status != "":
			authoritative = "no (" + p.Status + ")"
		default:
			if p.Provisional {
				authoritative = "no (provisional)"
			}
		}
		fmt.Fprintf(&b, "| `%s` | %s | %s | %s | %s | %s | %s | %s |\n",
			p.Name, dash(p.Role), dash(p.CPU.Model), cores(p), memorySize(p.Memory.Bytes),
			dash(p.Kernel), dash(p.Governor), authoritative)
	}

	var caveats []string
	for _, p := range profiles {
		if p.Caveat != "" {
			caveats = append(caveats, fmt.Sprintf("- `%s`: %s", p.Name, p.Caveat))
		}
	}
	if len(caveats) > 0 {
		b.WriteString("\n")
		b.WriteString(strings.Join(caveats, "\n"))
		b.WriteString("\n")
	}
	return b.String(), nil
}

func cores(p machineProfile) string {
	switch {
	case p.CPU.PhysicalCores == 0:
		return "—"
	case p.CPU.SMT:
		return fmt.Sprintf("%d physical, %d threads", p.CPU.PhysicalCores, p.CPU.Threads)
	default:
		return fmt.Sprintf("%d physical", p.CPU.PhysicalCores)
	}
}

func memorySize(bytes int64) string {
	if bytes == 0 {
		return "—"
	}
	return fmt.Sprintf("%d GiB", bytes/(1<<30))
}

func dash(s string) string {
	if strings.TrimSpace(s) == "" {
		return "—"
	}
	return s
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "benchtables:", err)
	os.Exit(2)
}
