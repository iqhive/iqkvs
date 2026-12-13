// Package summary is the machine-readable form of a benchmark run.
//
// Every table in the documentation is rendered from one of these, and every
// release gate reads one. Nothing reads the raw `go test` output except the
// parser here, so there is one place where a benchmark line is interpreted and
// one place to fix when the format changes.
package summary

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
)

// Schema is the version of this file format. A reader refuses a document
// written under a version it does not know, rather than guessing at fields it
// cannot see: a merge that dropped a field it did not understand would delete
// measurements without saying so.
//
// Version 2 is a directory of a whole campaign: every cell names the suite it
// came from and every suite it holds has a run recorded. Version 1 held one
// suite, named once at the top, and [Load] brings one into the current shape.
const Schema = 2

// firstSchema is the oldest version this build reads, which is the one written
// before a directory could hold more than one suite.
const firstSchema = 1

// SeveralRevisions is what a directory's commit field says when its runs
// measured different revisions.
//
// The field means the revision the whole directory corresponds to, and a
// directory assembled across a rebase corresponds to none: naming one of them
// there, the newest or any other, would invite a reader to look figures up
// against a tree that produced only some of them. This value is not an object
// name and cannot become one, so a check that compares the field with the
// commit it expects fails on such a directory instead of passing on whichever
// suite happened to run last.
const SeveralRevisions = "(several)"

// Summary is what one results directory holds: the cells of every suite that
// has been run into it, on one machine.
type Summary struct {
	// Schema is the format version.
	Schema int `json:"schema"`
	// Suite names the suite, while there is only one to name. A directory a
	// campaign has run into holds many, and this is then empty and Runs is the
	// answer, because naming one of them here would be naming whichever wrote
	// last.
	Suite string `json:"suite"`
	// Machine names the machine, and says whether its results may be relied on.
	// A directory holds one machine's results, so this is the directory's.
	Machine Machine `json:"machine"`
	// Commit is the revision the whole directory corresponds to, which exists
	// only while every run shares one and is [SeveralRevisions] when they do
	// not, and Dirty says whether any run measured a working tree with
	// uncommitted changes. A dirty result cannot be reproduced, so the release
	// gate refuses one. Runs holds each suite's own revision, which is where a
	// reader looks when the runs disagree.
	Commit string `json:"commit"`
	Dirty  bool   `json:"dirty"`
	// Go records the toolchain and the settings that change generated code, as
	// the most recent run found them.
	Go GoEnv `json:"go"`
	// Timestamp is when the most recent run finished, in RFC 3339.
	Timestamp string `json:"timestamp"`
	// Runs records every suite this directory holds, which is what says
	// whether a campaign is complete and stops a directory of three suites
	// reading as a directory of all of them.
	Runs []Run `json:"runs"`
	// Cells are the measurements, ordered by suite and then by identifier.
	Cells []Cell `json:"cells"`
}

// Machine identifies where a result came from.
type Machine struct {
	Name string `json:"name"`
	// Provisional marks a machine whose results may not freeze a default or
	// support a public claim.
	Provisional bool `json:"provisional"`
	// Caveat says why, in words a reader of a table can act on.
	Caveat string `json:"caveat,omitempty"`
}

// GoEnv records the toolchain.
type GoEnv struct {
	Version    string `json:"version"`
	GOARCH     string `json:"goarch"`
	ArchLevel  string `json:"arch_level,omitempty"`
	GOMAXPROCS int    `json:"gomaxprocs"`
	Tags       string `json:"tags,omitempty"`
}

// Cell is one measurement.
type Cell struct {
	// Suite names the suite this cell was measured by. It is what makes a
	// second run into a directory a merge rather than a replacement, and it is
	// also what tells two cells apart when two suites measure one benchmark
	// under different build tags and so under one identifier.
	Suite string `json:"suite"`
	// ID is the full sub-benchmark path, without the trailing processor count.
	ID string `json:"id"`
	// Benchmark is the top-level function the cell belongs to.
	Benchmark string `json:"benchmark"`
	// Params are the key=value segments of the cell's name, parsed out so that
	// a table can pivot on them without re-parsing the identifier.
	Params map[string]string `json:"params"`
	// Iterations is how many times the body ran, summed over the samples.
	Iterations int `json:"n"`
	// Samples is how many times the cell was repeated. One sample is a number
	// with no spread, which is why the suites run five.
	Samples int `json:"samples"`
	// Metrics are the measurements, keyed by unit. Each is the median of the
	// samples: a median rather than a mean because one slow sample from a
	// scheduler hiccup should not move the reported figure.
	Metrics map[string]float64 `json:"metrics"`
	// CI95 is the half-width of the 95 per cent confidence interval of the
	// mean, per metric. It is what says whether a difference between two runs
	// means anything.
	CI95 map[string]float64 `json:"ci95,omitempty"`
}

// Param returns one parameter, or the empty string.
func (c Cell) Param(name string) string { return c.Params[name] }

// Marshal renders the summary as indented JSON with a trailing newline, so
// that a diff of two runs is readable.
func (s Summary) Marshal() ([]byte, error) {
	b, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(b, '\n'), nil
}

// Load reads a summary and brings an older one into the current shape.
//
// A build reads its own version of the format and the versions before it, and
// refuses anything newer. Reading forwards is what lets the tables and the
// release gate keep reading the artifacts already recorded; refusing to read
// backwards is what stops a build from merging into a document whose fields it
// would drop.
//
// The fields that describe the whole directory are re-derived from Runs here
// rather than believed, so that a document written by a build which computed
// them another way is read under the rule this build states, and a document
// whose own field contradicts its records is read as corresponding to no
// revision.
func Load(r io.Reader) (Summary, error) {
	var s Summary
	if err := json.NewDecoder(r).Decode(&s); err != nil {
		return Summary{}, err
	}
	if s.Schema < firstSchema || s.Schema > Schema {
		return Summary{}, fmt.Errorf("summary: schema %d, this build reads %d to %d", s.Schema, firstSchema, Schema)
	}
	s.Schema = Schema
	return s.normalise()
}

// Parse reads `go test -bench` output into cells.
//
// A benchmark line looks like this:
//
//	BenchmarkX/engine=a/ratio=10:1-64   1000   123.4 ns/op   0 B/op   0 allocs/op
//
// The trailing "-64" is GOMAXPROCS, which is recorded once for the run rather
// than repeated in every identifier: a cell that changed only because the
// machine has a different number of processors would otherwise look like a new
// cell and benchstat would refuse to pair them.
func Parse(r io.Reader) ([]Cell, error) {
	var cells []Cell
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)

	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "Benchmark") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 4 || len(fields)%2 != 0 {
			// A name and an iteration count followed by value/unit pairs. Any
			// other shape is a header, a failure, or output from something
			// else, and guessing at it would invent measurements.
			continue
		}
		n, err := strconv.Atoi(fields[1])
		if err != nil {
			continue
		}

		id, procs := splitProcs(fields[0])
		cell := Cell{
			ID:         id,
			Benchmark:  topLevel(id),
			Params:     parseParams(id),
			Iterations: n,
			Metrics:    map[string]float64{},
		}
		if procs > 0 {
			cell.Params["gomaxprocs"] = strconv.Itoa(procs)
		}
		for i := 2; i+1 < len(fields); i += 2 {
			v, err := strconv.ParseFloat(fields[i], 64)
			if err != nil {
				continue
			}
			cell.Metrics[normaliseUnit(fields[i+1])] = v
		}
		cells = append(cells, cell)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	sort.Slice(cells, func(i, j int) bool { return cells[i].ID < cells[j].ID })
	return cells, nil
}

// splitProcs removes the trailing processor count from a benchmark name.
func splitProcs(name string) (string, int) {
	before, after, ok := strings.CutLast(name, "-")
	if !ok {
		return name, 0
	}
	n, err := strconv.Atoi(after)
	if err != nil {
		return name, 0
	}
	return before, n
}

// topLevel returns the benchmark function's name.
func topLevel(id string) string {
	head, _, _ := strings.Cut(id, "/")
	return head
}

// parseParams pulls the key=value segments out of a cell's name.
func parseParams(id string) map[string]string {
	out := map[string]string{}
	for _, seg := range strings.Split(id, "/")[1:] {
		if k, v, ok := strings.Cut(seg, "="); ok {
			out[k] = v
		}
	}
	return out
}

// normaliseUnit turns a unit into a key that is safe in JSON and stable across
// toolchain versions.
func normaliseUnit(unit string) string {
	switch unit {
	case "ns/op":
		return "ns_op"
	case "B/op":
		return "b_op"
	case "allocs/op":
		return "allocs_op"
	}
	unit = strings.ReplaceAll(unit, "/", "_")
	return strings.ReplaceAll(unit, "-", "_")
}

// Aggregate collapses repeated samples of one cell into a single entry.
//
// A suite runs each cell five times. Reporting five entries with one
// identifier would make a table render whichever came last, and would throw
// away the only information that says whether a difference is real.
func Aggregate(cells []Cell) []Cell {
	order := []string{}
	groups := map[string][]Cell{}
	for _, c := range cells {
		if _, seen := groups[c.ID]; !seen {
			order = append(order, c.ID)
		}
		groups[c.ID] = append(groups[c.ID], c)
	}

	out := make([]Cell, 0, len(order))
	for _, id := range order {
		g := groups[id]
		merged := Cell{
			Suite:     g[0].Suite,
			ID:        g[0].ID,
			Benchmark: g[0].Benchmark,
			Params:    g[0].Params,
			Samples:   len(g),
			Metrics:   map[string]float64{},
			CI95:      map[string]float64{},
		}
		units := map[string]bool{}
		for _, c := range g {
			merged.Iterations += c.Iterations
			for unit := range c.Metrics {
				units[unit] = true
			}
		}
		for unit := range units {
			values := make([]float64, 0, len(g))
			for _, c := range g {
				if v, ok := c.Metrics[unit]; ok {
					values = append(values, v)
				}
			}
			merged.Metrics[unit] = median(values)
			if half := ci95(values); half > 0 {
				merged.CI95[unit] = half
			}
		}
		if len(merged.CI95) == 0 {
			merged.CI95 = nil
		}
		out = append(out, merged)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// median returns the middle value, which is what the tables report.
func median(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	s := append([]float64(nil), values...)
	sort.Float64s(s)
	mid := len(s) / 2
	if len(s)%2 == 1 {
		return s[mid]
	}
	return (s[mid-1] + s[mid]) / 2
}

// ci95 returns the half-width of the 95 per cent confidence interval of the
// mean, using the normal approximation.
//
// With five samples that approximation is optimistic, and the number is
// therefore a floor on the uncertainty rather than a full account of it. It is
// still worth having: a difference smaller than this is not a difference.
func ci95(values []float64) float64 {
	n := float64(len(values))
	if n < 2 {
		return 0
	}
	mean := 0.0
	for _, v := range values {
		mean += v
	}
	mean /= n

	variance := 0.0
	for _, v := range values {
		d := v - mean
		variance += d * d
	}
	variance /= n - 1

	return 1.96 * math.Sqrt(variance/n)
}

// Find returns the cells belonging to one benchmark function, across every
// suite the summary holds.
//
// A directory that holds two suites measuring one benchmark under different
// build tags holds two cells for each of that benchmark's identifiers, and
// both are returned here. A caller that wants one of them says which suite it
// means with [Summary.FindSuite]; a caller that pivots these into a table
// without doing so is pivoting a comparison into a single figure, which is why
// the table generator refuses a place two of these cells both claim rather
// than rendering whichever came last.
func (s Summary) Find(benchmark string) []Cell {
	var out []Cell
	for _, c := range s.Cells {
		if c.Benchmark == benchmark {
			out = append(out, c)
		}
	}
	return out
}

// FindSuite returns the cells belonging to one benchmark function as one suite
// measured them.
func (s Summary) FindSuite(suite, benchmark string) []Cell {
	var out []Cell
	for _, c := range s.Cells {
		if c.Suite == suite && c.Benchmark == benchmark {
			out = append(out, c)
		}
	}
	return out
}

// Outcome is a cell go test named and did not measure.
//
// A skipped or failed sub-benchmark prints no result line. Recording an
// explicit outcome keeps the absence and its reason visible in an artifact.
//
// The reason is the cell's own words, taken from what it printed beside the
// skip. A cell that would name a credential in that message has to redact it
// where the message is written, which is where every other rule about a
// credential in a log applies too; nothing here can tell one string from
// another.
type Outcome struct {
	// Suite names the suite, as a cell does, so that a directory holding many
	// can say which of them a skip belongs to.
	Suite string `json:"suite,omitempty"`
	// ID is the sub-benchmark path, written the way a cell's is, so that the
	// two can be counted together.
	ID string `json:"id"`
	// Kind is [Skipped] or [Failed].
	Kind string `json:"kind"`
	// Reason is what the cell printed before it stopped.
	Reason string `json:"reason,omitempty"`
}

// The kinds of outcome a cell can have without producing a measurement.
const (
	// Skipped is a cell that refused to run, which is a decision the cell
	// made and usually a fact about the backend it was pointed at.
	Skipped = "skip"
	// Failed is a cell that ran and did not finish, which is a defect in the
	// cell or in what it was measuring.
	Failed = "fail"
)

// reasonLimit bounds how much of a cell's own message is carried into the
// manifest, in runes.
//
// The whole of it is in the raw output either way. What this document is for
// is telling a reader that a cell was skipped and roughly why without opening
// the raw file, and a refusal that quotes a page of a server's command
// documentation would push everything else in the manifest off the screen.
const reasonLimit = 500

// ParseOutcomes reads the cells `go test -bench -v` named and did not measure.
//
// It needs the chatty output: without -v the toolchain prints nothing at all
// for a skipped sub-benchmark, neither its name nor its reason, which is why
// the runner passes -v and why a campaign run before it did leaves no trace of
// any skip anywhere.
//
// A parent whose children are all skipped is reported skipped too, and is
// dropped here: it is not a cell, and counting it would make the number of
// cells accounted for depend on how deeply a suite nests its names.
func ParseOutcomes(r io.Reader) ([]Outcome, error) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)

	var out []Outcome
	// measured maps each name the toolchain printed to the line it first
	// appeared on, and at holds the line each outcome's marker was on, so
	// that leaves can tell a parent from a cell whose name another extends.
	measured := map[string]int{}
	var at []int
	n := 0
	var said []string
	// What a cell printed reaches the reader on either side of the marker: the
	// chatty output prints the message and then the marker, and the quiet one
	// prints the marker and then the message. Both forms are in this
	// repository's own artifacts, so both are read, and the message is
	// attached to the cell it belongs to either way.
	last := -1
	for sc.Scan() {
		line := sc.Text()
		n++
		trimmed := strings.TrimLeft(line, " \t")
		kind := ""
		switch {
		case strings.HasPrefix(trimmed, "--- SKIP: "):
			kind = Skipped
		case strings.HasPrefix(trimmed, "--- FAIL: "):
			kind = Failed
		case line != trimmed && trimmed != "":
			if last >= 0 {
				out[last].Reason = join(out[last].Reason, withoutSource(trimmed))
				continue
			}
			said = append(said, trimmed)
			continue
		default:
			// Under -v the toolchain prints a cell's name before it runs it
			// and again with the result, so both forms are collected: a
			// parent is recognised by one of its children appearing here, and
			// a child that skipped has only the bare form.
			if fields := strings.Fields(line); len(fields) > 0 && strings.HasPrefix(line, "Benchmark") {
				id, _ := splitProcs(fields[0])
				if _, seen := measured[id]; !seen {
					measured[id] = n
				}
			}
			said, last = nil, -1
			continue
		}
		name := strings.TrimSpace(trimmed[len("--- SKIP: "):])
		// A parenthesised duration follows the name on a subtest and not on a
		// sub-benchmark, and dropping it costs nothing where there is none.
		if i := strings.IndexByte(name, ' '); i > 0 {
			name = name[:i]
		}
		id, _ := splitProcs(name)
		out = append(out, Outcome{ID: id, Kind: kind, Reason: reason(said)})
		at = append(at, n)
		said, last = nil, len(out)-1
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return leaves(out, at, measured), nil
}

// reason renders what a cell printed before it stopped.
//
// The toolchain prefixes the first line with the file and line the message
// came from, which is where a reader of the raw output looks and is noise in a
// document that names the cell already.
func reason(said []string) string {
	if len(said) == 0 {
		return ""
	}
	lines := make([]string, 0, len(said))
	for _, line := range said {
		lines = append(lines, withoutSource(line))
	}
	return join("", strings.Join(lines, " "))
}

// join adds a line to what a cell has said already, holding the whole to the
// limit.
func join(have, add string) string {
	switch {
	case add == "":
		return have
	case have != "":
		have += " " + add
	default:
		have = add
	}
	if r := []rune(have); len(r) > reasonLimit {
		return string(r[:reasonLimit]) + "..."
	}
	return have
}

// withoutSource removes the file and line the toolchain writes in front of a
// message.
//
// It is done on every line rather than the first because a cell that prints
// twice before it stops has two of them, and the second sits in the middle of
// the sentence a reader of the manifest is given. Where a reader wants the
// file and the line, the raw output is where they are.
func withoutSource(line string) string {
	before, rest, ok := strings.Cut(line, ".go:")
	if !ok || strings.ContainsAny(before, " \t") {
		return line
	}
	digits, message, found := strings.Cut(rest, ": ")
	if !found || digits == "" {
		return line
	}
	for _, r := range digits {
		if r < '0' || r > '9' {
			return line
		}
	}
	return message
}

// leaves drops the outcomes that are parents of other cells.
//
// A parent is reported after its children, so an outcome is a parent when a
// name that extends it, a child's outcome or a child's name, came before its
// own marker. A cell can also be named by a prefix of other cells' names, as
// the shape suite's miss cells are, the full-hit cell's name ending where its
// siblings' go on with the hit rate; such a cell that skips itself is reported
// before those names appear, and is a cell like any other.
func leaves(all []Outcome, at []int, measured map[string]int) []Outcome {
	parent := func(i int) bool {
		id := all[i].ID
		for j, o := range all {
			if j != i && at[j] < at[i] && strings.HasPrefix(o.ID, id+"/") {
				return true
			}
		}
		for m, line := range measured {
			if line < at[i] && strings.HasPrefix(m, id+"/") {
				return true
			}
		}
		return false
	}
	out := make([]Outcome, 0, len(all))
	for i, o := range all {
		if !parent(i) {
			out = append(out, o)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
