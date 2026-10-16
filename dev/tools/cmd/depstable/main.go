// Command depstable renders the competitor table from dev/bench/competitors.lock
// and verifies that the pinned versions still match what the development module
// actually requires.
//
// A published comparison that names a competitor without naming its version is
// not reproducible, and a version that has drifted from what was measured is
// worse than no number at all (the design).
//
// Usage:
//
//	go run ./dev/tools/cmd/depstable            # print the comparison to standard output
//	go run ./dev/tools/cmd/depstable --check    # fail on drift
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
)

const lockPath = "dev/bench/competitors.lock"

type lockFile struct {
	Schema        int    `json:"schema"`
	Verified      string `json:"verified"`
	Note          string `json:"note"`
	SemanticsNote string `json:"semantics_note"`
	// Competitors are the libraries of the in-process comparison: each is
	// either driven by an adapter or says why nothing drives it.
	Competitors []competitor `json:"competitors"`
	// RawClients are the libraries the drivers are built on: the network
	// clients section 27 names, and the embedded stores. They are a list
	// of their own rather than a standing inside the list above, because they
	// are a different population measured by different machinery: a raw client
	// is the arm a driver's adapter is compared with in a driver suite, it can
	// never be a row in a ranking of in-process tables, and the question the
	// list above answers of every entry, which adapter drives it, has no
	// answer here that is not a category error.
	RawClients []competitor `json:"raw_clients"`
}

// lockSchema is the version of the lock file this program reads.
//
// It is refused rather than guessed at. A renderer that read a newer file by
// ignoring the fields it did not know would publish a table missing whatever
// the new field said, and the field most likely to be added to this file is
// one that changes what a row means.
const lockSchema = 3

type semantics struct {
	ReadSideSharedWrites *bool `json:"read_side_shared_writes"`
	AllocOnGet           *bool `json:"alloc_on_get"`
	CopyOnRead           *bool `json:"copy_on_read"`
	GCPointersPerEntry   *int  `json:"gc_pointers_per_entry"`
}

type competitor struct {
	Name     string `json:"name"`
	Module   string `json:"module"`
	Version  string `json:"version"`
	Released string `json:"released"`
	Class    string `json:"class"`
	Note     string `json:"note"`
	// Adapter names the engine in dev/bench/engines that drives this library.
	// Empty means nothing measures it, and Excluded then says why.
	Adapter string `json:"adapter"`
	// Excluded is why a library the design names is not measured. It is
	// required of every entry that nothing measures, because an entry with
	// neither a measurement nor a reason is one nobody has decided about, and a
	// reader cannot tell that from an oversight.
	//
	// It is why nothing measures a library, and it is never set where
	// something does. A row
	// carrying both would be rendered under a heading saying it is not measured
	// with a sentence saying where it is, which is what this file said of four
	// raw clients until the renderer learned to read the field below.
	Excluded string `json:"excluded"`
	// MeasuredBy names the driver suite a raw client is the arm of, written so
	// that a reader can follow it to a run. It belongs to a raw client and to
	// nothing else: an in-process library that something measures names the
	// adapter that drives it instead.
	MeasuredBy string `json:"measured_by"`
	// Structure is the shape of the thing, in a phrase. It is the first column
	// a reader needs, because every other column is only interpretable once
	// they know what they are looking at.
	Structure string `json:"structure"`
	// Derivation says where the pointer count came from, rendered as a
	// footnote. A structural figure nobody can retrace is an assertion.
	Derivation string     `json:"derivation"`
	Semantics  *semantics `json:"semantics"`
}

// measured reports whether an adapter drives this library.
func (c competitor) measured() bool { return c.Adapter != "" }

// measuredElsewhere reports whether a driver suite measures this library,
// which is the standing a raw client has.
func (c competitor) measuredElsewhere() bool { return c.MeasuredBy != "" }

func main() {
	var check bool
	flag.BoolVar(&check, "check", false,
		"validate the pinned versions without printing the comparison")
	flag.Parse()

	b, err := os.ReadFile(lockPath)
	if err != nil {
		fatal(err)
	}
	var lock lockFile
	if uerr := json.Unmarshal(b, &lock); uerr != nil {
		fatal(fmt.Errorf("%s: %w", lockPath, uerr))
	}

	if lock.Schema != lockSchema {
		fatal(fmt.Errorf("%s is schema %d and this program reads schema %d; "+
			"a table rendered from a file this program does not understand would be missing whatever the difference is",
			lockPath, lock.Schema, lockSchema))
	}

	if undecided := checkDecided(lock); len(undecided) > 0 {
		for _, u := range undecided {
			fmt.Fprintln(os.Stderr, u)
		}
		fatal(fmt.Errorf("%d entr(ies) in %s do not say what their standing is; "+
			"an in-process competitor names the adapter that drives it or says under 'excluded' why nothing does, "+
			"and a raw client names under 'measured_by' the driver suite it is an arm of or says under 'excluded' why nothing measures it",
			len(undecided), lockPath))
	}

	graph, gerr := readGraph(devModuleDir)
	if gerr != nil {
		fatal(fmt.Errorf("cannot read the development module's graph, so no pinned version can be compared with it: %w", gerr))
	}

	if drift := checkVersions(lock, graph.selected); len(drift) > 0 {
		for _, d := range drift {
			fmt.Fprintln(os.Stderr, d)
		}
		fmt.Fprintf(os.Stderr, `
depstable: %d competitor version(s) differ between %s and dev/go.mod.

The lock file records what was measured. If the development module was upgraded
deliberately, update the lock file and re-run the affected suites: a published
comparison against a version nobody measured is not a comparison.
`, len(drift), lockPath)
		os.Exit(1)
	}

	if !check {
		if _, err := os.Stdout.Write(render(lock)); err != nil {
			fatal(err)
		}
	}
}

// standings divides everything the lock file pins into the three the document
// renders, keeping each list in the order the file gives it.
//
// It is one function because the three tables and the summary line have to
// agree about which row is in which, and a second copy of the rule is how a
// library came to be counted as unmeasured in one place and measured in
// another.
func standings(lock lockFile) (measured, elsewhere, named []competitor) {
	for _, c := range lock.Competitors {
		if c.measured() {
			measured = append(measured, c)
			continue
		}
		named = append(named, c)
	}
	for _, c := range lock.RawClients {
		if c.measuredElsewhere() {
			elsewhere = append(elsewhere, c)
			continue
		}
		named = append(named, c)
	}
	return measured, elsewhere, named
}

// everything is every entry the lock file pins, whichever list it is in, for
// the checks that are about the pin rather than about the standing.
func everything(lock lockFile) []competitor {
	out := make([]competitor, 0, len(lock.Competitors)+len(lock.RawClients))
	out = append(out, lock.Competitors...)
	return append(out, lock.RawClients...)
}

// checkDecided returns the entries whose standing the file does not state, and
// the ones that state two standings at once.
//
// A missing standing is a failure rather than a blank cell because the two look
// identical in a rendered table and mean opposite things: one is a library
// somebody decided not to measure, the other is a library somebody forgot. The
// first campaign's table had eighteen blanks and no way to tell which were
// which.
//
// Two standings at once is a failure for the same reason the other way up. A
// row that says both where it is measured and why nothing measures it is
// rendered under one of those headings with the other in its own column, and
// the four raw clients were published that way: under a heading saying nothing
// in this repository runs them, in a column headed with why nothing does, each
// naming the suite that runs it. Whichever half a reader believes, the document
// told them the other.
func checkDecided(lock lockFile) []string {
	var out []string
	for _, c := range lock.Competitors {
		switch {
		case c.measured() && c.Excluded != "":
			out = append(out, fmt.Sprintf(
				"  %s (%s): names the %s adapter and also says why nothing measures it", c.Name, c.Module, c.Adapter))
		case c.measuredElsewhere():
			out = append(out, fmt.Sprintf(
				"  %s (%s): is an in-process competitor and names a driver suite; a raw client belongs under 'raw_clients'", c.Name, c.Module))
		case !c.measured() && c.Excluded == "":
			out = append(out, fmt.Sprintf(
				"  %s (%s): no adapter and no reason for having none", c.Name, c.Module))
		}
	}
	for _, c := range lock.RawClients {
		switch {
		case c.Adapter != "":
			out = append(out, fmt.Sprintf(
				"  %s (%s): is a raw client and names an in-process adapter", c.Name, c.Module))
		case c.measuredElsewhere() && c.Excluded != "":
			out = append(out, fmt.Sprintf(
				"  %s (%s): names a suite that measures it and also says why nothing measures it", c.Name, c.Module))
		case !c.measuredElsewhere() && c.Excluded == "":
			out = append(out, fmt.Sprintf(
				"  %s (%s): names no suite that measures it and no reason for having none", c.Name, c.Module))
		}
	}
	return out
}

// checkVersions compares each pinned version with the version the development
// module's graph selects, when it has one. A competitor that is not wired up
// is not in the graph and so cannot have drifted.
func checkVersions(lock lockFile, required map[string]string) []string {
	var drift []string
	for _, c := range everything(lock) {
		if c.Module == "std" {
			continue
		}
		have, ok := required[c.Module]
		if ok && have != c.Version {
			drift = append(drift, fmt.Sprintf(
				"  %s: lock file says %s, dev/go.mod resolves %s", c.Module, c.Version, have))
		}
	}
	sort.Strings(drift)
	return drift
}

func render(lock lockFile) []byte {
	var b strings.Builder
	b.WriteString("<!-- Generated by dev/tools/cmd/depstable from dev/bench/competitors.lock. Do not edit. -->\n\n")
	b.WriteString("# Competitors\n\n")
	b.WriteString("These are the libraries the design names, at exactly the\n")
	b.WriteString("versions that were measured. The suites publish every result, including the\n")
	b.WriteString("ones iqkvs loses.\n\n")
	b.WriteString("Comparisons are only fair between implementations doing the same work, so the\n")
	b.WriteString("table records what each thing is and the three properties that decide the\n")
	b.WriteString("rest: whether a read writes to shared memory, which bounds how it scales\n")
	b.WriteString("however fast one read is; whether a read allocates; and whether a read hands\n")
	b.WriteString("back a copy or a reference into the store. A store that copies on read is not\n")
	b.WriteString("doing the same work as one that does not, and the difference belongs beside\n")
	b.WriteString("the numbers rather than inside them.\n\n")
	b.WriteString("Caches that may discard an entry nobody deleted are ranked apart from maps\n")
	b.WriteString("that may not. A cache's throughput is a function of the capacity it is given,\n")
	b.WriteString("so it can be made to beat any map by being given a capacity too small to be\n")
	b.WriteString("useful, and the suites give every cache here more capacity than the cell\n")
	b.WriteString("writes so that what is measured is the table rather than the policy.\n\n")
	fmt.Fprintf(&b, "Versions verified on %s.\n\n", lock.Verified)

	measured, elsewhere, named := standings(lock)

	b.WriteString("## Measured\n\n")
	b.WriteString("Each of these has an adapter in `dev/bench/engines/competitors.go`, named in\n")
	b.WriteString("the last column, which a suite drives through the same interface as every\n")
	b.WriteString("iqkvs engine. The adapter's `Notes` say what makes its numbers incomparable\n")
	b.WriteString("with another's, and the tables render them beside its rows.\n\n")
	renderClasses(&b, measured)

	b.WriteString("## Measured by a driver suite\n\n")
	b.WriteString("These are the libraries the drivers are built on, and none of them is a row in\n")
	b.WriteString("the tables above. Most are network clients, and a benchmark against a server\n")
	b.WriteString("over a socket measures the socket, the round trip and the server, none of which\n")
	b.WriteString("is a property of an in-process table. The embedded stores among them are in the\n")
	b.WriteString("process and keep their data on disk, which is not what those tables rank either.\n")
	b.WriteString("Each is measured all the same, as the raw arm a driver's adapter is compared\n")
	b.WriteString("with inside one interleaved run, which is what the last column names. Their\n")
	b.WriteString("versions are pinned here because those comparisons are published.\n\n")
	renderMeasuredElsewhere(&b, elsewhere)

	b.WriteString("## Named by the design and not measured\n\n")
	b.WriteString("Nothing in this repository runs these. A library is here because it is\n")
	b.WriteString("unmaintained, because it is not comparable with an in-process table, or\n")
	b.WriteString("because another library covers the same design with a more recent release.\n")
	b.WriteString("The reason is beside each one, so that a reader can disagree with the\n")
	b.WriteString("judgement rather than wonder whether anybody made one.\n\n")
	renderNamed(&b, named)

	renderDerivations(&b, measured)

	if lock.SemanticsNote != "" {
		b.WriteString("## What the columns mean\n\n")
		b.WriteString(wrap(lock.SemanticsNote, 78))
		b.WriteString("\n")
	}

	b.WriteString("\n## Unknown entries\n\n")
	b.WriteString("A dash means nobody has recorded that property yet, or that it was left\n")
	b.WriteString("unrecorded deliberately; where the second is the case, the footnote above\n")
	b.WriteString("says so. It is not a claim that the property is absent.\n")
	return []byte(b.String())
}

// renderClasses writes one table per design class, ordered by class and then
// by name, so that the libraries a reader may rank against each other sit
// together.
func renderClasses(b *strings.Builder, list []competitor) {
	byClass := map[string][]competitor{}
	for _, c := range list {
		byClass[c.Class] = append(byClass[c.Class], c)
	}
	classes := make([]string, 0, len(byClass))
	for c := range byClass {
		classes = append(classes, c)
	}
	sort.Strings(classes)

	for _, class := range classes {
		fmt.Fprintf(b, "### %s\n\n", title(class))
		b.WriteString("| Library | Structure | Module | Version | Released | Read writes shared memory | Allocates on read | Copies on read | Pointers per entry | Engine |\n")
		b.WriteString("|---|---|---|---|---|---|---|---|---|---|\n")
		rows := byClass[class]
		sort.Slice(rows, func(i, j int) bool { return rows[i].Name < rows[j].Name })
		for _, c := range rows {
			fmt.Fprintf(b, "| %s | %s | %s | %s | %s | %s | %s | %s | %s | `%s` |\n",
				label(c), dash(c.Structure), moduleCell(c), c.Version, dash(c.Released),
				tri(field(c, func(s semantics) *bool { return s.ReadSideSharedWrites })),
				tri(field(c, func(s semantics) *bool { return s.AllocOnGet })),
				tri(field(c, func(s semantics) *bool { return s.CopyOnRead })),
				num(c), c.Adapter)
		}
		b.WriteString("\n")
	}
}

// renderNamed writes the libraries nothing measures, with the reason.
//
// It is one table rather than one per class because a reader is not choosing
// between them; they are reading why a library they expected to see is absent.
func renderNamed(b *strings.Builder, list []competitor) {
	rows := make([]competitor, len(list))
	copy(rows, list)
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Class != rows[j].Class {
			return rows[i].Class < rows[j].Class
		}
		return rows[i].Name < rows[j].Name
	})
	b.WriteString("| Library | Kind | Module | Version | Released | Why it is not measured |\n")
	b.WriteString("|---|---|---|---|---|---|\n")
	for _, c := range rows {
		fmt.Fprintf(b, "| %s | %s | %s | %s | %s | %s |\n",
			label(c), title(c.Class), moduleCell(c), c.Version, dash(c.Released), c.Excluded)
	}
	b.WriteString("\n")
}

// renderMeasuredElsewhere writes the network clients a driver suite measures,
// with the suite beside each.
//
// It carries none of the semantics columns, and that is the point rather than
// an omission: whether a read allocates or hands back a copy is a property of
// an in-process table, and the answer for a client that reads a socket is the
// client's buffer rather than anything a reader could rank. What a reader of
// this table wants is the version and where to find the measurement.
func renderMeasuredElsewhere(b *strings.Builder, list []competitor) {
	rows := make([]competitor, len(list))
	copy(rows, list)
	sort.Slice(rows, func(i, j int) bool { return rows[i].Name < rows[j].Name })
	b.WriteString("| Library | Kind | Module | Version | Released | Where it is measured |\n")
	b.WriteString("|---|---|---|---|---|---|\n")
	for _, c := range rows {
		fmt.Fprintf(b, "| %s | %s | %s | %s | %s | %s |\n",
			label(c), title(c.Class), moduleCell(c), c.Version, dash(c.Released), c.MeasuredBy)
	}
	b.WriteString("\n")
}

// renderDerivations writes where each pointer count came from.
//
// A structural figure a reader cannot retrace is an assertion, and this column
// is the one most likely to be wrong: it is counted by reading somebody else's
// source, and the source moves.
func renderDerivations(b *strings.Builder, list []competitor) {
	rows := make([]competitor, 0, len(list))
	for _, c := range list {
		if c.Derivation != "" {
			rows = append(rows, c)
		}
	}
	if len(rows) == 0 {
		return
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].Name < rows[j].Name })
	b.WriteString("## Where the pointer counts come from\n\n")
	for _, c := range rows {
		fmt.Fprintf(b, "- **%s** (%s): %s\n", c.Name, num(c), c.Derivation)
	}
	b.WriteString("\n")
}

// label renders a library's name with its standing note, when it has one.
func label(c competitor) string {
	if c.Note != "" {
		return c.Name + " (" + c.Note + ")"
	}
	return c.Name
}

// moduleCell renders the module path, or says so where the thing is in the
// standard library and has no module path at all.
func moduleCell(c competitor) string {
	if c.Module == "std" {
		return "standard library"
	}
	return "`" + c.Module + "`"
}

// title renders a class identifier as a heading.
//
// The acronyms are spelled out rather than capitalised by rule, because the
// rule that would produce "GC-free cache" from "gc-free-cache" also has to
// know that the hyphen inside the acronym's compound stays and the one
// separating the words does not. There are two of them, and a table of two is
// shorter and more obviously right than the rule.
func title(class string) string {
	switch class {
	case "gc-free-cache":
		return "GC-free cache"
	case "ttl-map":
		return "TTL map"
	}
	words := strings.Split(strings.ReplaceAll(class, "-", " "), " ")
	if len(words) > 0 && words[0] != "" {
		words[0] = strings.ToUpper(words[0][:1]) + words[0][1:]
	}
	return strings.Join(words, " ")
}

func field(c competitor, get func(semantics) *bool) *bool {
	if c.Semantics == nil {
		return nil
	}
	return get(*c.Semantics)
}

func tri(b *bool) string {
	switch {
	case b == nil:
		return "—"
	case *b:
		return "yes"
	default:
		return "no"
	}
}

func num(c competitor) string {
	if c.Semantics == nil || c.Semantics.GCPointersPerEntry == nil {
		return "—"
	}
	return strconv.Itoa(*c.Semantics.GCPointersPerEntry)
}

// dash renders an empty cell as the same dash every unknown uses, so that a
// reader does not have to tell a blank from a missing one.
func dash(s string) string {
	if s == "" {
		return "—"
	}
	return s
}

// wrap breaks a paragraph at a column, so that the generated document is as
// readable in a diff as it is rendered. A regenerated file whose lines are
// each a paragraph produces a diff nobody reads.
func wrap(s string, width int) string {
	var b strings.Builder
	col := 0
	for i, word := range strings.Fields(s) {
		switch {
		case i == 0:
			b.WriteString(word)
			col = len(word)
		case col+1+len(word) > width:
			b.WriteString("\n")
			b.WriteString(word)
			col = len(word)
		default:
			b.WriteString(" ")
			b.WriteString(word)
			col += 1 + len(word)
		}
	}
	b.WriteString("\n")
	return b.String()
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "depstable:", err)
	os.Exit(2)
}
