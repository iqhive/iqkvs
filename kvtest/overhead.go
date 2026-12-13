package kvtest

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// The files a published overhead benchmark reaches a reader through.
//
// They are named here rather than passed in because the eleventh item is about
// publication, and publication in this repository means one document generated
// from one directory of table definitions. A driver whose figures are somewhere
// else is a driver whose figures nobody found.
const (

	// tableSpecsDir holds one file per generated table, saying what it draws
	// and from which artefact.
	tableSpecsDir = "dev/bench/tables"
	// resultsDir holds one directory per release, each holding one per machine,
	// which is the layout section 28 fixes.
	resultsDir = "dev/bench/results"
	// overheadKind is the kind of table that prices an adapter against the
	// client it is built on, which is the shape item 11 asks for.
	overheadKind = "overhead"
	// differenceColumn is what a published row has to carry beside the two
	// arms for the delta to be documented rather than merely measured.
	differenceColumn = "difference"
)

// OverheadPublication is what a repository publishes about one driver's cost
// over the client it is built on.
//
// It is returned beside the complaints rather than instead of them, because a
// report that says an item passed is worth less than one that says which rows,
// in which document, drawn from which run, made it pass. Every field here is
// something a reader can go and look at.
type OverheadPublication struct {
	// Module is the driver's module directory relative to the repository root,
	// which is the name the published rows carry.
	Module string
	// Document is the file the rows were found rendered in.
	Document string
	// Rows names each published row that prices this driver, as the table it
	// came from followed by the row's label.
	Rows []string
	// Artefacts are the run directories those tables are drawn from.
	Artefacts []string
	// Release is the version of the artefact the rows were measured into, read
	// from the artefact's own path.
	Release string
	// Releasing is the version the compatibility manifest is releasing, or the
	// empty string where the tree has no manifest.
	//
	// It is reported rather than checked against, because the manifest names
	// the version being prepared and a campaign for it can only be run once
	// that version's code is settled. A rule comparing the two therefore fails
	// for the whole of the preparation and can be satisfied at no moment before
	// the campaign, which is not a rule a tree can be held to. This check
	// reports the preparation version separately from the measured revision;
	// it does not certify that the tree is ready for release.
	Releasing string
	// Newest is the most recent campaign present in this tree, which is what
	// the published rows are held to: rows older than a campaign that has run
	// are rows a reader compares against figures nobody measured them beside.
	Newest string
}

// CheckOverheadBenchmark reports what the driver report's eleventh item is missing for
// the driver whose package is dir.
//
// The item asks for a raw-client-versus-adapter benchmark that exists and is
// published, within the section 3 budget or with the delta documented. Three
// of those are facts about this tree and are decided here: a table definition
// naming this driver's module is the benchmark existing, the artefact that
// table draws from is the benchmark having run, and a row rendered inside a
// generated region of the benchmarks document with a difference column beside
// it is the delta being published. The budget half is deliberately not decided,
// and does not have to be: the item is a disjunction and the documented delta
// is the branch this repository takes, because its reference machine is
// provisional and a budget verdict from it would be a claim no measurement
// supports.
//
// The tier decides one further clause. A Tier 1 driver owes the benchmark on
// every release, so the artefact the rows come from has to be the release the
// compatibility manifest names; a benchmark from the release before is a
// benchmark that was owed again and not run. At any other tier the obligation
// is a schedule or nothing at all, and no file here records a schedule, so the
// clause is left to the report's undecided list.
//
// A driver that publishes nothing here fails rather than being passed over. The
// caller decides whether the question applies at all. [DriverReport] leaves the
// item undecided in a tree that has published no results, and asks
// [InOwnModule] first: a driver inside the root module has no third-party
// client to be measured against, so it is owed no such benchmark and this would
// report every one of them as missing.
func CheckOverheadBenchmark(dir string, tier Tier) (OverheadPublication, []string, error) {
	layout, err := moduleLayout(dir)
	if err != nil {
		return OverheadPublication{}, nil, err
	}
	relative, err := filepath.Rel(layout.rootDir, layout.dir)
	if err != nil {
		return OverheadPublication{}, nil, err
	}

	pub := OverheadPublication{
		Module:   filepath.ToSlash(relative),
		Document: benchmarksDocument,
	}
	specs, err := overheadTables(layout.rootDir)
	if err != nil {
		return pub, nil, err
	}
	page, err := os.ReadFile(filepath.Join(layout.rootDir, benchmarksDocument))
	if err != nil {
		return pub, nil, fmt.Errorf("reading %s: %w", benchmarksDocument, err)
	}
	generated := generatedRows(string(page))
	pub.Releasing, err = releasedVersion(layout.rootDir)
	if err != nil {
		return pub, nil, err
	}

	var complaints []string
	seenArtefact := map[string]bool{}
	for _, spec := range specs {
		for _, row := range spec.rows(pub.Module) {
			pub.Rows = append(pub.Rows, spec.name+": "+row.Label)
			if !seenArtefact[spec.Results] {
				seenArtefact[spec.Results] = true
				pub.Artefacts = append(pub.Artefacts, spec.Results)
			}
			complaints = append(complaints, spec.complaints(layout.rootDir, row, generated)...)
		}
	}

	if len(pub.Rows) == 0 {
		return pub, append(complaints,
			"no table in "+tableSpecsDir+" prices "+pub.Module+" against a raw client, so the benchmark item 11 asks for "+
				"either does not exist or is not the kind of table this repository publishes"), nil
	}
	sort.Strings(pub.Rows)
	sort.Strings(pub.Artefacts)
	pub.Release = releaseOf(pub.Artefacts)

	pub.Newest, err = newestCampaign(layout.rootDir)
	if err != nil {
		return pub, nil, err
	}
	if tier == Tier1 && pub.Newest != "" && pub.Release != pub.Newest {
		complaints = append(complaints,
			"the published rows for "+pub.Module+" were measured into "+readableReleases(pub.Artefacts)+
				" and the newest campaign in this tree is "+pub.Newest+
				"; at this tier the benchmark is owed on every release, so the published rows are "+
				"regenerated from the newest campaign rather than left naming an older one")
	}
	sort.Strings(complaints)
	return pub, complaints, nil
}

// overheadUnpublished reports that this tree defines the driver's benchmark and
// has published no results for it, or nothing when there is something to check.
//
// Results can be kept out of a tree on purpose, because a run records the host
// it was measured on. Such a tree has no figures to hold a driver to, and
// failing every driver in it says nothing about any of them.
//
// Every sign of a run has to be absent: a table that names a results
// directory, a row the document renders, or a release directory under
// [resultsDir]. Any one of them alone is a publication that is stale or half
// removed, which the check exists to fail. So is a benchmark that is not
// defined, or that names no client, and so is a file that cannot be read, which
// is left for the check to report.
func overheadUnpublished(dir string) string {
	layout, err := moduleLayout(dir)
	if err != nil {
		return ""
	}
	relative, err := filepath.Rel(layout.rootDir, layout.dir)
	if err != nil {
		return ""
	}
	specs, err := overheadTables(layout.rootDir)
	if err != nil {
		return ""
	}
	page, err := os.ReadFile(filepath.Join(layout.rootDir, benchmarksDocument))
	if err != nil {
		return ""
	}
	if newest, nerr := newestCampaign(layout.rootDir); nerr != nil || newest != "" {
		return ""
	}

	module := filepath.ToSlash(relative)
	generated := generatedRows(string(page))
	defined := false
	for _, spec := range specs {
		for _, row := range spec.rows(module) {
			if spec.Results != "" || row.Raw == "" || rendered(generated, row) {
				return ""
			}
			defined = true
		}
	}
	if !defined {
		return ""
	}
	return "no benchmark results are published in this tree: " + tableSpecsDir + " defines the comparison for " + module +
		" and names no run, " + resultsDir + " holds no release and " + benchmarksDocument +
		" renders no row for it, so there are no figures to check"
}

// rendered reports whether the document has any generated row for a defined
// one.
func rendered(generated []publishedRow, row overheadRow) bool {
	for _, published := range generated {
		if strings.Contains(published.row, row.Label) {
			return true
		}
	}
	return false
}

// Describe renders what was found, for a report to print beside the item.
func (p OverheadPublication) Describe() string {
	if len(p.Rows) == 0 {
		return "nothing published about " + p.Module
	}
	return strings.Join(p.Rows, ", ") + ", rendered in " + p.Document +
		" from " + readableReleases(p.Artefacts)
}

// overheadTable is the part of a generated table's definition that says what it
// prices and what it was drawn from.
//
// Only these fields are read. The renderer owns the rest, and a check that
// parsed the whole definition would fail whenever a column was added to a table
// it is not really about.
type overheadTable struct {
	name    string
	Kind    string        `json:"kind"`
	Results string        `json:"results"`
	Rows    []overheadRow `json:"rows"`
}

// overheadRow is one priced adapter in a table definition.
type overheadRow struct {
	// Label is the name the rendered row carries, which is how a reader and
	// this check find the same row.
	Label string `json:"label"`
	// Raw is the import path of the client the adapter is priced against. A
	// row without one is a row about one program rather than two.
	Raw string `json:"raw"`
}

// rows returns the rows of this table that price the given module.
//
// The module directory is the key because it is the one name both sides
// already have: the check knows which module it is reporting on and the row's
// label names the module a reader would go and read. A driver whose rows stop
// naming its module fails this rather than passing quietly, which is the right
// way round: a row nobody can attribute to a driver is not that driver's
// published benchmark.
func (t overheadTable) rows(module string) []overheadRow {
	var out []overheadRow
	for _, row := range t.Rows {
		if strings.Contains(row.Label, module) {
			out = append(out, row)
		}
	}
	return out
}

// complaints reports what is missing for one row of one table.
func (t overheadTable) complaints(root string, row overheadRow, generated []publishedRow) []string {
	var out []string
	if row.Raw == "" {
		out = append(out, t.name+" prices "+row.Label+" against no named client, so it is not the comparison item 11 asks for")
	}
	switch t.Results {
	case "":
		out = append(out, t.name+" names no results directory, so nothing says which run "+row.Label+" was measured in")
	default:
		if _, err := os.Stat(filepath.Join(root, t.Results, "summary.json")); err != nil {
			out = append(out, t.name+" draws "+row.Label+" from "+t.Results+
				", and that artefact is not in this tree, so the benchmark is defined and its run is not published")
		}
	}

	found := false
	for _, published := range generated {
		if !strings.Contains(published.row, row.Label) {
			continue
		}
		if row.Raw != "" && !strings.Contains(published.row, row.Raw) {
			continue
		}
		found = true
		if !strings.Contains(strings.ToLower(published.header), differenceColumn) {
			out = append(out, benchmarksDocument+" publishes "+row.Label+
				" in a table with no "+differenceColumn+" column, so the delta item 11 asks for is not documented beside the two arms")
		}
		break
	}
	if !found {
		out = append(out, benchmarksDocument+" renders no generated row pricing "+row.Label+
			" against "+row.Raw+", so the benchmark exists and is not published")
	}
	return out
}

// publishedRow is one row of one generated table as the document has it.
//
// The header travels with the row because what makes a row an answer to item 11
// is the column it carries the delta in, and a row on its own is a line of
// numbers nobody can read.
type publishedRow struct {
	header string
	row    string
}

// generatedRows returns every table row inside a generated region of a
// document, with the header of the table it belongs to.
//
// Only rows inside a region count. The item asks for a published benchmark and
// this repository publishes benchmarks by generating them from an artefact, so
// a row somebody typed between the regions would satisfy a check that read the
// whole page and would satisfy nothing else: it is a figure with no run behind
// it, which is the thing section 28 exists to refuse.
func generatedRows(page string) []publishedRow {
	var out []publishedRow
	lines := strings.Split(page, "\n")
	inside, header := false, ""
	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(trimmed, "<!-- benchtable:"):
			inside, header = true, ""
			continue
		case strings.HasPrefix(trimmed, "<!-- /benchtable"):
			inside, header = false, ""
			continue
		}
		if !inside || !strings.HasPrefix(trimmed, "|") {
			continue
		}
		// A header is the row above the separator, and a separator is the row
		// of dashes markdown puts there. Reading the header from the line
		// before rather than from the first row of the region keeps a table
		// that follows prose in the same region readable.
		if i+1 < len(lines) && strings.HasPrefix(strings.TrimSpace(lines[i+1]), "|-") {
			header = trimmed
			continue
		}
		if strings.HasPrefix(trimmed, "|-") {
			continue
		}
		out = append(out, publishedRow{header: header, row: trimmed})
	}
	return out
}

// overheadTables reads every table definition of the overhead kind.
func overheadTables(root string) ([]overheadTable, error) {
	dir := filepath.Join(root, tableSpecsDir)
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("reading %s: %w", tableSpecsDir, err)
	}
	var out []overheadTable
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		//nolint:gosec // the path is a table definition in the directory just listed
		data, rerr := os.ReadFile(filepath.Join(dir, entry.Name()))
		if rerr != nil {
			return nil, fmt.Errorf("reading %s: %w", entry.Name(), rerr)
		}
		var table overheadTable
		if uerr := json.Unmarshal(data, &table); uerr != nil {
			return nil, fmt.Errorf("reading %s: %w", entry.Name(), uerr)
		}
		if table.Kind != overheadKind {
			continue
		}
		table.name = tableSpecsDir + "/" + entry.Name()
		out = append(out, table)
	}
	return out, nil
}

// releasedVersion returns the root version the compatibility manifest is
// releasing, or the empty string where there is no manifest to read.
//
// A tree without one is left alone rather than failed, because the manifest is
// the release apparatus and a driver's own test run is not the place to
// discover that it is missing; the release gate refuses that on its own.
func releasedVersion(root string) (string, error) {
	//nolint:gosec // the path is the manifest beside the workspace file
	data, err := os.ReadFile(filepath.Join(root, "compatibility.json"))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", nil
		}
		return "", fmt.Errorf("reading the compatibility manifest: %w", err)
	}
	var manifest struct {
		Root string `json:"root"`
	}
	if err := json.Unmarshal(data, &manifest); err != nil {
		return "", fmt.Errorf("reading the compatibility manifest: %w", err)
	}
	return manifest.Root, nil
}

// newestCampaign returns the latest release a campaign has been run into, or
// the empty string when none has.
//
// The comparison is on the version's numbers rather than on the directory name,
// so that v0.10.0 is newer than v0.9.1, which a string comparison reads the
// other way round.
func newestCampaign(root string) (string, error) {
	entries, err := os.ReadDir(filepath.Join(root, resultsDir))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", nil
		}
		return "", fmt.Errorf("reading the benchmark results: %w", err)
	}
	newest := ""
	for _, entry := range entries {
		if !entry.IsDir() || !strings.HasPrefix(entry.Name(), "v") {
			continue
		}
		if newest == "" || laterVersion(entry.Name(), newest) {
			newest = entry.Name()
		}
	}
	return newest, nil
}

// laterVersion reports whether a names a later version than b.
//
// A version whose numbers this cannot read sorts before one it can, so a
// directory somebody named by hand cannot make itself the newest campaign.
func laterVersion(a, b string) bool {
	an, aok := versionNumbers(a)
	bn, bok := versionNumbers(b)
	switch {
	case aok != bok:
		return aok
	case !aok:
		return a > b
	}
	for i := range max(len(an), len(bn)) {
		x, y := 0, 0
		if i < len(an) {
			x = an[i]
		}
		if i < len(bn) {
			y = bn[i]
		}
		if x != y {
			return x > y
		}
	}
	return false
}

// versionNumbers splits a version into its numbers, and reports whether every
// part was one.
func versionNumbers(v string) ([]int, bool) {
	parts := strings.Split(strings.TrimPrefix(v, "v"), ".")
	out := make([]int, 0, len(parts))
	for _, part := range parts {
		n, err := strconv.Atoi(part)
		if err != nil {
			return nil, false
		}
		out = append(out, n)
	}
	return out, len(out) > 0
}

// releaseOf returns the release every artefact was measured into, or the empty
// string when they disagree.
//
// Disagreement is reported as no release rather than as the first of them,
// because rows drawn from two campaigns are two measurements and naming one of
// them would let the older half pass on the newer half's date.
func releaseOf(artefacts []string) string {
	release := ""
	for _, artefact := range artefacts {
		found := artefactRelease(artefact)
		switch {
		case found == "":
			return ""
		case release == "":
			release = found
		case release != found:
			return ""
		}
	}
	return release
}

// artefactRelease reads the version out of a results path.
//
// The layout is the one section 28 fixes, a directory per release holding a
// directory per machine, so the element after the results directory is the
// release. Reading it from the path rather than from the artefact keeps this
// check out of the summary format, which the development module owns and the
// root module may not import.
func artefactRelease(path string) string {
	parts := strings.Split(filepath.ToSlash(path), "/")
	for i, part := range parts {
		if part == "results" && i+1 < len(parts) {
			return parts[i+1]
		}
	}
	return ""
}

// readableReleases names the artefacts a set of rows came from.
func readableReleases(artefacts []string) string {
	if len(artefacts) == 0 {
		return "no artefact"
	}
	return strings.Join(artefacts, " and ")
}
