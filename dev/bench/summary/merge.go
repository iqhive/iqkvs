package summary

import (
	"errors"
	"fmt"
	"sort"
	"time"
)

// Run is one execution of one suite into a results directory.
//
// A directory holds a campaign, and a campaign is many suites run one after
// another, so the facts that differ between them belong to the run rather than
// to the directory. Without this record a reader who finds a cell has no way
// to say when it was measured or against what, and a second run into the
// directory has no way to say which cells it replaces.
type Run struct {
	// Suite names the suite that ran, and is what its cells carry.
	Suite string `json:"suite"`
	// Timestamp is when the run finished, in RFC 3339.
	Timestamp string `json:"timestamp"`
	// Commit is the revision this suite measured, and Dirty says whether the
	// working tree had uncommitted changes when it did. They are per run
	// because a suite re-run later is a suite measured against whatever the
	// tree held then.
	Commit string `json:"commit"`
	Dirty  bool   `json:"dirty"`
	// Go records the toolchain this suite was built with, which a suite run
	// on another day need not share.
	Go GoEnv `json:"go"`
	// Cells is how many cells this run contributed.
	Cells int `json:"cells"`
	// Declared is how many cells the suite's registration says it runs, which
	// is what the projection that admitted it to the campaign was computed
	// from. It sits beside the count above so that the two can be read
	// together: they differ whenever a cell skipped, and they differ for a
	// registration that miscounts, and a document that carried only one of
	// them could not tell a reader which had happened. Zero means the run
	// recorded no such number, which is every run written before this field
	// existed.
	Declared int `json:"declared_cells,omitempty"`
	// Skipped is how many of the declared cells refused to run. The manifest
	// records which ones and what each said; this is here so that a reader of
	// the summary alone can see that a suite's table is short of its sweep.
	Skipped int `json:"skipped_cells,omitempty"`
	// Status is [Complete] for a run that finished and [Incomplete] for one
	// that did not.
	//
	// A suite that fails part way through has still measured what it measured,
	// and the runner records those cells rather than discarding them; without
	// this field they would sit in the directory looking exactly like the
	// cells of a suite that finished. Empty means the run recorded no status,
	// which is every run written before this field existed and which a reader
	// takes as complete, because a runner that only recorded finished runs
	// wrote nothing else.
	Status string `json:"status,omitempty"`
}

// The statuses a run can have.
const (
	// Complete is a suite whose run finished, whatever its cells reported.
	Complete = "complete"
	// Incomplete is a suite whose run did not finish: a cell failed, the
	// package did not build, or the ceiling killed it. Its cells are what it
	// managed before it stopped.
	Incomplete = "incomplete"
)

// Merge folds one suite's run into what a results directory already holds.
//
// A campaign writes many suites into one directory one after another, so a
// write that replaced the whole document would leave the suite that happened
// to run last and delete every other. Merging keys the cells on the suite they
// came from: the suite being written replaces its own cells and leaves the
// rest untouched, which is what makes re-running one suite a repair of that
// suite rather than a deletion of the campaign around it.
//
// It refuses rather than guesses. A run from another machine, a run with no
// cells, and an existing document whose cells name no suite that can be
// resolved all end the merge with an error, so that the caller still holds the
// file it was about to replace.
func Merge(existing, incoming Summary) (Summary, error) {
	existing, err := existing.normalise()
	if err != nil {
		return Summary{}, fmt.Errorf("the summary already in the directory cannot be merged into: %w", err)
	}
	incoming, err = incoming.normalise()
	if err != nil {
		return Summary{}, fmt.Errorf("the summary being written cannot be merged: %w", err)
	}
	if len(incoming.Runs) != 1 {
		return Summary{}, fmt.Errorf("summary: a merge takes one suite's run, and this one carries %d", len(incoming.Runs))
	}
	run := incoming.Runs[0]
	if len(incoming.Cells) == 0 {
		return Summary{}, fmt.Errorf("summary: the run of %s carries no cells, and merging it would delete the cells that suite already has", run.Suite)
	}
	if len(existing.Runs) > 0 && existing.Machine.Name != incoming.Machine.Name {
		return Summary{}, fmt.Errorf("summary: the directory holds results from %s and this run is from %s, and one directory holds one machine",
			existing.Machine.Name, incoming.Machine.Name)
	}

	out := Summary{Schema: Schema, Machine: incoming.Machine}
	type suiteResult struct {
		runs  []Run
		cells []Cell
	}
	bySuite := make(map[string]*suiteResult, len(existing.Runs)+1)
	for _, old := range existing.Runs {
		group := bySuite[old.Suite]
		if group == nil {
			group = &suiteResult{}
			bySuite[old.Suite] = group
		}
		group.runs = append(group.runs, old)
	}
	for _, cell := range existing.Cells {
		group := bySuite[cell.Suite]
		group.cells = append(group.cells, cell)
	}
	// A rerun replaces its entire suite, including cells that disappeared.
	bySuite[run.Suite] = &suiteResult{runs: []Run{run}, cells: append([]Cell(nil), incoming.Cells...)}
	names := make([]string, 0, len(bySuite))
	for name := range bySuite {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		group := bySuite[name]
		sort.Slice(group.cells, func(i, j int) bool { return group.cells[i].ID < group.cells[j].ID })
		out.Cells = append(out.Cells, group.cells...)
		out.Runs = append(out.Runs, group.runs...)
	}

	// The run that just finished wins a tie, because it is the one whose
	// toolchain and revision the directory has most recently seen.
	newest := run
	latest, _ := time.Parse(time.RFC3339, newest.Timestamp)
	for _, r := range out.Runs {
		t, err := time.Parse(time.RFC3339, r.Timestamp)
		if err == nil && t.After(latest) {
			newest, latest = r, t
		}
	}
	out.Timestamp = newest.Timestamp
	out.Go = newest.Go
	out.Commit = directoryCommit(out.Runs)
	// One dirty run makes the whole directory unreproducible, because nothing
	// in it says which cells came from the tree that was clean.
	for _, r := range out.Runs {
		if r.Dirty {
			out.Dirty = true
		}
	}
	// The singular name is an answer only while there is one suite to name.
	if len(out.Runs) == 1 {
		out.Suite = out.Runs[0].Suite
	}
	return out, nil
}

// directoryCommit is the revision a whole directory corresponds to.
//
// That is the revision every run shares. When the runs disagree there is no
// such revision and [SeveralRevisions] is what the field says, because the
// most recent one is a value a reader can look up and be wrong about: the
// cells of the suites run before it came from a different tree, and a check
// comparing this field with one commit would accept the directory on the
// strength of whichever suite ran last. The per-run records say which suite
// was measured against what.
func directoryCommit(runs []Run) string {
	if len(runs) == 0 {
		return ""
	}
	for _, r := range runs {
		if r.Commit != runs[0].Commit {
			return SeveralRevisions
		}
	}
	return runs[0].Commit
}

// normalise brings a document into the shape the merge needs, which is every
// cell naming its suite and every suite naming its run.
//
// A summary written before a directory could hold more than one suite names
// its suite once, at the top, and its cells name none. Attributing those cells
// to the suite the document names is what lets a re-run of that suite replace
// them rather than sit beside them, and it is safe because such a document
// held one suite and nothing else.
func (s Summary) normalise() (Summary, error) {
	unattributed := 0
	for _, c := range s.Cells {
		if c.Suite == "" {
			unattributed++
		}
	}
	if unattributed > 0 {
		if s.Suite == "" {
			return Summary{}, fmt.Errorf("summary: %d cell(s) name no suite and the document names none either, so nothing can say which suite a run would replace", unattributed)
		}
		cells := make([]Cell, len(s.Cells))
		copy(cells, s.Cells)
		for i := range cells {
			if cells[i].Suite == "" {
				cells[i].Suite = s.Suite
			}
		}
		s.Cells = cells
	}
	if len(s.Runs) == 0 && s.Suite != "" {
		s.Runs = []Run{{
			Suite:     s.Suite,
			Timestamp: s.Timestamp,
			Commit:    s.Commit,
			Dirty:     s.Dirty,
			Go:        s.Go,
			Cells:     len(s.Cells),
		}}
	}
	// The fields a reader and a release gate take for the whole directory are
	// re-derived from the runs rather than read off the top of the document,
	// because the runs are the records and the top-level field is a summary of
	// them that a build written before this invariant existed computed
	// differently. A document whose field contradicts its own runs is one
	// nobody can say corresponds to a revision, so it says so rather than
	// keeping whichever of the two a reader happened to trust. Dirtiness only
	// ever gains, because a run that measured an unclean tree cannot be made
	// clean by a field above it.
	if len(s.Runs) > 0 {
		derived := directoryCommit(s.Runs)
		if s.Commit != "" && s.Commit != derived {
			derived = SeveralRevisions
		}
		s.Commit = derived
		for _, r := range s.Runs {
			if r.Dirty {
				s.Dirty = true
			}
		}
	}
	// A cell whose suite never ran is a document nobody can read: the reader
	// cannot say when the cell was measured, and a re-run of the suite it
	// names would silently adopt it.
	ran := make(map[string]bool, len(s.Runs))
	for _, r := range s.Runs {
		if r.Suite == "" {
			return Summary{}, errors.New("summary: a run names no suite")
		}
		ran[r.Suite] = true
	}
	for _, c := range s.Cells {
		if !ran[c.Suite] {
			return Summary{}, fmt.Errorf("summary: cell %s names suite %s, which this document does not record a run of", c.ID, c.Suite)
		}
	}
	return s, nil
}

// Suites returns the suites this summary holds, ordered by name. It is what a
// reader checks a directory against to see which suites of a campaign are
// there and which are still to run.
func (s Summary) Suites() []string {
	out := make([]string, 0, len(s.Runs))
	for _, r := range s.Runs {
		out = append(out, r.Suite)
	}
	sort.Strings(out)
	return out
}
