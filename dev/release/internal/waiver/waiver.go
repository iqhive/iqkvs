// Package waiver matches driver overhead exceptions to investigations and measured cells.
package waiver

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
)

// Register is the committed list of waivers, read from dev/release/waivers.json.
type Register struct {
	// Schema is the file's version, so a reader can refuse a shape it does not
	// know rather than silently ignoring fields.
	Schema int `json:"schema"`
	// Note says what the file is for, in the file, because it is read by people
	// who arrived at it from a release note rather than from this package.
	Note string `json:"note"`
	// Waivers are the waivers themselves, in the order they are rendered.
	Waivers []Waiver `json:"waivers"`
}

// Waiver is one admission that a named set of cells is beyond the budget, with
// everything section 39 asks to accompany it.
type Waiver struct {
	// ID names the waiver in a message about it.
	ID string `json:"id"`
	// Title is the heading a reader of the release meets.
	Title string `json:"title"`
	// Record is the decision that investigated it, such as the Redis client choice.
	Record string `json:"record"`
	// Investigation is where that investigation is written down.
	Investigation string `json:"investigation"`
	// Reason is what the investigation concluded, in words and without figures,
	// because the figures belong to the artefact.
	Reason string `json:"reason"`
	// Issue is the tracking issue section 39 requires. It is empty while none
	// has been filed, which is a fact the release states rather than hides.
	Issue string `json:"issue"`
	// Cells selects the cells this waiver is about. A cell matches when it
	// matches any one selector.
	Cells []Selector `json:"cells"`
}

// Selector picks cells out of an artefact by their benchmark and parameters.
type Selector struct {
	// Benchmark is the benchmark function name, matched exactly when set.
	Benchmark string `json:"benchmark"`
	// Params are parameter values every matched cell must carry.
	Params map[string]string `json:"params"`
}

// Overrun is one group of cells in an artefact that are beyond the allocation
// target their own run priced them against.
type Overrun struct {
	// Machine is the machine directory the cells were measured in.
	Machine string
	// Benchmark is the benchmark function they belong to.
	Benchmark string
	// Driver, Topology, Op, Keys and Val are the parameters that separate one
	// group from another; a group's cells differ only in how many callers drove
	// them, and agree on what they cost.
	Driver, Topology, Op, Keys, Val string
	// Cells is how many cells of the artefact the group holds.
	Cells int
	// Added is the allocations per operation the adapter arm added over the raw
	// arm, rounded to whole allocations because an allocation is counted and
	// the fraction is the average over the iterations.
	Added float64
	// Target is the allowance the run itself priced the cell against, recovered
	// from the two figures the cell carries rather than restated here.
	Target float64
}

// SingleKey reports whether this group is on the single-key path, which is the
// path section 3's sentence is about.
func (o Overrun) SingleKey() bool { return o.Keys == "1" }

// Cell renders the group as the cell name a reader can search the artefact for.
func (o Overrun) Cell() string {
	parts := []string{o.Benchmark}
	for _, p := range [][2]string{
		{"driver", o.Driver},
		{"topology", o.Topology},
		{"op", o.Op},
		{"keys", o.Keys},
		{"val", o.Val},
	} {
		if p[1] != "" {
			parts = append(parts, p[0]+"="+p[1])
		}
	}
	return strings.Join(parts, "/")
}

const registerPath = "dev/release/waivers.json"

// Read validates a working copy, including each investigation it cites.
func Read(root string) (Register, error) {
	dir, err := os.OpenRoot(root)
	if err != nil {
		return Register{}, err
	}
	defer dir.Close()
	return readRegister(dir.ReadFile)
}

// ReadAt uses the release tree so an untracked register or investigation cannot
// authorize an exception.
func ReadAt(root, revision string) (Register, error) {
	if revision == "" {
		revision = "HEAD"
	}
	commit, err := exec.Command("git", "-C", root, "rev-parse", "--verify", "--end-of-options", revision+"^{commit}").Output()
	if err != nil {
		return Register{}, fmt.Errorf("resolve waiver revision %q: %w", revision, err)
	}
	return readRegister(func(path string) ([]byte, error) {
		entry, err := exec.Command("git", "-C", root, "--literal-pathspecs", "ls-tree", "-z", strings.TrimSpace(string(commit)), "--", path).Output()
		if err != nil {
			return nil, fmt.Errorf("inspect release tree: %w", err)
		}
		header, _, _ := bytes.Cut(entry, []byte{'\t'})
		fields := bytes.Fields(header)
		if len(fields) != 3 || string(fields[1]) != "blob" || (string(fields[0]) != "100644" && string(fields[0]) != "100755") {
			return nil, fmt.Errorf("%s is not a regular file in the release tree", path)
		}
		return exec.Command("git", "-C", root, "cat-file", "blob", string(fields[2])).Output()
	})
}

func readRegister(readFile func(string) ([]byte, error)) (Register, error) {
	var reg Register
	b, err := readFile(registerPath)
	if err != nil {
		return reg, err
	}
	if err := json.Unmarshal(b, &reg); err != nil {
		return reg, fmt.Errorf("reading %s: %w", registerPath, err)
	}
	if reg.Schema != 1 || reg.Waivers == nil {
		return reg, fmt.Errorf("%s requires schema 1 and a waivers array", registerPath)
	}
	for _, w := range reg.Waivers {
		if !filepath.IsLocal(w.Investigation) || filepath.ToSlash(filepath.Clean(w.Investigation)) != w.Investigation {
			return reg, fmt.Errorf("waiver %q requires a repository-relative investigation path", w.ID)
		}
		body, err := readFile(w.Investigation)
		if err != nil {
			return reg, fmt.Errorf("waiver %q investigation: %w", w.ID, err)
		}
		if len(bytes.TrimSpace(body)) == 0 {
			return reg, fmt.Errorf("waiver %q has an empty investigation", w.ID)
		}
	}
	return reg, nil
}

// Matches reports whether a cell of an artefact is one this waiver is about.
func (w Waiver) Matches(o Overrun) bool {
	for _, s := range w.Cells {
		if s.matches(o) {
			return true
		}
	}
	return false
}

func (s Selector) matches(o Overrun) bool {
	if s.Benchmark != "" && s.Benchmark != o.Benchmark {
		return false
	}
	for name, want := range s.Params {
		got, ok := map[string]string{
			"driver": o.Driver, "topology": o.Topology, "op": o.Op,
			"keys": o.Keys, "val": o.Val,
		}[name]
		if !ok || got != want {
			return false
		}
	}
	return true
}

// cell is the part of a summary's cell this package reads.
type cell struct {
	ID        string             `json:"id"`
	Benchmark string             `json:"benchmark"`
	Params    map[string]string  `json:"params"`
	Metrics   map[string]float64 `json:"metrics"`
}

// Overruns reads a release's artefact and returns every group of cells that is
// beyond the allocation allowance the run priced it against.
//
// The allowance is recovered from the cell rather than written here: a cell
// that compares against the budget carries both what the adapter added and what
// that is against the allowance, and the difference between the two is the
// allowance the run used. A copy of the number in this file would go on being
// right about a run nobody is publishing any more.
//
// Both figures are rounded to whole allocations before they are judged. An
// allocation is counted, so the fraction a cell carries is the average over its
// iterations, and a cell one thousandth of an allocation above the allowance is
// a cell at the allowance.
func Overruns(root, version string) ([]Overrun, error) {
	dir := filepath.Join(root, "dev", "bench", "results", version)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var out []Overrun
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		machine, merr := machineOverruns(filepath.Join(dir, e.Name()), e.Name())
		if merr != nil {
			return nil, merr
		}
		out = append(out, machine...)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].sortKey() < out[j].sortKey() })
	return out, nil
}

func (o Overrun) sortKey() string {
	return strings.Join([]string{o.Machine, o.Benchmark, o.Driver, o.Topology, o.Op, o.Keys, o.Val}, "\x00")
}

func machineOverruns(dir, machine string) ([]Overrun, error) {
	b, err := os.ReadFile(filepath.Join(dir, "summary.json"))
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var sum struct {
		Cells []cell `json:"cells"`
	}
	if err := json.Unmarshal(b, &sum); err != nil {
		return nil, fmt.Errorf("reading %s: %w", filepath.ToSlash(filepath.Join(dir, "summary.json")), err)
	}

	grouped := map[string]*Overrun{}
	for _, c := range sum.Cells {
		added, ok := c.Metrics["over_allocs_op"]
		if !ok {
			continue
		}
		against, ok := c.Metrics["budget_allocs_op"]
		if !ok {
			continue
		}
		if math.Round(against) < 1 {
			continue
		}
		o := Overrun{
			Machine:   machine,
			Benchmark: c.Benchmark,
			Driver:    c.Params["driver"],
			Topology:  c.Params["topology"],
			Op:        c.Params["op"],
			Keys:      c.Params["keys"],
			Val:       c.Params["val"],
			Added:     math.Round(added),
			Target:    math.Round(added - against),
		}
		key := o.sortKey()
		if seen, ok := grouped[key]; ok {
			seen.Cells++
			seen.Added = math.Max(seen.Added, o.Added)
			continue
		}
		o.Cells = 1
		grouped[key] = &o
	}

	out := make([]Overrun, 0, len(grouped))
	for _, o := range grouped {
		out = append(out, *o)
	}
	return out, nil
}

// Coverage is what the register and an artefact make of each other.
type Coverage struct {
	// Covered holds, per waiver id, the groups that waiver is about.
	Covered map[string][]Overrun
	// Uncovered are single-key groups beyond the target that no waiver admits,
	// which is a driver published beyond the budget with nothing said about it.
	Uncovered []Overrun
	// Stale are waivers that are about nothing in this artefact, which is a
	// claim in the release notes with no measurement behind it.
	Stale []Waiver
	// MultiKey are groups beyond the same column on a path section 3's
	// sentence does not name, reported rather than waived.
	MultiKey []Overrun
}

// Compare matches a register against an artefact's overruns.
func Compare(reg Register, overruns []Overrun) Coverage {
	cov := Coverage{Covered: map[string][]Overrun{}}
	hit := map[string]bool{}
	for _, o := range overruns {
		if !o.SingleKey() {
			cov.MultiKey = append(cov.MultiKey, o)
			continue
		}
		matched := false
		for _, w := range reg.Waivers {
			if w.Matches(o) {
				cov.Covered[w.ID] = append(cov.Covered[w.ID], o)
				hit[w.ID] = true
				matched = true
			}
		}
		if !matched {
			cov.Uncovered = append(cov.Uncovered, o)
		}
	}
	for _, w := range reg.Waivers {
		if !hit[w.ID] {
			cov.Stale = append(cov.Stale, w)
		}
	}
	return cov
}

// Problems lists everything wrong with a register read against an artefact, in
// a stable order. An empty result is the register describing the run.
//
// requireIssue adds section 39's last clause. It is off by default because a
// tree whose waivers are correct and whose issues are not yet filed is a tree
// that may be worked in, and on at release time because a waiver with no
// tracking issue is not the thing section 39 permits.
func Problems(reg Register, cov Coverage, requireIssue bool) []string {
	var problems []string
	for _, o := range cov.Uncovered {
		problems = append(problems, fmt.Sprintf(
			"%s on %s is beyond the allocation target its own run priced it against, and no waiver covers it; "+
				"section 39 admits that only through an investigation and a waiver with a tracking issue",
			o.Cell(), o.Machine))
	}
	for _, w := range cov.Stale {
		problems = append(problems, fmt.Sprintf(
			"the waiver %q is about no cell that is beyond the target in this artefact, "+
				"so the release notes would carry a waiver with nothing behind it", w.ID))
	}
	for _, w := range reg.Waivers {
		switch {
		case w.Record == "" || w.Investigation == "":
			problems = append(problems, fmt.Sprintf(
				"the waiver %q names no record and no investigation, which is the half of section 39 that is not the waiver", w.ID))
		case requireIssue && w.Issue == "":
			problems = append(problems, fmt.Sprintf(
				"the waiver %q has no tracking issue, and section 39 lists a waiver in the release notes with one", w.ID))
		}
	}
	sort.Strings(problems)
	return problems
}
