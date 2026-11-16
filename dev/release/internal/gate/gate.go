// Package gate centralizes benchmark release policy so commands and artifact
// descriptions can apply the same acceptance criteria.
//
// A missing directory is only one possible refusal. Source identity, tree
// cleanliness and recorded cells also matter, so callers must share the whole
// decision rather than infer acceptance from one input.
package gate

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	benchsummary "github.com/iqhive/iqkvs/dev/bench/summary"
)

// RequiredMachines identifies the configured reference platform.
//
// An available profile does not establish qualification or make its results
// mandatory. Keep that release policy separate from profile discovery. Return
// a fresh slice so a caller cannot change the requirement for other callers.
func RequiredMachines() []string { return []string{"refbox-amd64"} }

// Environment is the part of a machine's environment.json that decides whether
// its results may be published, and the part a document quoting those results
// has to reproduce beside them.
type Environment struct {
	// Commit is the commit the run was measured at, or a marker that is not a
	// commit when the directory's runs measured more than one.
	Commit string `json:"commit"`
	// Commits lists every revision the directory's runs were measured at, which
	// is what Commit cannot say once there is more than one.
	Commits []string `json:"commits"`
	// Dirty records whether the tree carried uncommitted changes, in which case
	// the result corresponds to no commit at all.
	Dirty   bool `json:"dirty"`
	Machine struct {
		// Name is the machine profile this run claims.
		Name string `json:"name"`
		// Provisional marks a machine whose figures may be compared with each
		// other but not quoted as a public claim.
		Provisional bool `json:"provisional"`
		// Status is non-empty when the profile records the machine as something
		// other than available, such as unprocured.
		Status string `json:"status"`
		// Caveat is the profile's own sentence about why.
		Caveat string `json:"caveat"`
	} `json:"machine"`
}

type summary struct {
	Suite string `json:"suite"`
	Cells []struct {
		ID string `json:"id"`
	} `json:"cells"`
}

// ReadEnvironment reads one machine's manifest out of a release's artefact.
//
// It is exported because a document that quotes a figure has to say what the
// figure was measured on and at which commit, and the alternative to reading it
// here is a second reader of the same file that can disagree with this one.
func ReadEnvironment(root, tag, machine string) (Environment, error) {
	var env Environment
	err := readJSON(filepath.Join(root, "dev", "bench", "results", tag, machine, "environment.json"), &env)
	return env, err
}

// Mixed reports whether a machine's results were measured across more than one
// revision, in which case its commit field holds a marker and not a commit.
func (e Environment) Mixed() bool { return e.Commit == benchsummary.SeveralRevisions }

// Measured names what a machine's results were measured at, as a phrase a
// sentence can carry: a commit, or the revisions a mixed directory holds.
//
// A mixed directory has no single source revision. Naming the manifest
// revisions avoids presenting its marker as a resolvable commit.
func (e Environment) Measured() string {
	if !e.Mixed() {
		return "commit " + Short(e.Commit)
	}
	if len(e.Commits) == 0 {
		return "several revisions, which the run manifest lists"
	}
	short := make([]string, len(e.Commits))
	for i, c := range e.Commits {
		short[i] = Short(c)
	}
	return fmt.Sprintf("%d revisions (%s)", len(short), strings.Join(short, ", "))
}

// PreV1 keeps provisional-machine eligibility tied to the version.
// Root and nested module tags need the same verdict, so use the final
// slash-separated component rather than the complete tag prefix. Centralizing
// this rule prevents callers from disagreeing about later-major prereleases.
func PreV1(tag string) bool {
	version := tag
	if _, after, ok := strings.CutLast(tag, "/"); ok {
		version = after
	}
	return strings.HasPrefix(version, "v0.") || strings.Contains(version, "-")
}

// Refusals lists every reason this release may not be published, in a stable
// order. An empty result is the gate passing.
//
// A commit of "" skips the comparison against the commit being released, which
// is what a caller that does not know the commit gets rather than a refusal it
// cannot act on.
func Refusals(root, tag, commit string, allowProvisional bool) []string {
	var problems []string

	if allowProvisional && !PreV1(tag) {
		return []string{
			"-allow-provisional is not permitted for a v1 or later release: " +
				"a stable release's numbers must come from a machine whose results may be quoted",
		}
	}

	dir := filepath.Join(root, "dev", "bench", "results", tag)
	if _, err := os.Stat(dir); err != nil {
		return []string{"no results directory " + filepath.ToSlash(dir)}
	}

	for _, machine := range RequiredMachines() {
		problems = append(problems, checkMachine(dir, machine, commit, allowProvisional)...)
	}
	sort.Strings(problems)
	return problems
}

func checkMachine(dir, machine, commit string, allowProvisional bool) []string {
	md := filepath.Join(dir, machine)
	if _, err := os.Stat(md); err != nil {
		return []string{machine + ": no results for this machine"}
	}

	var problems []string
	for _, f := range []string{"summary.json", "environment.json", "SHA256SUMS"} {
		if _, err := os.Stat(filepath.Join(md, f)); err != nil {
			problems = append(problems, fmt.Sprintf("%s: %s is missing", machine, f))
		}
	}
	if len(problems) > 0 {
		return problems
	}

	var env Environment
	if err := readJSON(filepath.Join(md, "environment.json"), &env); err != nil {
		return []string{fmt.Sprintf("%s: environment.json: %v", machine, err)}
	}
	if env.Dirty {
		problems = append(problems,
			machine+": measured on a dirty working tree, so the result does not correspond to any commit")
	}
	if commit != "" && env.Commit != "" && env.Commit != commit {
		problems = append(problems, fmt.Sprintf(
			"%s: results are from %s, not the commit being released (%s)",
			machine, env.Measured(), Short(commit)))
	}
	switch {
	case env.Machine.Status != "":
		problems = append(problems, fmt.Sprintf("%s: machine status is %q", machine, env.Machine.Status))
	case env.Machine.Provisional && !allowProvisional:
		problems = append(problems, fmt.Sprintf(
			"%s: machine is marked provisional and may not be quoted. %s", machine, env.Machine.Caveat))
	}

	var sum summary
	if err := readJSON(filepath.Join(md, "summary.json"), &sum); err != nil {
		return append(problems, fmt.Sprintf("%s: summary.json: %v", machine, err))
	}
	if len(sum.Cells) == 0 {
		problems = append(problems, machine+": summary.json contains no cells")
	}
	return problems
}

func readJSON(path string, v any) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, v)
}

// Short abbreviates a commit to the width a person reads, which is the width
// every message about one uses here.
func Short(commit string) string {
	if len(commit) > 12 {
		return commit[:12]
	}
	return commit
}
