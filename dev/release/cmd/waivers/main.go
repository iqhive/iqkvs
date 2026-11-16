// Command waivers holds the overhead waiver register and the release's own
// benchmark artefact to each other.
//
// Section 39 lets a driver past the section 3 overhead budget only through
// an investigation and a waiver in the release notes with a tracking issue. Two
// decisions wrote one as owed, pointed their readers at the release
// notes, and the release notes had nothing in them; a reader checking the
// budget would have found a driver beyond it and no record of anybody deciding
// that was acceptable. Nothing in the repository could notice, because no check
// read the artefact for cells beyond the budget and no check read the register
// at all.
//
// benchgate, which is the other reader of the same artefact, counts the cells
// without reading what any of them says.
//
// So this does both, in both directions. A cell on the single-key path that is
// beyond the allowance its own run priced it against and that no waiver admits
// is refused, because that is a driver published past the budget in silence. A
// waiver about no such cell is refused too, because a waiver in a release note
// that the run does not bear out is a claim with nothing behind it, and it is
// the shape a stale waiver takes once the thing it was written for is fixed.
//
// Usage:
//
//	go run ./dev/release/cmd/waivers --check
//	go run ./dev/release/cmd/waivers --check --require-issue
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"

	"github.com/iqhive/iqkvs/dev/release/internal/waiver"
)

func main() {
	var (
		check        bool
		requireIssue bool
		root         string
		version      string
	)
	flag.BoolVar(&check, "check", false, "refuse a register the artefact does not bear out")
	flag.BoolVar(&requireIssue, "require-issue", false,
		"also refuse a waiver with no tracking issue, which is what section 39 lists in a release note")
	flag.StringVar(&root, "root", ".", "repository root")
	flag.StringVar(&version, "version", "",
		"the release to read, defaulting to the root version the compatibility manifest releases")
	flag.Parse()

	if err := run(os.Stdout, os.Stderr, root, version, check, requireIssue); err != nil {
		fmt.Fprintln(os.Stderr, "waivers:", err)
		os.Exit(1)
	}
}

func run(out, problems io.Writer, root, version string, check, requireIssue bool) error {
	if version == "" {
		v, err := manifestRoot(root)
		if err != nil {
			return err
		}
		version = v
	}

	var reg waiver.Register
	var err error
	if requireIssue {
		reg, err = waiver.ReadAt(root, "HEAD")
	} else {
		reg, err = waiver.Read(root)
	}
	if err != nil {
		return err
	}
	overruns, err := waiver.Overruns(root, version)
	if err != nil {
		if !os.IsNotExist(err) || (check && len(reg.Waivers) > 0) {
			return fmt.Errorf("reading overhead evidence: %w", err)
		}
		// A tree with no artefact for this version is a tree where benchgate
		// has already refused the release, and this check has nothing to read
		// rather than something to complain about.
		fmt.Fprintf(out, "waivers: no artefact for %s, so there is nothing to hold the register to\n", version)
		return nil
	}
	cov := waiver.Compare(reg, overruns)

	report(out, version, reg, cov)
	if !check {
		return nil
	}
	found := waiver.Problems(reg, cov, requireIssue)
	if len(found) == 0 {
		return nil
	}
	for _, p := range found {
		fmt.Fprintln(problems, "  "+p)
	}
	return fmt.Errorf("the waiver register and %s do not describe the same run", version)
}

// report prints what the register and the artefact make of each other, because
// a check that prints nothing on success teaches nobody what it read.
func report(out io.Writer, version string, reg waiver.Register, cov waiver.Coverage) {
	fmt.Fprintf(out, "waivers: %s\n", version)
	ids := make([]string, 0, len(reg.Waivers))
	for _, w := range reg.Waivers {
		ids = append(ids, w.ID)
	}
	sort.Strings(ids)
	for _, id := range ids {
		groups := cov.Covered[id]
		issue := "no tracking issue yet"
		for _, w := range reg.Waivers {
			if w.ID == id && w.Issue != "" {
				issue = w.Issue
			}
		}
		fmt.Fprintf(out, "  %s: %d cell groups beyond the target, %s\n", id, len(groups), issue)
		for _, g := range groups {
			fmt.Fprintf(out, "    %s on %s: %d cells, %g added against a target of %g\n",
				g.Cell(), g.Machine, g.Cells, g.Added, g.Target)
		}
	}
	if len(cov.MultiKey) > 0 {
		fmt.Fprintf(out, "  %d multi-key groups carry the same column; section 39's budget names a single-key read, "+
			"so none of them is waived here\n", len(cov.MultiKey))
	}
}

// manifestRoot reads the version the compatibility manifest releases, which is
// the artefact a release publishes and therefore the one a waiver is about.
func manifestRoot(root string) (string, error) {
	b, err := os.ReadFile(filepath.Join(root, "compatibility.json"))
	if err != nil {
		return "", err
	}
	var m struct {
		Root string `json:"root"`
	}
	if err := json.Unmarshal(b, &m); err != nil {
		return "", fmt.Errorf("reading compatibility.json: %w", err)
	}
	if m.Root == "" {
		return "", errors.New("compatibility.json names no root version, so there is no artefact to read")
	}
	return m.Root, nil
}
