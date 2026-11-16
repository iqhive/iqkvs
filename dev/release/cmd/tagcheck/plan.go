package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/iqhive/iqkvs/dev/release/internal/gate"
	"github.com/iqhive/iqkvs/dev/release/internal/waiver"
)

// Print the root tag first because the nested modules require it.
func plan(root string) (string, error) {
	man, err := manifest(root)
	if err != nil {
		return "", err
	}

	var b strings.Builder
	fmt.Fprintf(&b, "tagcheck: the order %s is cut in.\n\n", man.Root)
	b.WriteString(wrapped(fmt.Sprintf(
		"The compatibility manifest releases the root at %s and lists %s, each of which "+
			"requires the root at that same version. A module tag is refused while the root tag "+
			"it requires is unpublished, because the module such a tag publishes resolves for "+
			"nobody, so the root tag is first and the rest follow it. There is no order in which "+
			"they can be pushed at once.",
		man.Root, count(len(man.order), "module", "modules"))))
	b.WriteString("\n\n")

	if blockers := releaseBlockers(root, man.Root); len(blockers) > 0 {
		b.WriteString("Before any of it, and not caused by any of it:\n\n")
		for _, blocker := range blockers {
			fmt.Fprintf(&b, "  - %s\n", blocker)
		}
		b.WriteString("\n")
		b.WriteString("Resolve the listed checks before publishing a release.")
		b.WriteString("\n\n")
	}

	b.WriteString("The order:\n\n")
	for i, dir := range man.steps() {
		tag := man.Root
		what := "the root module"
		if dir != "." {
			tag = dir + "/" + man.Root
			what = dir
		}
		fmt.Fprintf(&b, "  %d. %s\n", i+1, what)
		for _, command := range stepCommands(tag) {
			fmt.Fprintf(&b, "       %s\n", command)
		}
		for line := range strings.SplitSeq(tagState(root, tag), "\n") {
			fmt.Fprintf(&b, "     %s\n", line)
		}
		b.WriteString("\n")
	}

	b.WriteString("Publish the root tag before pushing module tags that require it.\n")
	return b.String(), nil
}

// releaseBlockers are the refusals that are about the release rather than about
// any one tag, in the order a person meets them.
func releaseBlockers(root, version string) []string {
	var out []string
	for _, r := range gate.Refusals(root, version, releasedCommit(root), gate.PreV1(version)) {
		out = append(out, "the benchmark gate refuses this release: "+r)
	}
	if reg, err := waiver.ReadAt(root, "HEAD"); err != nil {
		out = append(out, "the waiver register: "+err.Error())
	} else {
		overruns, oerr := waiver.Overruns(root, version)
		if oerr != nil && len(reg.Waivers) > 0 {
			out = append(out, "the waiver register has no readable overhead evidence: "+oerr.Error())
		} else if oerr == nil {
			for _, p := range waiver.Problems(reg, waiver.Compare(reg, overruns), true) {
				out = append(out, "the waiver register: "+p)
			}
		}
	}
	return out
}

// releasedCommit is the commit a tag made now would point at, which is what the
// benchmark gate compares an artefact against.
func releasedCommit(root string) string {
	out, err := run(root, "git", "rev-parse", "HEAD")
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

// tagState says what this command makes of one tag today.
func tagState(root, tag string) string {
	return describeTag(published(root, tag), check(root, tag))
}

// describeTag turns one tag's verdict into the sentence the plan prints.
//
// The judgement it carries is which refusals mean wait and which mean stop. A
// module tag refused because the root tag it names is not published yet is a
// step whose turn has not come, and step one is what clears it; every other
// refusal is a tree to repair before anybody tags anything, and a plan that
// told them apart by reading a message would tell whoever is cutting the
// release to carry on through the second kind.
func describeTag(alreadyPublished bool, err error) string {
	switch {
	case alreadyPublished:
		return "This tag is already published, so this step is done."
	case err == nil:
		return "tagcheck accepts this tag today."
	}
	if errors.As(err, new(unpublishedRoot)) {
		return "tagcheck refuses this tag today, and step 1 is what clears it:\n  " + err.Error()
	}
	return "tagcheck refuses this tag, and no other step of this release clears it:\n  " + err.Error()
}

func published(root, tag string) bool {
	out, err := run(root, "git", "tag", "--list", tag)
	if err != nil {
		return false
	}
	return strings.TrimSpace(string(out)) == tag
}

// Each lightweight tag must exist locally before its push.
func stepCommands(tag string) []string {
	return []string{
		"git tag " + tag,
		"git push origin " + tag,
	}
}

// releaseManifest is what the plan reads out of the compatibility manifest.
type releaseManifest struct {
	// Root is the version the manifest releases.
	Root string
	// order is the module directories, sorted, which is the order their tags
	// are pushed in; among themselves they have no order, and a fixed one is
	// what makes a plan repeatable.
	order []string
}

// steps is the order the tags are pushed in: the root first, because every
// module tag is refused until it exists, and the modules after it.
func (m releaseManifest) steps() []string {
	return append([]string{"."}, m.order...)
}

func manifest(root string) (releaseManifest, error) {
	b, err := os.ReadFile(filepath.Join(root, "compatibility.json"))
	if err != nil {
		return releaseManifest{}, err
	}
	var m struct {
		Root    string                     `json:"root"`
		Modules map[string]json.RawMessage `json:"modules"`
	}
	if err := json.Unmarshal(b, &m); err != nil {
		return releaseManifest{}, fmt.Errorf("reading compatibility.json: %w", err)
	}
	if m.Root == "" {
		return releaseManifest{}, errors.New("compatibility.json names no root version, so there is no release to plan")
	}
	out := releaseManifest{Root: m.Root}
	for dir := range m.Modules {
		out.order = append(out.order, dir)
	}
	sort.Strings(out.order)
	return out, nil
}

// count renders a number with the wording its size needs, so that a plan reads
// as a sentence rather than as a template.
func count(n int, one, many string) string {
	if n == 1 {
		return "one " + one
	}
	return fmt.Sprintf("%d %s", n, many)
}

// wrapped breaks a paragraph at the width a terminal reads.
func wrapped(text string) string {
	const width = 76
	var out strings.Builder
	column := 0
	for i, word := range strings.Fields(text) {
		switch {
		case i == 0:
			column = len(word)
		case column+1+len(word) > width:
			out.WriteString("\n")
			column = len(word)
		default:
			out.WriteString(" ")
			column += 1 + len(word)
		}
		out.WriteString(word)
	}
	return out.String()
}
