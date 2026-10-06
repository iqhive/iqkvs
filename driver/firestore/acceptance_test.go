package firestore_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/kvtest"
)

// The files item 15's acceptance evidence reads, relative to this package.
var (
	capabilityMatrix = filepath.Join("..", "..", "docs", "capabilities.md")
	releaseNotes     = filepath.Join("..", "..", "CHANGELOG.md")
)

// TestTheDriverIsAccepted decides the clauses of the driver report's fifteenth item
// that are files in this repository rather than a running store: section 6
// accepts a new driver with a named maintainer and a security-update plan,
// which the mapping's front matter carries, and the item asks for the capability
// matrix and the release notes to be updated, which docs/capabilities.md and
// CHANGELOG.md are.
func TestTheDriverIsAccepted(t *testing.T) {
	for _, problem := range acceptanceProblems() {
		t.Error(problem)
	}
}

// acceptanceEvidence is item 15 as TestTheDriverIsAccepted decides it, for the
// report. The verdict is the check's own result, so a report written after the
// record or a document had regressed prints the item as failed.
func acceptanceEvidence() kvtest.Evidence {
	problems := acceptanceProblems()
	note := "it reads the mapping's front matter and decides that the mapping names a maintainer and a security plan that is a file in this repository; " +
		"as a floor, it also fails when the capability matrix " +
		"has no column for this driver or the changelog names it in neither its unreleased section nor a version's entry, which is presence and not whether " +
		"either is up to date, the clause the line below leaves to the checkpoint that generates them; what the files say beyond that " +
		"is a reviewer's to judge"
	if len(problems) > 0 {
		note = strings.Join(problems, "; ")
	}
	return kvtest.Evidence{Item: 15, By: "TestTheDriverIsAccepted", Passed: len(problems) == 0, Note: note}
}

// acceptanceProblems returns every clause of item 15 the repository's files
// do not show.
func acceptanceProblems() []string {
	var problems []string
	read := func(path string) string {
		b, err := os.ReadFile(path)
		if err != nil {
			problems = append(problems, "reading "+path+": "+err.Error())
		}
		return string(b)
	}

	mappingText := read("MAPPING.md")
	mapping, err := kvtest.ParseMapping([]byte(mappingText))
	if err != nil {
		problems = append(problems, "the mapping document does not parse: "+err.Error())
	}
	if mapping.Maintainer == "" {
		problems = append(problems, "the mapping document names no maintainer")
	}
	switch mapping.SecurityPlan {
	case "":
		problems = append(problems, "the mapping document names no security plan")
	default:
		if _, err := os.Stat(mapping.SecurityPlan); err != nil {
			problems = append(problems, "the mapping document's security plan is not a file here: "+err.Error())
		}
	}

	if matrix := read(capabilityMatrix); !strings.Contains(matrix, "`driver/firestore`") {
		problems = append(problems, "the capability matrix has no column for driver/firestore")
	}

	// The unreleased section names the driver until a release takes it in,
	// and that version's entry names it after, so the floor reads both: read
	// as the unreleased section alone, it failed every tree once the changelog
	// was rolled for the release that published the driver.
	notes := read(releaseNotes)
	_, entries, found := strings.Cut(notes, "\n## [")
	if !found || !strings.Contains(entries, "`driver/firestore`") {
		problems = append(problems, "the changelog names driver/firestore in neither its unreleased section nor a version's entry")
	}
	return problems
}
