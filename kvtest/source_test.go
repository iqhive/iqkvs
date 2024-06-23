package kvtest

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// documented is a package comment that states all four things item 14 names.
func documented() string {
	return strings.Join([]string{
		"// Package example is a driver.",
		"//",
		"// # Backend version window",
		"//",
		"// Tested against 1.0 to 1.2.",
		"//",
		"// # Unsupported capabilities",
		"//",
		"// No watch.",
		"//",
		"// # Backend configuration the descriptor depends on",
		"//",
		"// The eviction policy.",
		"//",
		"// # The native escape hatch",
		"//",
		"// Client returns the client.",
		"package example",
		"",
	}, "\n")
}

func writePackage(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func TestDocumentationCheckAcceptsAndRefuses(t *testing.T) {
	dir := writePackage(t, map[string]string{"doc.go": documented()})
	complaints, err := CheckDocumentation(filepath.Join(dir, "doc.go"))
	if err != nil {
		t.Fatal(err)
	}
	if len(complaints) != 0 {
		t.Errorf("a complete package comment was complained about: %v", complaints)
	}

	bare := writePackage(t, map[string]string{"doc.go": "// Package example is a driver.\npackage example\n"})
	complaints, err = CheckDocumentation(filepath.Join(bare, "doc.go"))
	if err != nil {
		t.Fatal(err)
	}
	if len(complaints) != len(DocumentationHeadings()) {
		t.Errorf("item 14 names %d things and the check made %d complaints: %v",
			len(DocumentationHeadings()), len(complaints), complaints)
	}

	none := writePackage(t, map[string]string{"doc.go": "package example\n"})
	complaints, err = CheckDocumentation(filepath.Join(none, "doc.go"))
	if err != nil {
		t.Fatal(err)
	}
	if len(complaints) != 1 || !strings.Contains(complaints[0], "no package documentation") {
		t.Errorf("a package with no comment at all produced %v", complaints)
	}
}

// The check has to be able to fail on documentation that reads well, or it
// decides nothing. These are the two shapes that defeated the version of it
// that accepted a phrase anywhere in the comment.
func TestTheDocumentationRuleIsAHeadingAndNotAWordInPassing(t *testing.T) {
	// A driver that never heard of item 14, whose prose happens to contain
	// every phrase the check looks for.
	prose := "// Package example is a driver.\n" +
		"//\n" +
		"// The backend versions this is tested against are 1.0 to 1.2. It has no\n" +
		"// watch, so that capability is unsupported. The backend configuration the\n" +
		"// descriptor depends on is the eviction policy, and the native client is\n" +
		"// reached through Client.\n" +
		"package example\n"
	dir := writePackage(t, map[string]string{"doc.go": prose})

	complaints, err := CheckDocumentation(filepath.Join(dir, "doc.go"))
	if err != nil {
		t.Fatal(err)
	}
	if len(complaints) != len(DocumentationHeadings()) {
		t.Errorf("documentation with no heading at all produced %d complaints: %v", len(complaints), complaints)
	}

	// A driver that had the headings and lost one. The body under it still
	// says "escape hatch", which is what used to keep the check quiet.
	renamed := strings.Replace(documented(), "# The native escape hatch", "# Something else entirely", 1)
	renamed = strings.Replace(renamed, "// Client returns the client.", "// The escape hatch is Client.", 1)
	dir = writePackage(t, map[string]string{"doc.go": renamed})

	complaints, err = CheckDocumentation(filepath.Join(dir, "doc.go"))
	if err != nil {
		t.Fatal(err)
	}
	if len(complaints) != 1 || !strings.Contains(complaints[0], "escape hatch") {
		t.Errorf("a renamed heading whose paragraph still carries the phrase produced %v", complaints)
	}
}

// A fuzz target is a function of one *testing.F, and a helper whose name begins
// with Fuzz is not one.
func TestFuzzTargetsAreFoundByTheirSignature(t *testing.T) {
	dir := writePackage(t, map[string]string{
		"example_test.go": strings.Join([]string{
			"package example",
			"",
			"import \"testing\"",
			"",
			"func FuzzConfig(f *testing.F) { _ = f }",
			"func FuzzyHelper(n int) int { return n }",
			"func TestSomething(t *testing.T) { _ = t }",
			"",
		}, "\n"),
		"example.go": "package example\n",
	})

	targets, err := FuzzTargetsIn(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(targets) != 1 || targets[0] != "FuzzConfig" {
		t.Errorf("the targets found were %v", targets)
	}
}

// The obligation to fuzz a connection string follows from publishing one.
func TestConnectionStringGrammarIsDetected(t *testing.T) {
	with := writePackage(t, map[string]string{
		"zz_dsn.go": "package example\n\ntype Config struct{}\n\nfunc DSNGrammar() int { return 0 }\n",
	})
	declares, err := DeclaresConnectionString(with)
	if err != nil {
		t.Fatal(err)
	}
	if !declares {
		t.Error("a package with a generated grammar was read as having none")
	}

	without := writePackage(t, map[string]string{"example.go": "package example\n"})
	declares, err = DeclaresConnectionString(without)
	if err != nil {
		t.Fatal(err)
	}
	if declares {
		t.Error("a package with no grammar was read as publishing one")
	}
}

// A driver inside the root module owes the workspace nothing, because the root
// module is in it by definition and has no allowlist for want of dependencies.
func TestADriverInTheRootModuleOwesNothing(t *testing.T) {
	complaints, err := CheckModule(filepath.Join("..", "driver", "file"))
	if err != nil {
		t.Fatal(err)
	}
	if len(complaints) != 0 {
		t.Errorf("the file driver was told it owes the workspace something: %v", complaints)
	}
}
