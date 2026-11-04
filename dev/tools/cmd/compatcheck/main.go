// Command compatcheck holds the legacy module's quirk register, its markers and
// its tests to each other.
//
// the legacy adapter scope says every preserved quirk carries a marker comment linking the
// migration guide. Three things have to agree for that to mean anything, and
// nothing makes them agree by itself:
//
//   - a "// Compat:" marker in the source names a quirk and links a section of
//     the guide, and the link has to resolve;
//   - the register has a row for that quirk, or the marker is the only record
//     of a behaviour and disappears with the next refactor;
//   - the row names a test, and the test exists, or the row is a claim that
//     nothing checks.
//
// A marker whose guide section was renamed, a row whose test was deleted and a
// marker nobody added a row for are the three ways this drifts, and each of
// them leaves the register describing a module that no longer behaves that way.
//
// Usage:
//
//	go run ./dev/tools/cmd/compatcheck [root]
package main

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

// Where the three things live, relative to the repository root.
const (
	sourceDir    = "legacy"
	registerPath = "docs/migration/quirks.md"
)

var (
	// markerRe matches `// Compat: Q-04 docs/migration/incumbent.md#anchor`,
	// with anything after it as prose.
	markerRe = regexp.MustCompile(`//\s*Compat:\s*(Q-[0-9]+)\s+(\S+\.md)#(\S+)`)
	// headingRe matches a Markdown ATX heading.
	headingRe = regexp.MustCompile(`^#{1,6}\s+(.*?)\s*$`)
	// testRe matches a Go test or fuzz function name.
	testRe = regexp.MustCompile(`\b((?:Test|Fuzz)[A-Za-z0-9_]*)\b`)
	// funcRe matches a test function declaration.
	funcRe = regexp.MustCompile(`^func ((?:Test|Fuzz)[A-Za-z0-9_]*)\s*\(`)
	// rowRe matches a register row whose first cell is a quirk identifier.
	rowRe = regexp.MustCompile(`^\|\s*(Q-[0-9]+)\s*\|`)
	// slugDrop removes what a Markdown anchor drops from a heading.
	slugDrop = regexp.MustCompile(`[^a-z0-9 -]+`)
)

// marker is one "// Compat:" comment.
type marker struct {
	quirk    string
	file     string
	position string
	doc      string
	anchor   string
}

// row is one register row.
type row struct {
	quirk string
	tests []string
	line  int
}

func main() {
	root := "."
	if len(os.Args) > 1 && !strings.HasPrefix(os.Args[1], "-") {
		root = os.Args[1]
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		fatal(err)
	}

	markers, err := findMarkers(filepath.Join(abs, sourceDir))
	if err != nil {
		fatal(err)
	}
	rows, err := readRegister(filepath.Join(abs, registerPath))
	if err != nil {
		fatal(err)
	}
	tests, err := findTests(filepath.Join(abs, sourceDir))
	if err != nil {
		fatal(err)
	}

	var problems []string

	// Every marker's link resolves, and every marker has a row.
	anchors := map[string]map[string]bool{}
	for _, m := range markers {
		doc := filepath.Join(abs, sourceDir, m.doc)
		if !fileExists(doc) {
			// A marker in legacy/ links a path relative to the repository
			// root, which is how it reads to a person: docs/migration/...
			doc = filepath.Join(abs, m.doc)
		}
		set, ok := anchors[doc]
		if !ok {
			set, err = readAnchors(doc)
			if err != nil {
				problems = append(problems, fmt.Sprintf(
					"%s: the marker for %s links %s, which cannot be read: %v",
					m.position, m.quirk, m.doc, err))
				continue
			}
			anchors[doc] = set
		}
		if !set[m.anchor] {
			problems = append(problems, fmt.Sprintf(
				"%s: the marker for %s links %s#%s, and that document has no such section",
				m.position, m.quirk, m.doc, m.anchor))
		}
		if _, ok := rows[m.quirk]; !ok {
			problems = append(problems, fmt.Sprintf(
				"%s: the marker names %s, and %s has no row for it",
				m.position, m.quirk, registerPath))
		}
	}

	// Every row names a test, and every test it names exists.
	for _, quirk := range sortedKeys(rows) {
		r := rows[quirk]
		if len(r.tests) == 0 {
			problems = append(problems, fmt.Sprintf(
				"%s:%d: the row for %s names no test, so nothing fails if the behaviour changes",
				registerPath, r.line, quirk))
			continue
		}
		for _, name := range r.tests {
			if !tests[name] {
				problems = append(problems, fmt.Sprintf(
					"%s:%d: the row for %s names the test %s, which is not declared under %s/",
					registerPath, r.line, quirk, name, sourceDir))
			}
		}
	}

	if len(problems) > 0 {
		fmt.Fprintln(os.Stderr, "compatcheck: the quirk register and the source disagree:")
		for _, p := range problems {
			fmt.Fprintln(os.Stderr, "  "+p)
		}
		os.Exit(1)
	}

	fmt.Printf("compatcheck: %d marker(s), %d register row(s), every link and every test resolved\n",
		len(markers), len(rows))
}

// findMarkers reads every Go file under dir and returns its Compat markers.
func findMarkers(dir string) ([]marker, error) {
	var found []marker
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") {
			return nil
		}
		content, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for i, line := range strings.Split(string(content), "\n") {
			m := markerRe.FindStringSubmatch(line)
			if m == nil {
				continue
			}
			found = append(found, marker{
				quirk:    m[1],
				file:     path,
				position: fmt.Sprintf("%s:%d", filepath.Base(path), i+1),
				doc:      m[2],
				anchor:   m[3],
			})
		}
		return nil
	})
	return found, err
}

// readRegister reads the register's tables and returns one row per quirk.
//
// The test column is found by its heading rather than by its position, because
// the two tables do not have the same columns and a position would be a
// constant that silently means something else after an edit.
func readRegister(path string) (map[string]row, error) {
	content, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	rows := map[string]row{}
	testColumn := -1
	for i, line := range strings.Split(string(content), "\n") {
		if cells := splitRow(line); len(cells) > 0 && !rowRe.MatchString(line) {
			if c := indexOf(cells, "Test"); c >= 0 {
				testColumn = c
			}
			continue
		}
		m := rowRe.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		cells := splitRow(line)
		r := row{quirk: m[1], line: i + 1}
		if testColumn >= 0 && testColumn < len(cells) {
			r.tests = testRe.FindAllString(cells[testColumn], -1)
		}
		rows[r.quirk] = r
	}
	return rows, nil
}

// splitRow splits a Markdown table row into its cells, or returns nil for a
// line that is not one.
func splitRow(line string) []string {
	line = strings.TrimSpace(line)
	if !strings.HasPrefix(line, "|") || !strings.HasSuffix(line, "|") {
		return nil
	}
	parts := strings.Split(strings.Trim(line, "|"), "|")
	for i := range parts {
		parts[i] = strings.TrimSpace(parts[i])
	}
	return parts
}

func indexOf(cells []string, want string) int {
	for i, c := range cells {
		if c == want {
			return i
		}
	}
	return -1
}

// readAnchors returns the anchors a Markdown document defines, in the form a
// heading is turned into by the site generator: lowercased, punctuation
// dropped, spaces replaced by dashes.
func readAnchors(path string) (map[string]bool, error) {
	content, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	anchors := map[string]bool{}
	for line := range strings.SplitSeq(string(content), "\n") {
		m := headingRe.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		anchors[slug(m[1])] = true
	}
	return anchors, nil
}

// slug turns a heading into its anchor.
func slug(heading string) string {
	s := strings.ToLower(strings.TrimSpace(heading))
	s = strings.ReplaceAll(s, "`", "")
	s = slugDrop.ReplaceAllString(s, "")
	return strings.ReplaceAll(s, " ", "-")
}

// findTests returns the test and fuzz functions declared under dir.
func findTests(dir string) (map[string]bool, error) {
	tests := map[string]bool{}
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(path, "_test.go") {
			return nil
		}
		content, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for line := range strings.SplitSeq(string(content), "\n") {
			if m := funcRe.FindStringSubmatch(line); m != nil {
				tests[m[1]] = true
			}
		}
		return nil
	})
	return tests, err
}

func fileExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}

func sortedKeys(m map[string]row) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "compatcheck:", err)
	os.Exit(1)
}
