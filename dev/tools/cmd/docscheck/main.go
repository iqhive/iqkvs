// Command docscheck enforces the epistemic-label rule of design
// the evidence policy: every performance figure in the documentation carries exactly
// one of [measured], [target] or [inherited], or lives inside a generated
// table region that a tool owns.
//
// A "performance section" is a heading whose text names performance, up to the
// next heading of the same or higher level, or an explicit region delimited by
// <!-- perf-section --> and <!-- /perf-section -->.
//
// Usage:
//
//	go run ./dev/tools/cmd/docscheck [root]
package main

import (
	"bufio"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

// Performance targets require separate measured evidence.
var scanned = []string{
	"README.md",
	"CHANGELOG.md",
	"docs",
}

var (
	headingRe = regexp.MustCompile(`^(#{1,6})\s+(.*)$`)
	perfRe    = regexp.MustCompile(`(?i)\b(benchmark|performance|latency|throughput|scaling|footprint|overhead|result|results|speed|allocation|allocations)\b`)
	labelRe   = regexp.MustCompile(`\[(measured|target|inherited)\]`)

	// A figure is a number carrying a unit that means something about
	// performance. Bare counts are not figures.
	// Units ending in a word character need a word boundary; %, x and the
	// multiplication sign do not, and requiring one there silently exempts
	// every figure that ends a line.
	figureRe = regexp.MustCompile(`\d[\d,_]*(\.\d+)?\s?((ns|µs|us|ms|ops/s|op/s|Mops|allocs?/op|allocs?|B/op|[KMGT]i?B)\b|[%×]|x\b)`)

	// Patterns that look like figures but are not.
	// A version needs its "v" prefix or three components: a bare "3.5" is a
	// number, and exempting it would hide most decimal figures.
	exemptRe = regexp.MustCompile(`(?i)(\bv\d+(\.\d+|\.x)*\b|\b\d+\.\d+\.\d+\b|\bGo 1\.\d+\b|\bDP-\d+\b|\bB-[A-Z]+-\d+\b|\b(19|20)\d\d\b|\b\d[\d,\s]*:\s*1\b|Apache-2\.0|RESP\d|CRC\d+|SHA-?\d+|AES-\d+|HTTP/\d)`)

	markerOpen  = regexp.MustCompile(`^<!--\s*benchtable:[^>]*-->\s*$`)
	markerClose = regexp.MustCompile(`^<!--\s*/benchtable\s*-->\s*$`)
	perfOpen    = regexp.MustCompile(`^<!--\s*perf-section\s*-->\s*$`)
	perfClose   = regexp.MustCompile(`^<!--\s*/perf-section\s*-->\s*$`)
	fenceRe     = regexp.MustCompile("^\\s*(```|~~~)")
)

type violation struct {
	file string
	line int
	text string
}

func main() {
	root := "."
	if len(os.Args) > 1 && !strings.HasPrefix(os.Args[1], "-") {
		root = os.Args[1]
	}

	allow, err := readAllowlist(filepath.Join(root, "dev", "tools", "cmd", "docscheck", "allow.txt"))
	if err != nil {
		fatal(err)
	}

	files, err := collect(root)
	if err != nil {
		fatal(err)
	}

	var found []violation
	for _, f := range files {
		vs, err := checkFile(f, root)
		if err != nil {
			fatal(err)
		}
		for _, v := range vs {
			if allow.permits(v) {
				continue
			}
			found = append(found, v)
		}
	}

	if len(found) == 0 {
		return
	}
	for _, v := range found {
		fmt.Fprintf(os.Stderr, "%s:%d: unlabelled figure in a performance section: %s\n",
			v.file, v.line, strings.TrimSpace(v.text))
	}
	fmt.Fprintf(os.Stderr, `
docscheck: %d unlabelled figure(s).

Every number in a performance section must carry [measured], [target] or
[inherited], or sit inside a <!-- benchtable:suite:cell --> region that a
generator owns. If a line is a false positive, add it to
dev/tools/cmd/docscheck/allow.txt with a justification.
`, len(found))
	os.Exit(1)
}

func collect(root string) ([]string, error) {
	var out []string
	for _, entry := range scanned {
		p := filepath.Join(root, entry)
		info, err := os.Stat(p)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, err
		}
		if !info.IsDir() {
			out = append(out, p)
			continue
		}
		err = filepath.WalkDir(p, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !d.IsDir() && strings.HasSuffix(path, ".md") {
				out = append(out, path)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func checkFile(path, root string) ([]violation, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	rel, _ := filepath.Rel(root, path)
	rel = filepath.ToSlash(rel)

	var (
		out          []violation
		inPerf       bool
		perfLevel    int
		inExplicit   bool
		inGenerated  bool
		inFence      bool
		lineNo       int
		scannerInput = bufio.NewScanner(f)
	)
	scannerInput.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)

	for scannerInput.Scan() {
		lineNo++
		line := scannerInput.Text()

		if fenceRe.MatchString(line) {
			inFence = !inFence
			continue
		}
		if inFence {
			continue
		}

		switch {
		case markerOpen.MatchString(line):
			inGenerated = true
			continue
		case markerClose.MatchString(line):
			inGenerated = false
			continue
		case perfOpen.MatchString(line):
			inExplicit = true
			continue
		case perfClose.MatchString(line):
			inExplicit = false
			continue
		}
		if inGenerated {
			continue
		}

		if m := headingRe.FindStringSubmatch(line); m != nil {
			level := len(m[1])
			// A level-one heading is the document title, not a section: a
			// record titled "Batch result shape" is not thereby a performance
			// section from top to bottom.
			if level == 1 {
				inPerf = false
				continue
			}
			if inPerf && level <= perfLevel {
				inPerf = false
			}
			if perfRe.MatchString(m[2]) {
				inPerf = true
				perfLevel = level
			}
			continue
		}

		if !inPerf && !inExplicit {
			continue
		}
		if labelRe.MatchString(line) {
			continue
		}
		candidate := exemptRe.ReplaceAllString(line, "")
		if figureRe.MatchString(candidate) {
			out = append(out, violation{file: rel, line: lineNo, text: line})
		}
	}
	return out, scannerInput.Err()
}

type allowlist struct{ entries []allowEntry }

type allowEntry struct {
	file string
	re   *regexp.Regexp
}

func (a allowlist) permits(v violation) bool {
	for _, e := range a.entries {
		if e.file != v.file {
			continue
		}
		if e.re == nil || e.re.MatchString(v.text) {
			return true
		}
	}
	return false
}

// readAllowlist parses lines of the form "path/to/file.md: regexp", where the
// regexp is optional and a bare path exempts the whole file.
func readAllowlist(path string) (allowlist, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return allowlist{}, nil
		}
		return allowlist{}, err
	}
	var a allowlist
	for i, line := range strings.Split(string(b), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		file, pattern, hasPattern := strings.Cut(line, ": ")
		e := allowEntry{file: strings.TrimSpace(strings.TrimSuffix(file, ":"))}
		if hasPattern && strings.TrimSpace(pattern) != "" {
			re, cerr := regexp.Compile(strings.TrimSpace(pattern))
			if cerr != nil {
				return allowlist{}, fmt.Errorf("%s:%d: %w", path, i+1, cerr)
			}
			e.re = re
		}
		a.entries = append(a.entries, e)
	}
	return a, nil
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "docscheck:", err)
	os.Exit(2)
}
