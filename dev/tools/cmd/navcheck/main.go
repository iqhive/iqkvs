// Command navcheck holds the documentation site's navigation to the files
// under docs/, in both directions.
//
// mkdocs fails on neither. A page that is in no navigation entry is built and
// published and reachable only by its URL, which is how a page comes to be
// written, forgotten and left to go stale; mkdocs reports it at INFO, which
// --strict does not turn into a failure. A navigation entry naming a file that
// does not exist is caught by --strict, but only once the file has already
// been deleted, and the message does not say which section lost a page.
//
// So this reads mkdocs.yml's nav and the tree under docs/, and fails on either
// direction. A file that is deliberately not navigable is listed with the
// reason, and both of those tables are empty today.
//
// It reads the YAML by hand rather than through a parser, because the
// development module would otherwise take a YAML dependency for one file whose
// shape this repository controls: a nav is a list of one-key mappings, and the
// only thing this needs from it is the strings that end in .md.
//
// Usage:
//
//	go run ./dev/tools/cmd/navcheck [root]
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

// notNavigated are the files under docs/ that are deliberately in no navigation
// entry, with the reason each one is.
var notNavigated = map[string]string{}

// notNavigatedDirs are directories whose files are listed by a generated index
// rather than by the navigation, with the reason.
var notNavigatedDirs = map[string]string{}

// topics is the API contract's documentation list, by name, with the page that
// answers each one.
//
// The design names twenty-five topics in a paragraph. Counting the pages
// that say they are not written yet counts the pages somebody already thought
// of, and fifteen of these had no navigation entry at all, so they never
// appeared as a stub and no check could see them missing. This table is the
// list, and the check below is that every page on it is in the navigation.
//
// A topic answered by several pages names the one a reader starts at.
var topics = map[string]string{
	"getting started":                                 "getting-started.md",
	"architecture":                                    "architecture.md",
	"semantics contract":                              "semantics.md",
	"choosing ReadMostly vs Balanced":                 "choosing-an-engine.md",
	"safe bytes, View reads and the retention hazard": "ownership.md",
	"TTL, consistency and durability per driver":      "guarantees.md",
	"capability matrix":                               "capabilities.md",
	"driver guides":                                   "drivers/index.md",
	"warm restart with images":                        "images.md",
	"wrappers":                                        "middleware/index.md",
	"emulate, and when not to use it":                 "emulate.md",
	"tiered caching":                                  "middleware/tiered.md",
	"observability":                                   "observability.md",
	"testing with Fake and Faulty":                    "testing.md",
	"performance tuning":                              "tuning.md",
	"benchmark reproduction":                          "benchmarks/index.md",
	"fuzzing and reliability":                         "reliability.md",
	"writing and certifying a driver":                 "writing-a-driver.md",
	"migration guides":                                "migration/index.md",
	"security and data handling":                      "security.md",
	"upgrade and deprecation policy":                  "versioning.md",
	"frequently asked questions":                      "faq.md",
}

var navEntryRe = regexp.MustCompile(`([A-Za-z0-9_./-]+\.md)\s*$`)

func main() {
	root := "."
	if len(os.Args) > 1 && !strings.HasPrefix(os.Args[1], "-") {
		root = os.Args[1]
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		fatal(err)
	}

	navigated, err := readNav(filepath.Join(abs, "mkdocs.yml"))
	if err != nil {
		fatal(err)
	}
	present, err := readDocs(filepath.Join(abs, "docs"))
	if err != nil {
		fatal(err)
	}

	var problems []string

	for _, page := range sorted(present) {
		if navigated[page] {
			continue
		}
		if _, ok := notNavigated[page]; ok {
			continue
		}
		if exemptDir(page) != "" {
			continue
		}
		problems = append(problems, fmt.Sprintf(
			"docs/%s is in no navigation entry, so nothing links to it and nobody will notice it going stale", page))
	}

	for _, page := range sorted(navigated) {
		if !present[page] {
			problems = append(problems, fmt.Sprintf(
				"mkdocs.yml names docs/%s, which does not exist", page))
		}
	}

	names := make([]string, 0, len(topics))
	for topic := range topics {
		names = append(names, topic)
	}
	sort.Strings(names)
	for _, topic := range names {
		if !navigated[topics[topic]] {
			problems = append(problems, fmt.Sprintf(
				"section 36 asks for %q, which this check expects at docs/%s, and the navigation does not have it",
				topic, topics[topic]))
		}
	}

	if len(problems) > 0 {
		fmt.Fprintln(os.Stderr, "navcheck: the navigation and the documentation tree disagree:")
		for _, p := range problems {
			fmt.Fprintln(os.Stderr, "  "+p)
		}
		fmt.Fprintln(os.Stderr, "Add the page to mkdocs.yml's nav, remove the entry, or, if it is")
		fmt.Fprintln(os.Stderr, "deliberately not a page, add it to navcheck with the reason.")
		os.Exit(1)
	}

	exempt := 0
	for page := range present {
		if !navigated[page] {
			exempt++
		}
	}
	fmt.Printf("navcheck: %d page(s) in the navigation, %d of section 36's topics answered, %d page(s) deliberately outside it\n",
		len(navigated), len(topics), exempt)
}

// exemptDir returns the reason a page's directory is outside the navigation, or
// the empty string.
func exemptDir(page string) string {
	for prefix, reason := range notNavigatedDirs {
		if strings.HasPrefix(page, prefix) {
			return reason
		}
	}
	return ""
}

// readNav returns the documents the navigation names, relative to docs/.
//
// It reads every line from `nav:` to the next unindented key and takes the
// Markdown path off the end of it. A nav entry is `Title: path.md` or a bare
// `- path.md`, and both end in the path.
func readNav(path string) (map[string]bool, error) {
	content, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	pages := map[string]bool{}
	inNav := false
	for line := range strings.SplitSeq(string(content), "\n") {
		trimmed := strings.TrimRight(line, " \t")
		if trimmed == "" {
			continue
		}
		if !strings.HasPrefix(trimmed, " ") && !strings.HasPrefix(trimmed, "\t") {
			inNav = strings.HasPrefix(trimmed, "nav:")
			continue
		}
		if !inNav {
			continue
		}
		if m := navEntryRe.FindStringSubmatch(trimmed); m != nil {
			pages[m[1]] = true
		}
	}
	if len(pages) == 0 {
		return nil, fmt.Errorf("%s: no navigation entries found, so this check would pass on an empty answer", path)
	}
	return pages, nil
}

// readDocs returns every Markdown file under dir, relative to it.
func readDocs(dir string) (map[string]bool, error) {
	pages := map[string]bool{}
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(path, ".md") {
			return nil
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		pages[filepath.ToSlash(rel)] = true
		return nil
	})
	return pages, err
}

func sorted(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "navcheck:", err)
	os.Exit(1)
}
