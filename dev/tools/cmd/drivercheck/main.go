// Command drivercheck holds every driver in the tree to the parts of Notes
// G that are visible in its source rather than in its behaviour.
//
// Four of the driver report's fifteen items are decided by reading a package rather
// than by running one. Item 14 asks that the documentation state the backend
// version window, the unsupported capabilities, the backend configuration the
// descriptor depends on and the native escape hatch, which is a question about
// a package comment. Item 15 asks for a conformance mapping document with a
// named maintainer and a security-update plan, which is a question about a
// file. Item 12 asks that configuration and connection-string parsing be
// fuzzed, which is a question about which functions a package declares. Item 13
// asks that a driver in a module of its own be in the workspace, in the
// compatibility manifest and beside an allowlist, which is a question about
// three files a directory sits under.
//
// None of that belongs in docscheck, which reads markdown and parses no Go
// source and no front matter. It also does not belong only in a driver's own
// tests, because a driver that forgets to run the check passes by omission. So
// the rules live in kvtest, where a driver's own report calls them, and this
// command calls the same rules over every driver in the tree, so that a new
// driver is held to them on the day it appears.
//
// Usage:
//
//	go run ./dev/tools/cmd/drivercheck [root]
package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/iqhive/iqkvs/kvtest"
)

func main() {
	root := "."
	if len(os.Args) > 1 {
		root = os.Args[1]
	}

	drivers, err := driverPackages(root)
	if err != nil {
		fmt.Fprintf(os.Stderr, "drivercheck: %v\n", err)
		os.Exit(2)
	}
	if len(drivers) == 0 {
		fmt.Fprintf(os.Stderr, "drivercheck: no driver packages under %s, which cannot be right\n", root)
		os.Exit(2)
	}

	failed := false
	for _, dir := range drivers {
		complaints, notes := check(dir)
		name := filepath.ToSlash(dir)
		switch len(complaints) {
		case 0:
			fmt.Printf("ok   %s\n", name)
		default:
			failed = true
			fmt.Printf("FAIL %s\n", name)
		}
		for _, complaint := range complaints {
			fmt.Printf("       %s\n", complaint)
		}
		// A note is something the driver's own report settles and this command
		// cannot, so it is printed and does not fail the gate. Printing it
		// anyway is the point: an obligation nobody mentions is one nobody
		// meets.
		for _, note := range notes {
			fmt.Printf("     ? %s\n", note)
		}
	}
	if failed {
		os.Exit(1)
	}
}

// driverPackages returns every driver package, which is every directory that is
// a direct child of driver/ and holds Go source.
//
// Subdirectories are not drivers: they hold a driver's test data, which
// documents nothing of its own.
func driverPackages(root string) ([]string, error) {
	entries, err := os.ReadDir(filepath.Join(root, "driver"))
	if err != nil {
		return nil, fmt.Errorf("reading the driver directory: %w", err)
	}
	var out []string
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		dir := filepath.Join(root, "driver", entry.Name())
		files, err := os.ReadDir(dir)
		if err != nil {
			return nil, err
		}
		for _, file := range files {
			if strings.HasSuffix(file.Name(), ".go") {
				out = append(out, dir)
				break
			}
		}
	}
	sort.Strings(out)
	return out, nil
}

// check returns everything the driver report asks of one driver's source and does not
// find, and separately the obligations only the driver's own report can settle.
func check(dir string) (complaints, notes []string) {
	complaints = append(complaints, checkDocumentation(dir)...)
	complaints = append(complaints, checkMapping(dir)...)

	fuzzing, fuzzNotes := checkFuzzing(dir)
	complaints = append(complaints, fuzzing...)
	notes = append(notes, fuzzNotes...)

	// A driver inside the root module owes none of the three things item 13
	// asks for, so running the check over one would return no complaints
	// whatever the tree looked like. That is not a pass, and it is printed as
	// a note rather than counted as one.
	own, err := kvtest.InOwnModule(dir)
	switch {
	case err != nil:
		return append(complaints, fmt.Sprintf("item 13: %v", err)), notes
	case !own:
		notes = append(notes, "item 13: this driver ships inside the root module, so it has no workspace entry, "+
			"no manifest entry and no allowlist of its own, and nothing here decides the item")
		return complaints, notes
	}

	module, err := kvtest.CheckModule(dir)
	if err != nil {
		return append(complaints, fmt.Sprintf("item 13: %v", err)), notes
	}
	for _, problem := range module {
		complaints = append(complaints, "item 13: "+problem)
	}
	return complaints, notes
}

// checkDocumentation applies item 14 to whichever file carries the package
// comment.
func checkDocumentation(dir string) []string {
	path, err := documentationFile(dir)
	if err != nil {
		return []string{"item 14: " + err.Error()}
	}
	complaints, err := kvtest.CheckDocumentation(path)
	if err != nil {
		return []string{"item 14: " + err.Error()}
	}
	var out []string
	for _, complaint := range complaints {
		out = append(out, "item 14: "+complaint)
	}
	return out
}

// documentationFile finds the file carrying the package comment, which is
// doc.go by convention and is looked for rather than assumed.
func documentationFile(dir string) (string, error) {
	candidate := filepath.Join(dir, "doc.go")
	if _, err := os.Stat(candidate); err == nil {
		return candidate, nil
	}
	return "", errors.New("the package has no doc.go, so it documents none of the four things item 14 names")
}

// checkMapping applies item 15's document half.
func checkMapping(dir string) []string {
	path := filepath.Join(dir, "MAPPING.md")
	data, err := os.ReadFile(path)
	if err != nil {
		return []string{"item 15: the driver has no MAPPING.md, which section 6 and the driver tier policy both require"}
	}
	mapping, err := kvtest.ParseMapping(data)
	if err != nil {
		return []string{"item 15: " + err.Error()}
	}

	var out []string
	for _, problem := range mapping.Problems() {
		out = append(out, "item 15: "+problem)
	}
	if mapping.SecurityPlan != "" {
		if _, err := os.Stat(kvtest.SecurityPlanPath(path, mapping)); err != nil {
			out = append(out, "item 15: the security-update plan the document names is not there: "+err.Error())
		}
	}
	// The document says which driver it is about, and the directory says the
	// same thing. A document copied from another driver and half edited is the
	// failure this catches, and it is the one that would otherwise be believed.
	if name := filepath.Base(dir); mapping.Driver != name {
		out = append(out, fmt.Sprintf("item 15: the document is about driver %q and it sits in %s", mapping.Driver, name))
	}
	return out
}

// checkFuzzing applies the half of item 12 that a package's source settles.
func checkFuzzing(dir string) (complaints, notes []string) {
	targets, err := kvtest.FuzzTargetsIn(dir)
	if err != nil {
		return []string{"item 12: " + err.Error()}, nil
	}
	if len(targets) == 0 {
		return []string{"item 12: the package declares no fuzz target, and item 12 asks for one per parser the driver owns"}, nil
	}

	grammar, err := kvtest.DeclaresConnectionString(dir)
	if err != nil {
		return []string{"item 12: " + err.Error()}, nil
	}
	if !grammar {
		return nil, nil
	}
	for _, target := range targets {
		lower := strings.ToLower(target)
		for _, word := range []string{"config", "dsn", "url", "connection"} {
			if strings.Contains(lower, word) {
				return nil, nil
			}
		}
	}
	// A driver whose connection string is parsed by the shared parser accounts
	// for that in its own report, which names the target and checks that it
	// exists. This command sees one package at a time, so it says what has to
	// be accounted for rather than calling it a failure.
	return nil, []string{"item 12: the package publishes a connection string grammar and declares no target " +
		"whose name covers configuration or connection-string parsing, so its own report must name the target that does"}
}
