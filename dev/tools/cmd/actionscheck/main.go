// Command actionscheck verifies the supply-chain rules for GitHub Actions
// workflows: every third-party action is pinned to a full commit SHA, no
// workflow is triggered by pull_request_target or by another event anybody can
// cause, and every workflow sets its token's default permissions to read.
//
// Fork code must not run on a persistent runner: filesystem changes and
// containers could survive the job. Check routing expressions as well as
// literal labels (forks.go).
//
// A tag is a mutable pointer. Pinning to a SHA is what stops an upstream tag
// move from silently changing what runs with this repository's token.
// Declared inputs must affect workflow behavior; otherwise the interface
// can promise a requested budget while silently running a fixed one.
// Check workflow_dispatch, workflow_call and composite-action inputs
// outside their declarations.
//
// It also holds the copies of the prose filter to each other. The ci workflow
// skips a change that touches nothing but prose with a path filter that begins
// with every path and then leaves the prose out, and the workflows that test
// code the way it does carry copies of it, because a workflow cannot include
// another's filter. A copy that drifted would run, or skip, a change the
// others treat otherwise, for a reason nobody chose, so every list under a
// paths: key whose first entry is "**" must be the same list.
//
// It also refuses a job that starts a container and does not name it after
// the run and job, stop it in an if: always() step, and run reclaim-runner.sh
// for what a dead job left (docker.go). The self-hosted runners keep their
// docker daemon between jobs, so a container a job leaves behind holds the
// runner's ports and disk until somebody removes it.
//
// Usage:
//
//	go run ./dev/tools/cmd/actionscheck [root]
package main

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

var (
	usesRe = regexp.MustCompile(`^\s*(?:-\s*)?uses:\s*(\S+)`)
	shaRe  = regexp.MustCompile(`@[0-9a-f]{40}$`)

	// A trigger is a key indented under a top-level `on:` block.
	onBlockRe  = regexp.MustCompile(`^on:\s*(\S.*)?$`)
	triggerRe  = regexp.MustCompile(`^\s{2,}([a-z_]+):`)
	topLevelRe = regexp.MustCompile(`^\S`)

	// A path filter written as a block list: the key alone on its line and
	// an entry a line below it.
	pathsKeyRe  = regexp.MustCompile(`^(\s*)paths:\s*(#.*)?$`)
	listEntryRe = regexp.MustCompile(`^(\s*)-\s*(.*)$`)

	// An inputs block, the key alone on its line, and a key inside it.
	inputsKeyRe = regexp.MustCompile(`^(\s*)inputs:\s*(#.*)?$`)
	mapKeyRe    = regexp.MustCompile(`^(\s*)([A-Za-z_][A-Za-z0-9_-]*):`)
)

// proseFilterStart is the first entry of the prose filter, and of no other
// filter here: every path, before the prose is taken out of it.
const proseFilterStart = "**"

// pathList is one block list under a paths: key.
type pathList struct {
	at      string
	entries []string
}

func main() {
	root := "."
	if len(os.Args) > 1 && !strings.HasPrefix(os.Args[1], "-") {
		root = os.Args[1]
	}

	files, err := collect(root)
	if err != nil {
		fatal(err)
	}
	if len(files) == 0 {
		fmt.Println("actionscheck: no workflows found")
		return
	}

	var problems []string
	var lists []pathList
	pinned := 0
	for _, f := range files {
		rel, _ := filepath.Rel(root, f)
		p, n, cerr := check(f, filepath.ToSlash(rel))
		if cerr != nil {
			fatal(cerr)
		}
		problems = append(problems, p...)
		pinned += n

		u, uerr := unreadInputs(f, filepath.ToSlash(rel))
		if uerr != nil {
			fatal(uerr)
		}
		problems = append(problems, u...)

		l, ferr := pathLists(f, filepath.ToSlash(rel))
		if ferr != nil {
			fatal(ferr)
		}
		lists = append(lists, l...)

		s, serr := forkSafety(f, filepath.ToSlash(rel))
		if serr != nil {
			fatal(serr)
		}
		problems = append(problems, s...)

		t, terr := dockerTeardown(f, filepath.ToSlash(rel))
		if terr != nil {
			fatal(terr)
		}
		problems = append(problems, t...)

		if isWorkflow(root, f) {
			d, derr := defaultPermissions(f, filepath.ToSlash(rel))
			if derr != nil {
				fatal(derr)
			}
			problems = append(problems, d...)
		}
	}
	p, copies := proseFilters(lists)
	problems = append(problems, p...)

	if len(problems) > 0 {
		for _, p := range problems {
			fmt.Fprintln(os.Stderr, p)
		}
		fmt.Fprintf(os.Stderr, "\nactionscheck: %d problem(s)\n", len(problems))
		os.Exit(1)
	}
	fmt.Printf("actionscheck: %d workflow file(s), %d pinned action reference(s), %d copy(s) of the prose filter in agreement\n",
		len(files), pinned, copies)
}

// unreadInputs returns a problem for each input the file declares that nothing
// in it reads. An input is declared under an inputs: key inside the top-level
// on: block, which is a workflow_dispatch's or a workflow_call's, or under a
// top-level inputs: key, which is a composite action's. It is read where
// inputs.<name> appears on a line outside the inputs blocks, so an input whose
// description is the only thing that names it is unread.
func unreadInputs(path, rel string) ([]string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(string(b), "\n")

	type input struct {
		name string
		line int
	}
	var declared []input
	inBlock := make([]bool, len(lines))
	inOn := false
	for i := 0; i < len(lines); i++ {
		line := lines[i]
		switch {
		case onBlockRe.MatchString(line):
			inOn = true
			continue
		case inOn && topLevelRe.MatchString(line):
			inOn = false
		}
		key := inputsKeyRe.FindStringSubmatch(line)
		if key == nil || (!inOn && key[1] != "") {
			continue
		}
		inBlock[i] = true
		child := -1
		for i+1 < len(lines) {
			next := lines[i+1]
			trimmed := strings.TrimSpace(next)
			indent := len(next) - len(strings.TrimLeft(next, " \t"))
			if trimmed != "" && !strings.HasPrefix(trimmed, "#") && indent <= len(key[1]) {
				break
			}
			i++
			inBlock[i] = true
			m := mapKeyRe.FindStringSubmatch(next)
			if m == nil {
				continue
			}
			if child < 0 {
				child = len(m[1])
			}
			if len(m[1]) == child {
				declared = append(declared, input{name: m[2], line: i + 1})
			}
		}
	}

	var problems []string
	for _, in := range declared {
		read := regexp.MustCompile(`\binputs\.` + regexp.QuoteMeta(in.name) + `([^A-Za-z0-9_-]|$)`)
		used := false
		for i, line := range lines {
			if !inBlock[i] && read.MatchString(line) {
				used = true
				break
			}
		}
		if !used {
			problems = append(problems, fmt.Sprintf(
				"%s:%d: the input %q is declared and nothing reads it as inputs.%s, so whatever is given for it "+
					"changes nothing; read it or remove it", rel, in.line, in.name, in.name))
		}
	}
	return problems, nil
}

// pathLists returns every block list under a paths: key in the file, each with
// the entries as the filter reads them: unquoted, with any comment after an
// entry left out. A comment line inside a list is not an entry and does not
// end it.
func pathLists(path, rel string) ([]pathList, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(string(b), "\n")

	var out []pathList
	for i := 0; i < len(lines); i++ {
		key := pathsKeyRe.FindStringSubmatch(lines[i])
		if key == nil {
			continue
		}
		list := pathList{at: fmt.Sprintf("%s:%d", rel, i+1)}
		for i+1 < len(lines) {
			next := lines[i+1]
			trimmed := strings.TrimSpace(next)
			if trimmed == "" || strings.HasPrefix(trimmed, "#") {
				i++
				continue
			}
			entry := listEntryRe.FindStringSubmatch(next)
			if entry == nil || len(entry[1]) <= len(key[1]) {
				break
			}
			list.entries = append(list.entries, unquote(entry[2]))
			i++
		}
		out = append(out, list)
	}
	return out, nil
}

// unquote reads one entry of a block list: a quoted string up to its closing
// quote, or a plain one up to a comment.
func unquote(s string) string {
	s = strings.TrimSpace(s)
	if s != "" && (s[0] == '"' || s[0] == '\'') {
		if end := strings.IndexByte(s[1:], s[0]); end >= 0 {
			return s[1 : end+1]
		}
		return s
	}
	if c := strings.Index(s, " #"); c >= 0 {
		s = s[:c]
	}
	return strings.TrimSpace(s)
}

// proseFilters holds every copy of the prose filter to one of them: ci.yml's
// where it has one, since that is the copy which says what the filter is for,
// and otherwise the first found. It returns a problem for each copy that
// differs and the number of copies.
func proseFilters(lists []pathList) (problems []string, copies int) {
	var filters []pathList
	for _, l := range lists {
		if len(l.entries) > 0 && l.entries[0] == proseFilterStart {
			filters = append(filters, l)
		}
	}
	if len(filters) == 0 {
		return nil, 0
	}
	ref := filters[0]
	for _, l := range filters {
		if strings.HasPrefix(l.at, ".github/workflows/ci.yml:") {
			ref = l
			break
		}
	}
	for _, l := range filters {
		if l.at == ref.at {
			continue
		}
		if why := differs(ref.entries, l.entries); why != "" {
			problems = append(problems, fmt.Sprintf(
				"%s: this path filter begins with %q, as the prose filter at %s does, and differs from it: %s. "+
					"The copies have to be the same list, or this workflow runs or skips a change the others treat otherwise",
				l.at, proseFilterStart, ref.at, why))
		}
	}
	return problems, len(filters)
}

// differs says how got differs from want, or returns "" when it does not.
func differs(want, got []string) string {
	for i := 0; i < len(want) && i < len(got); i++ {
		if want[i] != got[i] {
			return fmt.Sprintf("entry %d is %q there and %q here", i+1, want[i], got[i])
		}
	}
	switch {
	case len(got) > len(want):
		return fmt.Sprintf("it has %q after the last entry there", got[len(want)])
	case len(got) < len(want):
		return fmt.Sprintf("it stops before %q, which is entry %d there", want[len(got)], len(got)+1)
	}
	return ""
}

func collect(root string) ([]string, error) {
	var out []string
	for _, dir := range []string{
		filepath.Join(root, ".github", "workflows"),
		filepath.Join(root, ".github", "actions"),
	} {
		if _, err := os.Stat(dir); err != nil {
			continue
		}
		err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !d.IsDir() && (strings.HasSuffix(path, ".yml") || strings.HasSuffix(path, ".yaml")) {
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

func check(path, rel string) (problems []string, pinned int, err error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, 0, err
	}

	inOn := false
	for i, line := range strings.Split(string(b), "\n") {
		lineNo := i + 1

		// Track the top-level `on:` block so that the word appearing inside a
		// script (for instance, in a check that looks for it) is not mistaken
		// for a trigger.
		switch {
		case onBlockRe.MatchString(line):
			inOn = true
			continue
		case inOn && topLevelRe.MatchString(line):
			inOn = false
		}
		if inOn {
			if m := triggerRe.FindStringSubmatch(line); m != nil && m[1] == "pull_request_target" {
				problems = append(problems, fmt.Sprintf(
					"%s:%d: pull_request_target runs untrusted code with a privileged token; use pull_request",
					rel, lineNo))
			}
		}

		m := usesRe.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		ref := strings.Trim(m[1], `"'`)
		switch {
		case strings.HasPrefix(ref, "./"), strings.HasPrefix(ref, "../"):
			// A local composite action in this repository: nothing to pin.
		case strings.HasPrefix(ref, "docker://"):
			if !strings.Contains(ref, "@sha256:") {
				problems = append(problems, fmt.Sprintf(
					"%s:%d: container action %q must be pinned by digest", rel, lineNo, ref))
			}
		case shaRe.MatchString(ref):
			pinned++
		default:
			problems = append(problems, fmt.Sprintf(
				"%s:%d: %q must be pinned to a full 40-character commit SHA, not a tag or branch",
				rel, lineNo, ref))
		}
	}
	return problems, pinned, nil
}

// isWorkflow says whether a file collect found is a workflow rather than a
// composite action, which has no token of its own to set permissions for.
func isWorkflow(root, path string) bool {
	rel, err := filepath.Rel(filepath.Join(root, ".github", "workflows"), path)
	return err == nil && !strings.HasPrefix(rel, "..")
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "actionscheck:", err)
	os.Exit(2)
}
