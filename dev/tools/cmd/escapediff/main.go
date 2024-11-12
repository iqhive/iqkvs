// Command escapediff guards the hot paths against new heap escapes.
//
// It compiles the packages listed in dev/gates/escape.pkgs with the compiler's
// escape analysis diagnostics enabled, keeps only the lines that concern
// functions named in that file, normalises them, and compares the result with
// a committed golden file. A change that makes a hot-path value escape to the
// heap therefore fails the build with a readable diff, rather than showing up
// later as an extra allocation in a benchmark.
//
// Usage:
//
//	go run ./dev/tools/cmd/escapediff --update   # rewrite the golden file
//	go run ./dev/tools/cmd/escapediff --check    # fail on any difference
package main

import (
	"bufio"
	"bytes"
	"flag"
	"fmt"
	"github.com/iqhive/iqkvs/internal/stringutil"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

const (
	pkgsFile   = "dev/gates/escape.pkgs"
	goldenFile = "dev/gates/escape.golden"
)

const goldenHeader = `# Heap escapes on watched paths, recorded by dev/tools/cmd/escapediff.
#
# A "+" line in the CI diff is a value that now reaches the heap and did not
# before: on these paths that is an allocation, and an allocation on a path
# designated zero-allocation blocks a release unconditionally.
#
# Entries here are expected escapes. Constructors that return pointers escape by
# definition, as do the closures behind goroutines, and the copying string
# conversions allocate because copying is what they do. A deferred closure that
# releases something takes what it captures to the heap with it, which is what a
# "moved to heap" line on a local means; that is the price of the release
# happening on the panicking path as well, and it is paid per call on the path
# that defers, never on a read. The unsafe build has no such lines, which is
# precisely what it buys.
#
# Watched packages are listed in dev/gates/escape.pkgs.
# Regenerate with: go run ./dev/tools/cmd/escapediff --update
`

// escapeRe matches the compiler diagnostics that mean a value reached the heap.
var escapeRe = regexp.MustCompile(`(escapes to heap|moved to heap)`)

// posRe strips the line and column from a position, so that adding a comment
// does not produce a spurious difference.
var posRe = regexp.MustCompile(`^(.*?):\d+:\d+:`)

// repoFileRe matches a normalised entry that names a Go file in this
// repository.
var repoFileRe = regexp.MustCompile(`^[^:/][^:]*\.go:`)

func main() {
	var check, update bool
	flag.BoolVar(&check, "check", false, "fail if the observed escapes differ from the golden file")
	flag.BoolVar(&update, "update", false, "rewrite the golden file from the current sources")
	flag.Parse()

	spec, err := readSpec(pkgsFile)
	if err != nil {
		if os.IsNotExist(err) {
			fmt.Println("escapediff: no package list yet; nothing to check")
			return
		}
		fatal(err)
	}
	if len(spec.packages) == 0 {
		fmt.Println("escapediff: package list is empty; nothing to check")
		return
	}

	got, err := analyse(spec)
	if err != nil {
		fatal(err)
	}

	switch {
	case update:
		// The header is written by the tool rather than by hand, so that
		// regenerating the file does not silently delete the explanation of
		// what it is for.
		body := goldenHeader + strings.Join(got, "\n") + "\n"
		if werr := os.WriteFile(goldenFile, []byte(body), 0o644); werr != nil {
			fatal(werr)
		}
		fmt.Printf("escapediff: wrote %s (%d line(s))\n", goldenFile, len(got))
	case check:
		want, rerr := readGolden(goldenFile)
		if rerr != nil {
			fatal(fmt.Errorf("%s is missing; run 'go run ./dev/tools/cmd/escapediff --update'", goldenFile))
		}
		added, removed := diff(want, got)
		if len(added) == 0 && len(removed) == 0 {
			return
		}
		for _, l := range added {
			fmt.Fprintln(os.Stderr, "+ "+l)
		}
		for _, l := range removed {
			fmt.Fprintln(os.Stderr, "- "+l)
		}
		fmt.Fprintf(os.Stderr, `
escapediff: hot-path escape analysis changed (%d added, %d removed).

A "+" line is a value that now reaches the heap and did not before: it will
show up as an allocation. If the change is intended and justified, run
'go run ./dev/tools/cmd/escapediff --update' and explain it in the commit.
`, len(added), len(removed))
		os.Exit(1)
	default:
		for _, l := range got {
			fmt.Println(l)
		}
	}
}

type spec struct {
	packages []string
	funcs    []string
}

// readSpec parses the package list: lines are package patterns, and a line
// beginning with "func " names a function whose diagnostics are kept.
func readSpec(path string) (spec, error) {
	f, err := os.Open(path)
	if err != nil {
		return spec{}, err
	}
	defer f.Close()

	var s spec
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if rest, ok := strings.CutPrefix(line, "func "); ok {
			s.funcs = append(s.funcs, strings.TrimSpace(rest))
			continue
		}
		s.packages = append(s.packages, line)
	}
	return s, sc.Err()
}

func analyse(s spec) ([]string, error) {
	// -gcflags=-m=1 applies to the named packages only. Using all=-m=1 would
	// report on the standard library too, burying this repository's few lines
	// under hundreds that no change here can affect.
	args := append([]string{"build", "-gcflags=-m=1", "-o", os.DevNull}, s.packages...)
	cmd := exec.Command("go", args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("go build: %w: %s", err, stderr.String())
	}

	seen := map[string]bool{}
	for line := range stringutil.SplitSeq(stderr.String(), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || !escapeRe.MatchString(line) {
			continue
		}
		if !s.interesting(line) {
			continue
		}
		n := normalise(line)
		if !ours(n) {
			continue
		}
		seen[n] = true
	}

	out := make([]string, 0, len(seen))
	for l := range seen {
		out = append(out, l)
	}
	sort.Strings(out)
	return out, nil
}

// ours reports whether a normalised diagnostic is about this repository's
// code. A diagnostic from a dependency or the standard library is not
// something a change here can fix, and one with no file position at all
// cannot be located, so neither is watched.
//
// A path outside the checkout cannot identify a file this gate owns.
// Rejecting absolute and parent-relative paths keeps dependency diagnostics
// from being charged to this repository.
func ours(n string) bool {
	if strings.HasPrefix(n, "/") || strings.HasPrefix(n, "../") {
		return false
	}
	return repoFileRe.MatchString(n)
}

// interesting reports whether a diagnostic concerns a watched function. With no
// function filter every escape in the listed packages is watched.
func (s spec) interesting(line string) bool {
	if len(s.funcs) == 0 {
		return true
	}
	for _, f := range s.funcs {
		if strings.Contains(line, f) {
			return true
		}
	}
	return false
}

// normalise drops line and column numbers and the absolute path prefix, so the
// golden file records what escapes, not where the source happens to sit.
func normalise(line string) string {
	line = posRe.ReplaceAllString(line, "$1:")
	if i := strings.Index(line, "/iqkvs/"); i >= 0 {
		line = line[i+len("/iqkvs/"):]
	}
	// The compiler reports files in the package being built as "./x.go" and
	// files in a dependency by full path; strip the prefix so that one file
	// has one spelling however it was reached.
	line = strings.TrimPrefix(line, "./")
	return filepath.ToSlash(line)
}

func readGolden(path string) ([]string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var out []string
	for line := range stringutil.SplitSeq(string(b), "\n") {
		if line = strings.TrimSpace(line); line != "" && !strings.HasPrefix(line, "#") {
			out = append(out, line)
		}
	}
	sort.Strings(out)
	return out, nil
}

func diff(want, got []string) (added, removed []string) {
	w := map[string]bool{}
	for _, l := range want {
		w[l] = true
	}
	g := map[string]bool{}
	for _, l := range got {
		g[l] = true
	}
	for _, l := range got {
		if !w[l] {
			added = append(added, l)
		}
	}
	for _, l := range want {
		if !g[l] {
			removed = append(removed, l)
		}
	}
	sort.Strings(added)
	sort.Strings(removed)
	return added, removed
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "escapediff:", err)
	os.Exit(2)
}
