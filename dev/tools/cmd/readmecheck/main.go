// Command readmecheck verifies that code shown in Markdown came from a file
// that compiles.
//
// A fenced block preceded by a snippet marker must match the referenced file
// exactly, so a README example cannot drift from the code CI builds:
//
//	<!-- snippet:path/to/example.go -->
//	```go
//	...the file's contents...
//	```
//
// An optional region marker limits the comparison to part of the file, between
// lines containing "snippet:begin <name>" and "snippet:end <name>":
//
//	<!-- snippet:path/to/example.go#handler -->
//
// Blocks without a marker are not checked; marking a block is how it becomes
// checked.
//
// Usage:
//
//	go run ./dev/tools/cmd/readmecheck [root]
package main

import (
	"fmt"
	"github.com/iqhive/iqkvs/internal/stringutil"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

var scanned = []string{"README.md", "CONTRIBUTING.md", "docs"}

var (
	snippetRe = regexp.MustCompile(`^<!--\s*snippet:([^\s#]+)(?:#([^\s]+))?\s*-->\s*$`)
	fenceRe   = regexp.MustCompile("^\\s*```")
)

func main() {
	root := "."
	if len(os.Args) > 1 && !strings.HasPrefix(os.Args[1], "-") {
		root = os.Args[1]
	}

	files, err := collect(root)
	if err != nil {
		fatal(err)
	}

	var problems []string
	checked := 0
	for _, f := range files {
		n, probs, cerr := checkFile(root, f)
		if cerr != nil {
			fatal(cerr)
		}
		checked += n
		problems = append(problems, probs...)
	}

	if len(problems) > 0 {
		for _, p := range problems {
			fmt.Fprintln(os.Stderr, p)
		}
		fmt.Fprintf(os.Stderr, "\nreadmecheck: %d snippet(s) do not match their source file\n", len(problems))
		os.Exit(1)
	}
	fmt.Printf("readmecheck: %d snippet(s) match their source\n", checked)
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
		if werr := filepath.WalkDir(p, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !d.IsDir() && strings.HasSuffix(path, ".md") {
				out = append(out, path)
			}
			return nil
		}); werr != nil {
			return nil, werr
		}
	}
	return out, nil
}

func checkFile(root, path string) (int, []string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, nil, err
	}
	rel, _ := filepath.Rel(root, path)
	rel = filepath.ToSlash(rel)

	lines := strings.Split(string(b), "\n")
	var problems []string
	checked := 0

	for i := 0; i < len(lines); i++ {
		m := snippetRe.FindStringSubmatch(lines[i])
		if m == nil {
			continue
		}
		source, region := m[1], m[2]

		// The fence must be the next line, or the line after a blank one.
		j := i + 1
		for j < len(lines) && strings.TrimSpace(lines[j]) == "" {
			j++
		}
		if j >= len(lines) || !fenceRe.MatchString(lines[j]) {
			problems = append(problems, fmt.Sprintf("%s:%d: snippet marker is not followed by a fenced block", rel, i+1))
			continue
		}
		end := j + 1
		for end < len(lines) && !fenceRe.MatchString(lines[end]) {
			end++
		}
		if end >= len(lines) {
			problems = append(problems, fmt.Sprintf("%s:%d: fenced block is never closed", rel, j+1))
			continue
		}
		shown := strings.Join(lines[j+1:end], "\n")

		want, rerr := readSource(filepath.Join(root, source), region)
		if rerr != nil {
			problems = append(problems, fmt.Sprintf("%s:%d: %v", rel, i+1, rerr))
			continue
		}
		if strings.TrimRight(shown, "\n") != strings.TrimRight(want, "\n") {
			problems = append(problems, fmt.Sprintf(
				"%s:%d: block does not match %s%s; copy the file's contents into the block",
				rel, j+1, source, regionSuffix(region)))
			continue
		}
		checked++
		i = end
	}
	return checked, problems, nil
}

func regionSuffix(region string) string {
	if region == "" {
		return ""
	}
	return " region " + region
}

func readSource(path, region string) (string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("snippet source: %w", err)
	}
	if region == "" {
		return string(b), nil
	}
	var (
		out    []string
		inside bool
		seen   bool
	)
	for line := range stringutil.SplitSeq(string(b), "\n") {
		switch {
		case marks(line, "snippet:begin", region):
			inside, seen = true, true
			continue
		case marks(line, "snippet:end", region):
			inside = false
			continue
		}
		if inside {
			out = append(out, line)
		}
	}
	if !seen {
		return "", fmt.Errorf("snippet source %s has no region %q", path, region)
	}
	return strings.Join(out, "\n"), nil
}

// marks reports whether a line is the given marker for exactly this region.
//
// The name has to end where the line does, because a substring match reads
// "snippet:begin typedAndScoped" as the beginning of the region named "typed"
// and then compares a block against the wrong lines: one region silently
// standing in for another is the failure this whole tool exists to prevent,
// and it was in the tool.
func marks(line, marker, region string) bool {
	i := strings.Index(line, marker+" ")
	if i < 0 {
		return false
	}
	return strings.TrimSpace(line[i+len(marker)+1:]) == region
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "readmecheck:", err)
	os.Exit(2)
}
