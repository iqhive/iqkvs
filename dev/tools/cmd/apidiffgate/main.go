// Command apidiffgate holds every released package's exported surface to the
// surface it was released with.
//
// the API contract says apidiff blocks breaks. What this compares is the tree
// against the commit a release was cut from: the packages of every module
// the compatibility manifest listed at that commit, loaded from both sides
// with the compiler's own export data and compared with
// golang.org/x/exp/apidiff. An incompatible change is a failure unless
// dev/gates/apidiff.txt lists it.
//
// That file is the baseline, and it is text on purpose. The first line names
// the release commit, and every other line is one incompatible change that
// somebody has accepted since it. Before v1 a break is allowed and has to be
// deliberate, so a commit that breaks a signature also regenerates the file
// with --update, and the break is a line in the diff a reviewer reads rather
// than a binary baseline that changed or a surprise at v1. A listed change
// that no longer happens is stale and fails as well, so the file never
// accumulates excuses for things that were put back. When the next release is
// cut, the commit on the first line moves and the list empties.
//
// Before the first release the line reads "# baseline none": nothing has been
// released, so nothing can be broken, and the gate says so and passes. The
// release process moves the line to the first release's commit once it is
// tagged.
//
// Usage:
//
//	go run ./dev/tools/cmd/apidiffgate             # check
//	go run ./dev/tools/cmd/apidiffgate --update    # accept the current changes
package main

import (
	"archive/tar"
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"go/importer"
	"go/token"
	"go/types"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/exp/apidiff"
)

// baselinePath is the accepted-changes file, relative to the repository root.
const baselinePath = "dev/gates/apidiff.txt"

// baselineMarker begins the line that names the release commit.
const baselineMarker = "# baseline "

// noRelease is the baseline before anything has been released.
const noRelease = "none"

func main() {
	update := flag.Bool("update", false, "write the current incompatible changes to "+baselinePath)
	flag.Parse()
	if err := run(*update); err != nil {
		fmt.Fprintln(os.Stderr, "apidiffgate:", err)
		os.Exit(1)
	}
}

func run(update bool) error {
	rev, accepted, err := readBaseline(baselinePath)
	if err != nil {
		return err
	}
	if rev == noRelease {
		fmt.Printf("apidiffgate: nothing has been released yet (%s names no release commit), so no change can break a caller\n",
			baselinePath)
		return nil
	}
	found, compared, err := compare(rev)
	if err != nil {
		return err
	}
	if update {
		return writeBaseline(baselinePath, rev, found)
	}
	added, stale := judge(found, accepted)
	for _, c := range added {
		fmt.Fprintln(os.Stderr, "+ "+c)
	}
	for _, c := range stale {
		fmt.Fprintln(os.Stderr, "- "+c)
	}
	if len(added) > 0 || len(stale) > 0 {
		return fmt.Errorf(`%d incompatible change(s) not in %s and %d listed there that no longer happen.

A "+" line is a change to a released package's exported surface that breaks a
caller written against the release at %s. Before v1 a break is allowed and must
be deliberate: if this one is, run 'go run ./dev/tools/cmd/apidiffgate --update'
and say why in the commit. A "-" line is an accepted break that was put back,
and --update removes it`, len(added), baselinePath, len(stale), rev)
	}
	fmt.Printf("apidiffgate: %d released package(s) compatible with %s, less %d accepted change(s)\n",
		compared, rev, len(accepted))
	return nil
}

// judge returns the changes found that are not accepted, and the accepted
// ones that were not found.
func judge(found, accepted []string) (added, stale []string) {
	for _, c := range found {
		if !slices.Contains(accepted, c) {
			added = append(added, c)
		}
	}
	for _, c := range accepted {
		if !slices.Contains(found, c) {
			stale = append(stale, c)
		}
	}
	return added, stale
}

func readBaseline(path string) (string, []string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", nil, err
	}
	var rev string
	var accepted []string
	for line := range strings.SplitSeq(string(b), "\n") {
		switch {
		case strings.HasPrefix(line, baselineMarker):
			rev = strings.TrimSpace(strings.TrimPrefix(line, baselineMarker))
		case line == "" || strings.HasPrefix(line, "#"):
		default:
			accepted = append(accepted, line)
		}
	}
	if rev == "" {
		return "", nil, fmt.Errorf("%s names no release commit on a %q line", path, strings.TrimSpace(baselineMarker))
	}
	if rev == noRelease && len(accepted) > 0 {
		return "", nil, fmt.Errorf("%s accepts %d change(s) with no release to have changed from", path, len(accepted))
	}
	return rev, accepted, nil
}

func writeBaseline(path, rev string, changes []string) error {
	var b strings.Builder
	b.WriteString("# Incompatible changes to released packages, accepted since the release\n")
	b.WriteString("# commit below. Written by 'go run ./dev/tools/cmd/apidiffgate --update';\n")
	b.WriteString("# a commit that adds a line says why in its message.\n")
	b.WriteString(baselineMarker + rev + "\n")
	for _, c := range changes {
		b.WriteString(c + "\n")
	}
	return os.WriteFile(path, []byte(b.String()), 0o644)
}

// compare lists every incompatible change between the release commit and the
// tree, one line each, sorted, and how many released packages it read.
func compare(rev string) ([]string, int, error) {
	old, err := os.MkdirTemp("", "iqkvs-apidiff-")
	if err != nil {
		return nil, 0, err
	}
	defer os.RemoveAll(old)
	if err := extract(rev, old); err != nil {
		return nil, 0, fmt.Errorf("extracting %s: %w", rev, err)
	}
	modules, err := releasedModules(old)
	if err != nil {
		return nil, 0, err
	}
	var out []string
	compared := 0
	for _, mod := range modules {
		oldPkgs, err := load(filepath.Join(old, mod))
		if err != nil {
			return nil, 0, fmt.Errorf("loading %s at %s: %w", mod, rev, err)
		}
		newPkgs := map[string]*types.Package{}
		if _, statErr := os.Stat(filepath.Join(mod, "go.mod")); statErr == nil {
			newPkgs, err = load(mod)
			if err != nil {
				return nil, 0, fmt.Errorf("loading %s: %w", mod, err)
			}
		}
		compared += len(oldPkgs)
		out = append(out, diff(mod, oldPkgs, newPkgs)...)
	}
	slices.Sort(out)
	return out, compared, nil
}

// diff compares one module's packages.
func diff(mod string, oldPkgs, newPkgs map[string]*types.Package) []string {
	var out []string
	paths := make([]string, 0, len(oldPkgs))
	for p := range oldPkgs {
		paths = append(paths, p)
	}
	slices.Sort(paths)
	for _, path := range paths {
		n, ok := newPkgs[path]
		if !ok {
			out = append(out, fmt.Sprintf("%s: %s: the package was removed", mod, path))
			continue
		}
		for _, c := range apidiff.Changes(oldPkgs[path], n).Changes {
			if !c.Compatible {
				out = append(out, fmt.Sprintf("%s: %s: %s", mod, path, c.Message))
			}
		}
	}
	return out
}

// extract writes the tree at rev into dir, with git archive, so that nothing
// about the working tree or its worktrees changes.
func extract(rev, dir string) error {
	cmd := exec.Command("git", "archive", "--format=tar", rev)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	tr := tar.NewReader(bufio.NewReader(pipe))
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		target := filepath.Join(dir, filepath.FromSlash(h.Name))
		if !strings.HasPrefix(target, filepath.Clean(dir)+string(os.PathSeparator)) {
			return fmt.Errorf("the archive names a path outside its root: %s", h.Name)
		}
		switch h.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0o755); err != nil {
				return err
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return err
			}
			f, err := os.Create(target)
			if err != nil {
				return err
			}
			if _, err := io.Copy(f, tr); err != nil {
				_ = f.Close()
				return err
			}
			if err := f.Close(); err != nil {
				return err
			}
		}
	}
	if err := cmd.Wait(); err != nil {
		return fmt.Errorf("%w: %s", err, strings.TrimSpace(stderr.String()))
	}
	return nil
}

// releasedModules lists the module directories the release commit's
// compatibility manifest named, the root among them.
func releasedModules(root string) ([]string, error) {
	b, err := os.ReadFile(filepath.Join(root, "compatibility.json"))
	if err != nil {
		return nil, err
	}
	var manifest struct {
		Modules map[string]json.RawMessage `json:"modules"`
	}
	if err := json.Unmarshal(b, &manifest); err != nil {
		return nil, err
	}
	out := []string{"."}
	for dir := range manifest.Modules {
		out = append(out, dir)
	}
	slices.Sort(out)
	return out, nil
}

// load type-checks nothing itself: it asks the go command for the export data
// of every package the module holds and every package they import, and reads
// the module's own exported, non-internal, non-main packages from it with the
// standard library's importer.
func load(dir string) (map[string]*types.Package, error) {
	cmd := exec.Command("go", "list", "-e", "-export", "-deps",
		"-f", "{{.ImportPath}}\t{{.Export}}\t{{.Name}}\t{{.Module}}\t{{if .DepOnly}}dep{{end}}\t{{if .Error}}{{.Error.Err}}{{end}}", "./...")
	cmd.Dir = dir
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("%w: %s", err, strings.TrimSpace(stderr.String()))
	}
	exports := map[string]string{}
	var own []string
	// Only newlines are trimmed. The last two fields are empty for most
	// packages, and -deps lists a module's own packages last, so trimming
	// whitespace would cut the last line short and lose the one package a
	// single-package module has.
	for line := range strings.SplitSeq(strings.TrimRight(string(out), "\n"), "\n") {
		f := strings.Split(line, "\t")
		if len(f) != 6 {
			if line != "" {
				return nil, fmt.Errorf("go list printed a line this does not read: %q", line)
			}
			continue
		}
		path, export, name, dep, perr := f[0], f[1], f[2], f[4], f[5]
		if perr != "" {
			return nil, fmt.Errorf("%s: %s", path, perr)
		}
		exports[path] = export
		if dep == "" && name != "main" && !internal(path) {
			own = append(own, path)
		}
	}
	fset := token.NewFileSet()
	imp := importer.ForCompiler(fset, "gc", func(path string) (io.ReadCloser, error) {
		file, ok := exports[path]
		if !ok || file == "" {
			return nil, fmt.Errorf("no export data for %s", path)
		}
		return os.Open(file)
	})
	pkgs := map[string]*types.Package{}
	for _, path := range own {
		p, err := imp.Import(path)
		if err != nil {
			return nil, err
		}
		pkgs[path] = p
	}
	return pkgs, nil
}

// internal reports whether a package is one no other module may import, whose
// surface is therefore nobody's contract.
func internal(path string) bool {
	return strings.HasSuffix(path, "/internal") || strings.Contains(path, "/internal/") ||
		strings.Contains(path, "/testdata/")
}
