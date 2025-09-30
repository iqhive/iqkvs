// Command lockstep checks module compatibility without workspace substitution.
//
// A workspace can hide API drift by substituting a local root for an older
// declared requirement. Each module must therefore build against the root
// version it actually declares with the workspace disabled.
//
// Tagged roots come from the object database. Pre-tag checks use an explicit
// local root so dependency resolution need not fetch a version that does not
// exist yet. Isolated tidiness checks also prevent the workspace from supplying
// indirect requirements missing from a module's own graph.
//
// Usage:
//
//	go run ./dev/release/cmd/lockstep
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/iqhive/iqkvs/internal/sequtil"
)

// rootPath is the root module's import path, which every other module in the
// repository requires by version.
const rootPath = "github.com/iqhive/iqkvs"

// neverReleased are the module directories that exist for development and are
// excluded from release manifests. They still have to agree about the root
// version, because they are built against this tree like everything else, but
// there is no published module for them to be built outside the workspace as.
var neverReleased = []string{"dev", "examples"}

type manifest struct {
	Root    string                   `json:"root"`
	Modules map[string]manifestEntry `json:"modules"`
}

// manifestEntry is the part of a compatibility.json entry this gate reads. The
// manifest carries more, the tier among it; these are the fields a module's own
// go.mod is in a position to contradict.
type manifestEntry struct {
	Path         string `json:"path"`
	RequiresRoot string `json:"requires_root"`
}

// module is what a go.mod says about itself and about the root.
type module struct {
	// dir is the module's directory relative to the repository root, in slash
	// form, so that it reads the same as a manifest key.
	dir string
	// path is the module's own import path.
	path string
	// rootVersion is the version it requires the root module at, empty when it
	// does not require the root at all.
	rootVersion string
	// rootReplaced records a replace directive pointing at the root, which a
	// published module may not carry.
	rootReplaced bool
	// released is false for the development-only modules.
	released bool
}

type version struct {
	major, minor, patch int
	pre                 string
}

func main() {
	var root string
	flag.StringVar(&root, "root", ".", "repository root")
	flag.Parse()

	problems, notes, err := run(root)
	for _, n := range notes {
		fmt.Println("lockstep:", n)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "lockstep:", err)
		os.Exit(1)
	}
	if len(problems) > 0 {
		for _, p := range problems {
			fmt.Fprintln(os.Stderr, "  "+p)
		}
		fmt.Fprintf(os.Stderr, `
lockstep: the modules, the manifest and the root tag do not agree.

Set every module's root requirement to the version being released and
regenerate the manifest:

    go mod edit -require=github.com/iqhive/iqkvs@vX.Y.Z  # in each module requiring the root
    go run ./dev/release/cmd/compat
`)
		os.Exit(1)
	}
	fmt.Println("lockstep: every module and every manifest entry names the root version being released, and every released module builds and is tidy without the workspace")
}

func run(root string) (problems, notes []string, err error) {
	man, err := readManifest(root)
	if err != nil {
		return nil, nil, err
	}
	mods, err := modules(root)
	if err != nil {
		return nil, nil, err
	}

	problems = append(problems, checkVersions(man.Root, mods)...)
	problems = append(problems, checkManifest(man, mods)...)
	if len(problems) > 0 {
		return problems, nil, nil
	}

	tags, err := rootTags(root)
	if err != nil {
		return nil, nil, err
	}
	source, note, err := rootSource(root, man.Root, tags)
	if err != nil {
		return []string{err.Error()}, nil, nil
	}
	notes = append(notes, note)
	if source.cleanup != nil {
		defer source.cleanup()
	}

	for _, m := range mods {
		if !m.released {
			continue
		}
		if ps := build(root, m, source.dir); len(ps) > 0 {
			problems = append(problems, ps...)
			continue
		}
		notes = append(notes, fmt.Sprintf("%s builds and is tidy against the root at %s", m.dir, man.Root))
	}
	sort.Strings(problems)
	return problems, notes, nil
}

func readManifest(root string) (manifest, error) {
	var m manifest
	b, err := os.ReadFile(filepath.Join(root, "compatibility.json"))
	if err != nil {
		return m, fmt.Errorf("reading the compatibility manifest: %w", err)
	}
	if err := json.Unmarshal(b, &m); err != nil {
		return m, fmt.Errorf("parsing the compatibility manifest: %w", err)
	}
	if m.Root == "" {
		return m, errors.New("the compatibility manifest names no root version")
	}
	return m, nil
}

// checkVersions is the whole point of the gate stated in one place: every
// module built against this tree names the version this tree is released at.
func checkVersions(manifestRoot string, mods []module) []string {
	var problems []string
	for _, m := range mods {
		if m.rootVersion == "" {
			continue
		}
		if m.rootVersion != manifestRoot {
			problems = append(problems, fmt.Sprintf(
				"%s requires the root module at %s, but the manifest releases the root at %s; "+
					"the module is built against this tree and would resolve against a different one",
				m.dir, m.rootVersion, manifestRoot))
		}
		if m.rootReplaced && m.released {
			problems = append(problems,
				m.dir+" replaces the root module, so it would build only inside this repository")
		}
	}
	sort.Strings(problems)
	return problems
}

// checkManifest catches a module that joined the workspace without joining the
// manifest, which is how a driver comes to be released with nothing recording
// what it was tested against, and it holds each entry to the module it is
// about.
//
// Each entry must agree with both the module declaration and the manifest
// root. Comparing only the top-level root would leave per-module drift
// undetected.
func checkManifest(man manifest, mods []module) []string {
	var problems []string
	listed := map[string]bool{}
	for dir := range man.Modules {
		listed[dir] = true
	}
	for _, m := range mods {
		if !m.released {
			continue
		}
		switch {
		case !listed[m.dir]:
			problems = append(problems, m.dir+" is a releasable module and the compatibility manifest does not list it")
		default:
			problems = append(problems, checkEntry(man, m)...)
		}
		// A moved module must keep its directory and published import path in
		// agreement or consumers would resolve a different package.
		if want := rootPath + "/" + m.dir; m.path != want {
			problems = append(problems, fmt.Sprintf(
				"%s/go.mod declares the module path %s, and its directory says it should be %s",
				m.dir, m.path, want))
		}
		delete(listed, m.dir)
	}
	for dir := range listed {
		problems = append(problems, "the compatibility manifest lists "+dir+", which is not a module in this tree")
	}
	sort.Strings(problems)
	return problems
}

// checkEntry holds one manifest entry to the module it describes.
//
// Three disagreements are possible and each publishes a different lie. An entry
// with no root version records nothing about what the module was tested with.
// An entry naming a version other than the one the manifest releases describes
// a set whose parts were never together. An entry that disagrees with the
// module's own go.mod names a combination that was not the one built here,
// which is the case a reader produced by hand to show that this gate had never
// looked.
func checkEntry(man manifest, m module) []string {
	entry := man.Modules[m.dir]
	switch {
	case entry.RequiresRoot == "":
		return []string{fmt.Sprintf(
			"the compatibility manifest lists %s with no root version, so nothing records which root it was tested against",
			m.dir)}
	case entry.RequiresRoot != man.Root:
		return []string{fmt.Sprintf(
			"the compatibility manifest lists %s as requiring the root at %s and releases the root at %s; "+
				"the manifest is the record of one set tested together, and these are two",
			m.dir, entry.RequiresRoot, man.Root)}
	case m.rootVersion != "" && entry.RequiresRoot != m.rootVersion:
		return []string{fmt.Sprintf(
			"the compatibility manifest says %s requires the root at %s and %s/go.mod requires it at %s; "+
				"the manifest would publish a combination this tree never built",
			m.dir, entry.RequiresRoot, m.dir, m.rootVersion)}
	}
	return nil
}

// modules reads every go.mod in the tree except the synthetic consumer's, which
// is deliberately outside the workspace and carries a replace of its own.
func modules(root string) ([]module, error) {
	var dirs []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch d.Name() {
			case ".git", "node_modules", "testdata":
				return fs.SkipDir
			}
			// Match the go command's "./..." walk so hidden checkouts
			// and caches cannot add files from another tree.
			if path != root && strings.HasPrefix(d.Name(), ".") {
				return fs.SkipDir
			}
			return nil
		}
		if d.Name() != "go.mod" {
			return nil
		}
		rel, _ := filepath.Rel(root, filepath.Dir(path))
		rel = filepath.ToSlash(rel)
		if !strings.HasPrefix(rel, "dev/consumer/") {
			dirs = append(dirs, rel)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(dirs)

	out := make([]module, 0, len(dirs))
	for _, rel := range dirs {
		edit, eerr := stdout(filepath.Join(root, rel), "go", "mod", "edit", "-json")
		if eerr != nil {
			return nil, fmt.Errorf("reading %s/go.mod: %w", rel, eerr)
		}
		m, perr := parseGoMod(rel, edit)
		if perr != nil {
			return nil, perr
		}
		out = append(out, m)
	}
	return out, nil
}

// parseGoMod reads the machine-readable form of a go.mod rather than the file,
// because the requirement this gate is about can be written several ways and
// only the go command knows which of them a build will see.
func parseGoMod(rel string, edit []byte) (module, error) {
	m := module{dir: rel, released: releasable(rel)}
	var doc struct {
		Module  struct{ Path string }
		Require []struct {
			Path    string
			Version string
		}
		Replace []struct {
			Old struct{ Path string }
		}
	}
	if err := json.Unmarshal(edit, &doc); err != nil {
		return m, fmt.Errorf("parsing %s/go.mod: %w", rel, err)
	}
	m.path = doc.Module.Path
	for _, r := range doc.Require {
		if r.Path == rootPath {
			m.rootVersion = r.Version
		}
	}
	for _, r := range doc.Replace {
		if r.Old.Path == rootPath {
			m.rootReplaced = true
		}
	}
	return m, nil
}

func releasable(rel string) bool {
	if rel == "." {
		return false
	}
	for _, n := range neverReleased {
		if rel == n || strings.HasPrefix(rel, n+"/") {
			return false
		}
	}
	return true
}

// rootTree is where a build finds the root module, and how to put it back.
type rootTree struct {
	dir     string
	cleanup func()
}

// rootSource decides which tree the modules are built against. A version that
// is already tagged is read out of the object store, so that the gate compares
// the modules with the root as published rather than with the root as it is
// being edited. A version that is not yet tagged is this working tree, which is
// what a release in progress means; anything else is a version nobody can build
// against.
func rootSource(root, want string, tags []string) (rootTree, string, error) {
	for _, t := range tags {
		if t == want {
			dir, err := archive(root, want)
			if err != nil {
				return rootTree{}, "", err
			}
			return dir, fmt.Sprintf("the root at %s is tagged, so the modules are built against that tree", want), nil
		}
	}
	wv, err := parseVersion(want)
	if err != nil {
		return rootTree{}, "", fmt.Errorf("the manifest's root version %q is not a semantic version", want)
	}
	for _, t := range tags {
		tv, perr := parseVersion(t)
		if perr == nil && !less(tv, wv) {
			return rootTree{}, "", fmt.Errorf(
				"the manifest releases the root at %s, which is not tagged and is not newer than the existing tag %s",
				want, t)
		}
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		return rootTree{}, "", err
	}
	return rootTree{dir: abs},
		fmt.Sprintf("the root at %s is not tagged yet, so the modules are built against this working tree", want),
		nil
}

// archive materialises a tagged tree without touching the repository. A
// worktree or a checkout would move the tree four other agents are working in;
// piping the archive out does not.
func archive(root, tag string) (rootTree, error) {
	dir, err := os.MkdirTemp("", "iqkvs-lockstep-")
	if err != nil {
		return rootTree{}, err
	}
	cleanup := func() { _ = os.RemoveAll(dir) }

	git := exec.Command("git", "archive", "--format=tar", tag)
	git.Dir = root
	tarCmd := exec.Command("tar", "-x", "-C", dir)
	pipe, err := git.StdoutPipe()
	if err != nil {
		cleanup()
		return rootTree{}, err
	}
	tarCmd.Stdin = pipe
	tarCmd.Stderr = os.Stderr
	git.Stderr = os.Stderr
	if err := git.Start(); err != nil {
		cleanup()
		return rootTree{}, err
	}
	if err := tarCmd.Run(); err != nil {
		cleanup()
		return rootTree{}, fmt.Errorf("extracting the root at %s: %w", tag, err)
	}
	if err := git.Wait(); err != nil {
		cleanup()
		return rootTree{}, fmt.Errorf("reading the root at %s: %w", tag, err)
	}
	return rootTree{dir: dir, cleanup: cleanup}, nil
}

// build compiles one module outside the workspace against a given root tree.
//
// The requirement in the module's own go.mod is left exactly as it is, because
// it is the thing under test; the root is supplied through an alternate go.mod
// held outside the tree, so that nothing here writes a file anybody could
// commit by accident.
func build(root string, m module, rootDir string) []string {
	dir := filepath.Join(root, m.dir)

	scratch, err := os.MkdirTemp("", "iqkvs-lockstep-mod-")
	if err != nil {
		return []string{m.dir + ": " + err.Error()}
	}
	defer func() { _ = os.RemoveAll(scratch) }()

	gomod, err := os.ReadFile(filepath.Join(dir, "go.mod"))
	if err != nil {
		return []string{m.dir + ": " + err.Error()}
	}
	alt := filepath.Join(scratch, "lockstep.mod")
	body := string(gomod) + fmt.Sprintf("\nreplace %s => %s\n", rootPath, rootDir)
	// Resolve sibling modules to the same tree in this isolated check.
	// Tidy can inspect tests of imported packages and reach siblings that
	// are absent from this module's direct requirements. Local resolution
	// avoids mixing released siblings with changes under review.
	var replaces strings.Builder
	for _, path := range siblings(root) {
		if path == m.path {
			continue
		}
		// Absolute, because a replacement without a version must be a
		// directory path and the go tool will not take a bare relative one.
		at, aerr := filepath.Abs(filepath.Join(root, strings.TrimPrefix(path, rootPath+"/")))
		if aerr != nil {
			return []string{m.dir + ": " + aerr.Error()}
		}
		fmt.Fprintf(&replaces, "replace %s => %s\n", path, at)
	}
	body += replaces.String()
	if err := os.WriteFile(alt, []byte(body), 0o644); err != nil {
		return []string{m.dir + ": " + err.Error()}
	}
	// Local replacements do not need repository-module checksums. Keeping
	// published-version sums in this isolated copy would make the local and
	// network-resolved tidiness checks disagree about otherwise identical inputs.
	if sum, rerr := os.ReadFile(filepath.Join(dir, "go.sum")); rerr == nil {
		if err := os.WriteFile(filepath.Join(scratch, "lockstep.sum"), withoutRepositorySums(sum), 0o644); err != nil {
			return []string{m.dir + ": " + err.Error()}
		}
	}

	var problems []string
	if out, berr := combined(dir, "go", "build", "-modfile="+alt, "./..."); berr != nil {
		problems = append(problems, fmt.Sprintf("%s does not build against the root at the version it requires:\n%s",
			m.dir, indent(string(out))))
		return problems
	}
	if out, terr := combined(dir, "go", "mod", "tidy", "-modfile="+alt, "-diff"); terr != nil {
		problems = append(problems, fmt.Sprintf(
			"%s/go.mod or go.sum is not what the module needs on its own; the workspace is supplying the difference:\n%s",
			m.dir, indent(string(out))))
	}
	return problems
}

// withoutRepositorySums returns a go.sum without the lines for this
// repository's own modules, the root and every module under its path.
func withoutRepositorySums(sum []byte) []byte {
	var b strings.Builder

	advance, finish := sequtil.Pull(strings.
		SplitSeq(string(sum), "\n"))
	defer finish()
	for {
		line, available := advance()
		if !available {
			break
		}

		path, _, _ := strings.Cut(line, " ")
		if path == rootPath || strings.HasPrefix(path, rootPath+"/") {
			continue
		}
		if line != "" {
			b.WriteString(line)
			b.WriteString("\n")
		}

	}
	finish()

	return []byte(b.String())
}

// siblings are every module of this repository other than the root, by module
// path.
//
// Walked from disk rather than read from a go.mod, because what needs replacing
// is not only what a module requires: `go mod tidy` reads the tests of the
// packages a module imports, so it can reach a module the go.mod has no line
// for.
func siblings(root string) []string {
	var out []string
	_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			switch d.Name() {
			case ".git", "bin", "site", "node_modules":
				return fs.SkipDir
			}
			// Match the go command's "./..." walk so hidden checkouts
			// and caches cannot add files from another tree.
			if path != root && strings.HasPrefix(d.Name(), ".") {
				return fs.SkipDir
			}
			return nil
		}
		if d.Name() != "go.mod" {
			return nil
		}
		rel, rerr := filepath.Rel(root, filepath.Dir(path))
		if rerr != nil || rel == "." {
			return nil
		}
		dir := filepath.ToSlash(rel)
		// The development module and its consumers are not released and
		// nothing requires them.
		if dir == "dev" || strings.HasPrefix(dir, "dev/") {
			return nil
		}
		out = append(out, rootPath+"/"+dir)
		return nil
	})
	sort.Strings(out)
	return out
}

func indent(s string) string {
	s = strings.TrimRight(s, "\n")
	if s == "" {
		return "    (no output)"
	}
	return "    " + strings.ReplaceAll(s, "\n", "\n    ")
}

func rootTags(root string) ([]string, error) {
	out, err := stdout(root, "git", "tag", "--list", "v*")
	if err != nil {
		return nil, nil // not a git repository, or no tags yet
	}
	var tags []string

	advance2, finish2 := sequtil.Pull(strings.
		SplitSeq(strings.TrimSpace(string(out)), "\n"))
	defer finish2()
	for {
		line, available2 := advance2()
		if !available2 {
			break
		}

		if line = strings.TrimSpace(line); line != "" && !strings.Contains(line, "/") {
			tags = append(tags, line)
		}

	}
	finish2()

	sort.Strings(tags)
	return tags, nil
}

var versionRe = regexp.MustCompile(`^v(\d+)\.(\d+)\.(\d+)(-[0-9A-Za-z.-]+)?$`)

func parseVersion(s string) (version, error) {
	m := versionRe.FindStringSubmatch(s)
	if m == nil {
		return version{}, fmt.Errorf("%q is not a semantic version", s)
	}
	var v version
	v.major, _ = strconv.Atoi(m[1])
	v.minor, _ = strconv.Atoi(m[2])
	v.patch, _ = strconv.Atoi(m[3])
	v.pre = m[4]
	return v, nil
}

func less(a, b version) bool {
	switch {
	case a.major != b.major:
		return a.major < b.major
	case a.minor != b.minor:
		return a.minor < b.minor
	case a.patch != b.patch:
		return a.patch < b.patch
	case a.pre == b.pre:
		return false
	case a.pre != "" && b.pre == "":
		return true // a pre-release precedes its release
	case a.pre == "" && b.pre != "":
		return false
	default:
		return a.pre < b.pre
	}
}

// combined runs a command with the workspace switched off and returns
// everything it said, because the reason a build failed is in its output and a
// gate that hides it sends the reader back to reproduce it by hand.
func combined(dir, name string, args ...string) ([]byte, error) {
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off")
	return cmd.CombinedOutput()
}

// stdout runs a command whose output is parsed rather than read, so anything
// the command wrote to the error stream must be kept out of it.
func stdout(dir, name string, args ...string) ([]byte, error) {
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off")
	out, err := cmd.Output()
	if err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) && len(ee.Stderr) > 0 {
			return nil, fmt.Errorf("%w: %s", err, strings.TrimSpace(string(ee.Stderr)))
		}
		return nil, err
	}
	return out, nil
}
