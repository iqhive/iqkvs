// Command tagcheck validates a release tag before anything is published.
//
// This repository tags modules independently: `v1.2.3` for the root and
// `driver/redis/v1.2.3` for a nested module. That flexibility makes several
// mistakes possible which a person cannot reliably catch by eye: tagging a
// directory that is not a module, tagging a module whose declared path does not
// match its directory, moving backwards in version on a line or starting a line
// below one already released, or tagging a nested module whose requirement on
// the root points at a version that was never tagged, so that the published
// module does not resolve for anyone.
//
// Usage:
//
//	go run ./dev/release/cmd/tagcheck -tag driver/redis/v0.3.0
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

var (
	// A tag is an optional directory prefix followed by a semantic version.
	tagRe = regexp.MustCompile(`^(?:(.+)/)?v(\d+)\.(\d+)\.(\d+)(-[0-9A-Za-z.-]+)?$`)
	// Modules that are development-only and are never released.
	neverTagged = []string{"dev", "examples"}
)

type version struct {
	major, minor, patch int
	pre                 string
}

func main() {
	var (
		tag      string
		root     string
		printing bool
	)
	flag.StringVar(&tag, "tag", "", "tag to validate, for example driver/redis/v0.3.0 (required without -plan)")
	flag.StringVar(&root, "root", ".", "repository root")
	flag.BoolVar(&printing, "plan", false,
		"print the order this release's tags are cut in, and what each step leaves the next one able to do")
	flag.Parse()

	if printing {
		report, err := plan(root)
		if err != nil {
			fmt.Fprintln(os.Stderr, "tagcheck:", err)
			os.Exit(1)
		}
		fmt.Print(report)
		return
	}
	if tag == "" {
		fmt.Fprintln(os.Stderr, "tagcheck: -tag is required")
		os.Exit(2)
	}
	if err := check(root, tag); err != nil {
		fmt.Fprintln(os.Stderr, "tagcheck:", err)
		os.Exit(1)
	}
	fmt.Printf("tagcheck: %s is valid\n", tag)
}

func check(root, tag string) error {
	dir, v, err := parseTag(tag)
	if err != nil {
		return err
	}

	// Policy first: whether a directory may be tagged at all does not depend
	// on whether it currently holds a module.
	for _, n := range neverTagged {
		if dir == n || strings.HasPrefix(dir, n+"/") {
			return fmt.Errorf("the %s module is development-only and is never tagged", n)
		}
	}

	modDir := filepath.Join(root, dir)
	if _, serr := os.Stat(filepath.Join(modDir, "go.mod")); serr != nil {
		return fmt.Errorf("%q is not a module directory: no go.mod in %s", dir, modDir)
	}

	path, err := modulePath(modDir)
	if err != nil {
		return err
	}
	want := "github.com/iqhive/iqkvs"
	if dir != "." {
		want += "/" + dir
	}
	// A module at v2 or above carries the major version in its path.
	if v.major >= 2 {
		want += fmt.Sprintf("/v%d", v.major)
	}
	if path != want {
		return fmt.Errorf("tag %s implies module path %s, but %s/go.mod declares %s", tag, want, dir, path)
	}

	if err := checkMonotonic(root, dir, v, tag); err != nil {
		return err
	}
	if err := checkRootRequirement(root, dir); err != nil {
		return err
	}
	return checkManifest(root, dir, tag)
}

// checkManifest refuses a tag that the compatibility manifest does not describe.
//
// The manifest is the record of which versions were tested as a set, and a tag
// cut against a manifest naming a different root version publishes a set nobody
// tested. For the root itself that means the tag and the manifest's root
// version are the same string; for a nested module it means the root version
// that module requires is the one the manifest releases, which is what makes
// the set a set.
//
// A tree with no manifest at all is left alone here, because compat --check is
// what refuses that and it runs inside make verify, which the release gate runs
// before this.
func checkManifest(root, dir, tag string) error {
	b, err := os.ReadFile(filepath.Join(root, "compatibility.json"))
	if err != nil {
		return nil
	}
	var m struct {
		Root    string `json:"root"`
		Modules map[string]struct {
			RequiresRoot string `json:"requires_root"`
		} `json:"modules"`
	}
	if err := json.Unmarshal(b, &m); err != nil {
		return fmt.Errorf("reading compatibility.json: %w", err)
	}
	if m.Root == "" {
		return nil
	}
	if dir == "." {
		if tag != m.Root {
			return fmt.Errorf("tag %s does not match the root version the compatibility manifest releases, %s", tag, m.Root)
		}
		return nil
	}
	entry, ok := m.Modules[dir]
	if !ok {
		return fmt.Errorf("the compatibility manifest does not list %s, so nothing records what this tag was tested against", dir)
	}
	if entry.RequiresRoot != "" && entry.RequiresRoot != m.Root {
		return fmt.Errorf(
			"%s requires the root module at %s and the manifest releases the root at %s; "+
				"a tag cut here would publish a combination nobody tested",
			dir, entry.RequiresRoot, m.Root)
	}
	return nil
}

func parseTag(tag string) (dir string, v version, err error) {
	m := tagRe.FindStringSubmatch(tag)
	if m == nil {
		return "", version{}, fmt.Errorf("%q is not a valid tag; expected [<module-dir>/]vMAJOR.MINOR.PATCH", tag)
	}
	dir = m[1]
	if dir == "" {
		dir = "."
	}
	v.major, _ = strconv.Atoi(m[2])
	v.minor, _ = strconv.Atoi(m[3])
	v.patch, _ = strconv.Atoi(m[4])
	v.pre = m[5]
	return dir, v, nil
}

func modulePath(dir string) (string, error) {
	out, err := run(dir, "go", "list", "-m")
	if err != nil {
		return "", fmt.Errorf("reading module path in %s: %w", dir, err)
	}
	return strings.TrimSpace(string(out)), nil
}

// checkMonotonic refuses a tag that does not move its module forward. Tags are
// immutable once published, so going backwards produces a version that
// resolves to the wrong code forever.
//
// Forward is along the tag's own line, its major and minor version. A patch to
// an older line is cut from a release/vX.Y branch made at that line's tag,
// so v0.9.2 after v0.10.0 is forward: it is newer
// than everything on its line, and a later line's releases say nothing about
// it. A tag that starts a line is held to every line the module has: it must
// be newer than each one's first release, so that no line ever appears below
// one already released.
func checkMonotonic(root, dir string, v version, tag string) error {
	prefix := ""
	if dir != "." {
		prefix = dir + "/"
	}
	out, err := run(root, "git", "tag", "--list", prefix+"v*")
	if err != nil {
		return nil // not a git repository, or no tags yet
	}

	type line struct{ major, minor int }
	own := line{v.major, v.minor}
	newest, newestTag := version{}, ""
	first, firstTag := map[line]version{}, map[line]string{}
	for entry := range strings.SplitSeq(strings.TrimSpace(string(out)), "\n") {
		entry = strings.TrimSpace(entry)
		if entry == "" || entry == tag {
			continue
		}
		d, ev, perr := parseTag(entry)
		if perr != nil || d != dir {
			continue
		}
		l := line{ev.major, ev.minor}
		if l == own {
			if newestTag == "" || less(newest, ev) {
				newest, newestTag = ev, entry
			}
			continue
		}
		if f, ok := first[l]; !ok || less(ev, f) {
			first[l], firstTag[l] = ev, entry
		}
	}
	if newestTag != "" {
		if !less(newest, v) {
			return fmt.Errorf("%s is not newer than the existing tag %s on its line v%d.%d; published tags are "+
				"immutable, so versions only move forward", tag, newestTag, v.major, v.minor)
		}
		return nil
	}
	// The line named is the nearest above, whichever order the map gives.
	above, aboveTag := version{}, ""
	for l, f := range first {
		if !less(f, v) && (aboveTag == "" || less(f, above)) {
			above, aboveTag = f, firstTag[l]
		}
	}
	if aboveTag != "" {
		return fmt.Errorf("%s would start the line v%d.%d below the line v%d.%d, which %s began; published "+
			"tags are immutable, so a new line only ever goes above the lines already released",
			tag, v.major, v.minor, above.major, above.minor, aboveTag)
	}
	return nil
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

// checkRootRequirement refuses to tag a nested module whose requirement on the
// root module names a version that was never tagged. Such a module builds
// locally through the workspace and fails for everyone else.
func checkRootRequirement(root, dir string) error {
	if dir == "." {
		return nil
	}
	out, err := run(filepath.Join(root, dir), "go", "mod", "edit", "-json")
	if err != nil {
		return fmt.Errorf("reading %s/go.mod: %w", dir, err)
	}
	rootVersion, replaces, err := readModEdit(out)
	if err != nil {
		return fmt.Errorf("reading %s/go.mod: %w", dir, err)
	}
	if rootVersion == "" {
		return nil // does not depend on the root module
	}

	tags, err := run(root, "git", "tag", "--list", rootVersion)
	if err != nil {
		return nil
	}
	if strings.TrimSpace(string(tags)) == "" {
		return unpublishedRoot{dir: dir, version: rootVersion}
	}
	if replaces > 0 {
		return fmt.Errorf("%s/go.mod contains a replace directive; a published module must resolve without one", dir)
	}
	return nil
}

// readModEdit reads what go mod edit -json printed: the version of the root
// module the go.mod requires, empty when it requires none, and how many
// replace directives it has. The JSON is decoded rather than searched,
// because go1.26 prints "Replace": null for a go.mod with none, which a
// search for the key took for a directive, and go1.27 leaves the key out.
func readModEdit(out []byte) (rootVersion string, replaces int, err error) {
	var mod struct {
		Require []struct {
			Path    string
			Version string
		}
		Replace []json.RawMessage
	}
	if err := json.Unmarshal(out, &mod); err != nil {
		return "", 0, err
	}
	for _, r := range mod.Require {
		if r.Path == "github.com/iqhive/iqkvs" {
			rootVersion = r.Version
		}
	}
	return rootVersion, len(mod.Replace), nil
}

func run(dir, name string, args ...string) ([]byte, error) {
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

// unpublishedRoot is the refusal a later step of the same release clears.
//
// It is a type rather than a message because the release plan has to tell an
// ordering apart from a defect: a module tag refused because the root tag it
// names has not been pushed yet is a tag whose turn has not come, and a module
// tag refused for any other reason is a tree that has to be repaired before
// anybody tags anything. A plan that read the two out of one string would tell
// whoever is cutting the release to carry on through a refusal that means stop.
type unpublishedRoot struct {
	dir     string
	version string
}

func (e unpublishedRoot) Error() string {
	return fmt.Sprintf("%s requires the root module at %s, which is not tagged; the published module would not resolve",
		e.dir, e.version)
}
