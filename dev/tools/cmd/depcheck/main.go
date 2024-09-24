// Command depcheck enforces the repository's dependency rules.
//
// Dependency boundaries keep consumer imports independent of backend SDKs:
//
//  1. The root module has zero non-test requirements. Its `go list -m all` is
//     exactly one line, and its tests are standard-library-only too.
//  2. Every other module's direct requirements are a subset of its committed
//     deps.allow file.
//  3. Modules that consumers depend on cheaply (the root and kvtest) must not
//     reach a network client transitively.
//
// Usage:
//
//	go run ./dev/tools/cmd/depcheck [root]
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
)

type modEdit struct {
	Module  struct{ Path string }
	Require []struct {
		Path     string
		Version  string
		Indirect bool
	}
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

	mods, err := modules(abs)
	if err != nil {
		fatal(err)
	}

	problems := make([]string, 0, len(mods))
	for _, dir := range mods {
		rel, _ := filepath.Rel(abs, dir)
		rel = filepath.ToSlash(rel)
		problems = append(problems, checkModule(dir, rel)...)
	}
	problems = append(problems, checkRootGraph(abs)...)

	if len(problems) == 0 {
		return
	}
	for _, p := range problems {
		fmt.Fprintln(os.Stderr, p)
	}
	fmt.Fprintf(os.Stderr, "\ndepcheck: %d problem(s)\n", len(problems))
	os.Exit(1)
}

// modules returns every module directory in the repository, excluding the
// synthetic consumers, which are deliberately outside the workspace.
//
// A directory below the root whose name begins with a dot is not walked, which
// is the rule the go command applies to "./...". Nothing of this repository's
// lives in one, and what does is somebody else's: a tool's checkout of another
// revision, hidden by .git/info/exclude rather than by .gitignore, would
// otherwise make this command report its modules as missing their allowlists.
func modules(root string) ([]string, error) {
	var out []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch d.Name() {
			case ".git", "node_modules", "testdata", "site":
				return fs.SkipDir
			}
			if path != root && strings.HasPrefix(d.Name(), ".") {
				return fs.SkipDir
			}
			return nil
		}
		if d.Name() != "go.mod" {
			return nil
		}
		dir := filepath.Dir(path)
		rel, _ := filepath.Rel(root, dir)
		if strings.HasPrefix(filepath.ToSlash(rel), "dev/consumer/") {
			return nil
		}
		out = append(out, dir)
		return nil
	})
	sort.Strings(out)
	return out, err
}

func checkModule(dir, rel string) []string {
	var problems []string

	out, err := run(dir, "go", "mod", "edit", "-json")
	if err != nil {
		return []string{fmt.Sprintf("%s: go mod edit -json: %v", rel, err)}
	}
	var me modEdit
	if uerr := json.Unmarshal(out, &me); uerr != nil {
		return []string{fmt.Sprintf("%s: parsing go mod edit output: %v", rel, uerr)}
	}

	var direct []string
	for _, r := range me.Require {
		if !r.Indirect {
			direct = append(direct, r.Path)
		}
	}
	sort.Strings(direct)

	// The root module's rule is absolute and needs no allowlist file.
	if rel == "." {
		for _, d := range direct {
			problems = append(problems, fmt.Sprintf(
				"%s: the root module requires %s; it must have zero requirements", rel, d))
		}
		return problems
	}

	allow, err := readAllow(filepath.Join(dir, "deps.allow"))
	if err != nil {
		if os.IsNotExist(err) {
			if len(direct) > 0 {
				problems = append(problems, fmt.Sprintf(
					"%s: has %d direct requirement(s) but no deps.allow file", rel, len(direct)))
			}
			return problems
		}
		return []string{fmt.Sprintf("%s: reading deps.allow: %v", rel, err)}
	}

	for _, d := range direct {
		// Requirements on this repository's own modules are always permitted.
		if strings.HasPrefix(d, "github.com/iqhive/iqkvs") {
			continue
		}
		if !allow[d] {
			problems = append(problems, fmt.Sprintf(
				"%s: requires %s, which is not in deps.allow", rel, d))
		}
	}
	for a := range allow {
		if !containsString(direct, a) {
			problems = append(problems, fmt.Sprintf(
				"%s: deps.allow lists %s, which is not required; remove the stale entry", rel, a))
		}
	}
	return problems
}

// checkRootGraph isolates the consumer graph from workspace-only clients.
func checkRootGraph(root string) []string {
	out, err := run(root, "go", "list", "-m", "all")
	if err != nil {
		return []string{fmt.Sprintf(".: go list -m all: %v", err)}
	}
	return checkRootGraphOutput(out)
}

// An exact graph check also refuses providers this repository has never used.
func checkRootGraphOutput(out []byte) []string {
	const core = "github.com/iqhive/iqkvs"
	if graph := strings.TrimSpace(string(out)); graph != core {
		return []string{fmt.Sprintf(".: root module graph must contain only %s; got %q", core, graph)}
	}
	return nil
}

func readAllow(path string) (map[string]bool, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	out := map[string]bool{}
	for _, line := range strings.Split(string(b), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		// Allow "module # comment" and a leading "test " marker.
		line = strings.TrimSpace(strings.SplitN(line, "#", 2)[0])
		line = strings.TrimPrefix(line, "test ")
		if f := strings.Fields(line); len(f) > 0 {
			out[f[0]] = true
		}
	}
	return out, nil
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

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "depcheck:", err)
	os.Exit(2)
}

func containsString(values []string, wanted string) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}
