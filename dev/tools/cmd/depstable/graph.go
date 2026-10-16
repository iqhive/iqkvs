package main

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"strings"
)

// devModuleDir is the development module, relative to the repository root
// this program is run from.
const devModuleDir = "dev"

// moduleGraph is what this program needs to know about the development
// module's resolved dependencies.
type moduleGraph struct {
	// selected is the version the module graph selects for each module in it,
	// which is what `go list -m all` prints and what a build links.
	selected map[string]string
}

// readGraph resolves the module graph of the module in dir, with the
// workspace switched off so that what is read is the module's own go.mod and
// not the union the workspace builds.
//
// A graph that cannot be read is an error and never an empty graph. The drift
// check used to treat it as one, returning no drift whenever the go command
// failed, and the go command fails in exactly the case the check exists for:
// a driver whose go.mod moved a pinned client past the development module's
// own requirement leaves dev/go.mod needing an update, `go list` refuses to
// resolve it, and the check reported nothing.
func readGraph(dir string) (moduleGraph, error) {
	out, err := goCommand(dir, "list", "-m", "-f", "{{.Path}} {{.Version}}", "all")
	if err != nil {
		return moduleGraph{}, err
	}
	g := moduleGraph{selected: map[string]string{}}
	for line := range strings.SplitSeq(string(out), "\n") {
		if f := strings.Fields(line); len(f) == 2 {
			g.selected[f[0]] = f[1]
		}
	}

	return g, nil
}

// goCommand runs the go command in dir with the workspace off and returns its
// standard output, or an error carrying what it wrote to standard error.
func goCommand(dir string, args ...string) ([]byte, error) {
	cmd := exec.Command("go", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("go %s in %s: %w: %s",
			strings.Join(args, " "), dir, err, strings.TrimSpace(stderr.String()))
	}
	return out, nil
}
