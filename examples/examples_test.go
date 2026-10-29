package examples_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// TestEveryExampleRunsToCompletion builds and runs every program in this
// module.
//
// A program in a documentation directory that no longer compiles is a
// well-known failure and is caught by `go vet ./...`. The one this catches is
// the next one along: a program that compiles and no longer works, because the
// behaviour it was written to show changed. These are short and they run
// against stores that need nothing started, so running them is affordable and
// the alternative is a directory of programs nobody has executed since the day
// they were written.
//
// A program that does need something started says so in a "Needs:" line in its
// package documentation, and is skipped with that line as the reason. Nothing
// here is skipped silently.
func TestEveryExampleRunsToCompletion(t *testing.T) {
	for _, dir := range programs(t) {
		t.Run(dir, func(t *testing.T) {
			if reason := needs(t, dir); reason != "" {
				t.Skipf("%s needs something this test does not start: %s", dir, reason)
			}

			// Built first and run second, so that the minute below is the
			// program's own. It was `go run` under that minute, which spent it
			// compiling as well: bigtable-admin links the Bigtable client and
			// its in-memory server, which no race-built test binary had put in
			// the build cache, and on the Windows runners the build alone ran
			// past the minute and the program was killed before it began.
			bin := filepath.Join(t.TempDir(), dir)
			if runtime.GOOS == "windows" {
				bin += ".exe"
			}
			build := exec.CommandContext(t.Context(), "go", "build", "-o", bin, "./"+dir)
			if out, err := build.CombinedOutput(); err != nil {
				t.Fatalf("%s did not build: %v\n%s", dir, err, out)
			}

			ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
			defer cancel()

			cmd := exec.CommandContext(ctx, bin)
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("%s did not run to completion: %v\n%s", dir, err, out)
			}
			if len(strings.TrimSpace(string(out))) == 0 {
				t.Errorf("%s printed nothing, so there is no evidence it did anything", dir)
			}
		})
	}
}

// programs returns every directory in this module holding a main package.
func programs(t *testing.T) []string {
	t.Helper()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	var dirs []string
	for _, e := range entries {
		if !e.IsDir() || strings.HasPrefix(e.Name(), ".") {
			continue
		}
		if _, err := os.Stat(filepath.Join(e.Name(), "main.go")); err == nil {
			dirs = append(dirs, e.Name())
		}
	}
	if len(dirs) == 0 {
		t.Fatal("no example programs found, so this test would pass on an empty answer")
	}
	return dirs
}

// needs returns the reason a program cannot run here, from a "Needs:" line in
// its package documentation, or the empty string.
func needs(t *testing.T, dir string) string {
	t.Helper()
	content, err := os.ReadFile(filepath.Join(dir, "main.go"))
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.SplitSeq(string(content), "\n") {
		if !strings.HasPrefix(line, "//") {
			if strings.HasPrefix(line, "package ") {
				break
			}
			continue
		}
		if _, reason, ok := strings.Cut(line, "Needs:"); ok {
			return strings.TrimSpace(reason)
		}
	}
	return ""
}
