package main

import (
	"os/exec"
	"strings"
	"testing"
)

// A capture must not silently lose its source baseline outside a committed tree.
func TestCaptureRequiresCommittedSource(t *testing.T) {
	t.Chdir(t.TempDir())
	if revision, err := captureRevision(); err == nil || revision != "" {
		t.Fatalf("outside Git: revision=%q, error=%v", revision, err)
	}
	run := func(args ...string) string {
		t.Helper()
		out, err := exec.Command("git", args...).CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	run("init", "--quiet", "--template=")
	if revision, err := captureRevision(); err == nil || revision != "" {
		t.Fatalf("unborn HEAD: revision=%q, error=%v", revision, err)
	}
	run("-c", "user.name=Capture test", "-c", "user.email=capture@example.invalid", "-c", "commit.gpgsign=false", "commit", "--quiet", "--allow-empty", "-m", "initial")
	want := run("rev-parse", "HEAD")
	got, err := captureRevision()
	if err != nil || got != want {
		t.Fatalf("capture revision=%q, error=%v; want %q", got, err, want)
	}
}
