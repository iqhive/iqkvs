package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/dev/tools/markers"
)

func TestUnconfiguredResultsDoNotReadAnUnrelatedSummary(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	if err := os.MkdirAll(filepath.Join("dev", "bench", "tables"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join("dev", "bench", "tables", "release.headline.json"), []byte(`{"title":"Read cost","results":""}`), 0o644); err != nil {
		t.Fatal(err)
	}
	// An unconfigured source must not acquire evidence from the working directory.
	if err := os.WriteFile("summary.json", []byte("this unrelated file must not be read"), 0o644); err != nil {
		t.Fatal(err)
	}
	body, err := renderResults(markers.Region{Suite: "release", Cell: "headline"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(body, "No retained benchmark artifact is configured") {
		t.Fatalf("the missing evidence must be explicit, got %q", body)
	}
}

func requireRetainedBenchmark(t *testing.T, results string) {
	t.Helper()
	if results == "" {
		t.Skip("no retained benchmark artifact is configured")
	}
	if _, err := os.Stat(filepath.Join(results, "summary.json")); err != nil {
		if os.IsNotExist(err) {
			t.Skipf("raw benchmark artifact is not retained at %s", results)
		}
		t.Fatal(err)
	}
}
