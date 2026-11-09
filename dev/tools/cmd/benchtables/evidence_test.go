package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/dev/tools/markers"
)

func TestConfiguredEvidenceErrorsAreNotMissingMeasurements(t *testing.T) {
	for _, kind := range []string{kindPivot, kindOverhead, kindOverheadHistory} {
		for _, failure := range []string{"missing", "malformed", "directory", "invalid-root"} {
			t.Run(kind+"/"+failure, func(t *testing.T) {
				t.Chdir(t.TempDir())
				results := filepath.Join("runs", "v0.1.0", "local")
				if err := os.MkdirAll(results, 0o755); err != nil {
					t.Fatal(err)
				}
				path := filepath.Join(results, "summary.json")
				switch failure {
				case "malformed":
					if err := os.WriteFile(path, []byte("{invalid"), 0o644); err != nil {
						t.Fatal(err)
					}
				case "directory":
					if err := os.Mkdir(path, 0o755); err != nil {
						t.Fatal(err)
					}
				case "invalid-root":
					if err := os.Remove(results); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(results, []byte("not a results directory"), 0o644); err != nil {
						t.Fatal(err)
					}
				}
				if err := os.MkdirAll(tablesDir, 0o755); err != nil {
					t.Fatal(err)
				}
				spec, err := json.Marshal(map[string]string{"kind": kind, "results": results})
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(tablesDir, "test.evidence.json"), spec, 0o644); err != nil {
					t.Fatal(err)
				}
				body, err := renderResults(markers.Region{Suite: "test", Cell: "evidence"})
				if failure == "missing" {
					if err != nil || !strings.Contains(body, "Performance figures require") {
						t.Fatalf("missing measurements: body=%q, err=%v", body, err)
					}
					return
				}
				if err == nil || body != "" {
					t.Fatalf("invalid evidence must stop publication: body=%q, err=%v", body, err)
				}
			})
		}
	}
}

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
