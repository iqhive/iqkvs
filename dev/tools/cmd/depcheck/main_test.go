package main

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

// TestModulesLeavesOutDotDirectories keeps nested checkouts and caches
// from adding modules that the go command's "./..." walk excludes.
func TestModulesLeavesOutDotDirectories(t *testing.T) {
	root := t.TempDir()
	for _, dir := range []string{
		".",
		"driver/x",
		"dev/consumer/probe",
		".cache/checkouts/revision-1",
		".cache/checkouts/revision-1/driver/x",
		"driver/x/.cache/y",
	} {
		full := filepath.Join(root, dir)
		if err := os.MkdirAll(full, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(full, "go.mod"), []byte("module m\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	got, err := modules(root)
	if err != nil {
		t.Fatalf("modules: %v", err)
	}
	want := []string{root, filepath.Join(root, "driver/x")}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("modules = %v, want %v", got, want)
	}
}

// Unknown providers must be rejected without adding them to a provider list.
func TestRootGraphAllowsOnlyTheCoreModule(t *testing.T) {
	for _, tc := range []struct {
		name, output string
		refused      bool
	}{
		{"core", "github.com/iqhive/iqkvs\n", false},
		{"empty", "", true},
		{"unknown dependency", "github.com/iqhive/iqkvs\nexample.org/arbitrary-sdk v1.0.0\n", true},
		{"different module", "example.org/arbitrary-sdk\n", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := checkRootGraphOutput([]byte(tc.output))
			if (len(got) != 0) != tc.refused {
				t.Errorf("checkRootGraphOutput(%q) = %v; refused=%v", tc.output, got, tc.refused)
			}
		})
	}
}
