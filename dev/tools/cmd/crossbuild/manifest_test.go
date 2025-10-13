package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
)

// releasedModules is the root and every module compatibility.json records, in
// the form this tool names them.
func releasedModules(root string) ([]string, error) {
	raw, err := os.ReadFile(filepath.Join(root, "compatibility.json"))
	if err != nil {
		return nil, err
	}
	var manifest struct {
		Modules map[string]struct{} `json:"modules"`
	}
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return nil, err
	}
	out := make([]string, 0, len(manifest.Modules)+1)
	out = append(out, ".")
	for dir := range manifest.Modules {
		out = append(out, "./"+dir)
	}
	sort.Strings(out)
	return out, nil
}

func TestModulesAreTheReleasedOnes(t *testing.T) {
	got, err := modules("../../../..")
	if err != nil {
		t.Fatalf("modules: %v", err)
	}

	// The root and every module a consumer can import, taken from the
	// compatibility manifest rather than written out here.
	//
	// A hand-maintained list can omit a new module or reject a valid workspace.
	// Comparing the walk with the compatibility manifest keeps both missing
	// releases and missing build coverage visible.
	want, err := releasedModules("../../../..")
	if err != nil {
		t.Fatalf("the compatibility manifest could not be read: %v", err)
	}
	if !slices.Equal(got, want) {
		t.Errorf("modules = %v, want %v", got, want)
	}
	for _, m := range got {
		if strings.HasPrefix(m, "./dev") {
			t.Errorf("%s is the development module's, which is not released", m)
		}
	}
}
