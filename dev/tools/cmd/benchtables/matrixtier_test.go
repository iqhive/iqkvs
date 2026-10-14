package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// Module tiers must use portable paths for both opened and captured columns.
func TestEveryDriverColumnPublishesTheTierTheManifestRecords(t *testing.T) {
	t.Chdir(repoRoot)
	tiers, err := moduleTiers()
	if err != nil {
		t.Fatal(err)
	}
	drivers := remoteDrivers()
	if len(drivers) == 0 {
		t.Fatal("no remote modules were checked")
	}
	for _, d := range drivers {
		module, ok := driverModule(d.Key)
		if !ok || strings.Contains(module, `\`) || tiers[module] < 1 {
			t.Errorf("column %q: module=%q, tier=%d, known=%v", d.Key, module, tiers[module], ok)
		}
	}
	_, columns, err := loadMatrix()
	if err != nil {
		t.Fatal(err)
	}
	checked := 0
	for _, c := range columns {
		if c.Module == "root module" {
			continue
		}
		checked++
		if n, err := strconv.Atoi(c.Module); err != nil || n < 1 {
			t.Errorf("column %q has tier %q", c.Key, c.Module)
		}
	}
	if checked == 0 {
		t.Fatal("no separately released column was checked")
	}
}

// A missing module must be refused, including a lookup with platform separators.
func TestATierTheManifestDoesNotListIsRefusedRatherThanPublishedAsZero(t *testing.T) {
	drivers := remoteDrivers()
	if len(drivers) == 0 {
		t.Fatal("no capture modules were checked")
	}
	for _, d := range drivers {
		t.Run(d.Key, func(t *testing.T) {
			t.Chdir(t.TempDir())
			module, ok := driverModule(d.Key)
			if !ok {
				t.Fatalf("no module for %q", d.Key)
			}
			write := func(path string, value any) {
				t.Helper()
				raw, err := json.Marshal(value)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, raw, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := writeSnapshot(snapshotForTest(d.Key)); err != nil {
				t.Fatal(err)
			}
			write(matrixSpecPath, matrixSpec{Kind: kindMatrix, Columns: []matrixColumn{{Key: d.Key, Source: sourceCaptured}}})
			write(manifestPath, map[string]any{"modules": map[string]any{module: map[string]int{"tier": 2}}})
			_, columns, err := loadMatrix()
			if err != nil || len(columns) != 1 || columns[0].Module != "2" {
				t.Fatalf("valid module: columns=%+v, error=%v", columns, err)
			}
			write(manifestPath, map[string]any{"modules": map[string]any{strings.ReplaceAll(module, "/", `\`): map[string]int{"tier": 2}}})
			_, _, err = loadMatrix()
			if err == nil || !strings.Contains(err.Error(), strconv.Quote(d.Key)) {
				t.Fatalf("missing module must name %q: %v", d.Key, err)
			}
		})
	}
}
