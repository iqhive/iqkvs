package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/dev/bench/suites"
)

// The child is a synthetic go command, not a measurement or a public result.
// Keeping it in this binary exercises the real runner without depending on a
// shell, a network, a server or an expensive benchmark invocation.
func TestMain(m *testing.M) {
	if path := os.Getenv("IQKVS_EARLY_RUNNER_COMMAND_ARGS"); path != "" {
		raw, err := json.Marshal(os.Args[1:])
		if err != nil {
			panic(err)
		}
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			panic(err)
		}
		fmt.Println("BenchmarkEarlyRunner/cell=synthetic-1 1 100 ns/op 0 B/op 0 allocs/op")
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func TestEarlyRunnerRefusesAnUnknownCostBeforeWritingArtifacts(t *testing.T) {
	out := filepath.Join(t.TempDir(), "must-not-exist")
	suite := suites.Suite{Name: "unprojectable", Count: 1, BenchTime: time.Nanosecond}
	if err := run(suite, out, "synthetic", true); err == nil {
		t.Fatal("a suite with no known cell count was admitted")
	}
	if _, err := os.Stat(out); !os.IsNotExist(err) {
		t.Fatalf("refusing an unknown cost touched its output directory: %v", err)
	}
}

func TestEarlyRunnerInvokesABoundedWorkloadAndRetainsItsEvidence(t *testing.T) {
	bin := t.TempDir()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	name := "go"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	child := filepath.Join(bin, name)
	if err := os.Symlink(executable, child); err != nil {
		raw, readErr := os.ReadFile(executable)
		if readErr != nil {
			t.Fatal(readErr)
		}
		if err := os.WriteFile(child, raw, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	arguments := filepath.Join(t.TempDir(), "arguments.json")
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("IQKVS_EARLY_RUNNER_COMMAND_ARGS", arguments)
	out := filepath.Join(t.TempDir(), "artifacts")
	suite := suites.Suite{
		Name: "early-contract", Package: "./synthetic", Match: "^BenchmarkEarlyRunner$",
		BenchTime: time.Nanosecond, Count: 1, Cells: 1,
	}
	if err := run(suite, out, "synthetic-provisional", true); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(arguments)
	if err != nil {
		t.Fatal(err)
	}
	var args []string
	if err := json.Unmarshal(raw, &args); err != nil {
		t.Fatal(err)
	}
	if len(args) == 0 || args[0] != "test" {
		t.Fatalf("the child did not run go test: %q", args)
	}
	flags := flag.NewFlagSet("synthetic go test", flag.ContinueOnError)
	runFilter := flags.String("run", "", "")
	benchFilter := flags.String("bench", "", "")
	count := flags.Int("count", 0, "")
	timeout := flags.Duration("timeout", 0, "")
	benchTime := flags.Duration("benchtime", 0, "")
	memory := flags.Bool("benchmem", false, "")
	flags.String("tags", "", "")
	if err := flags.Parse(args[1:]); err != nil {
		t.Fatal(err)
	}
	if *runFilter != "^$" || *benchFilter != suite.Match || *count != suite.Count ||
		*timeout != harness.SuiteTimeout || *benchTime != suite.BenchTime || !*memory ||
		len(flags.Args()) != 1 || flags.Arg(0) != suite.Package {
		t.Errorf("the workload lost its bounds, benchmark-only selection or memory accounting: %q", args)
	}

	for _, path := range []string{"raw/early-contract.txt", "summary.json", "environment.json", "SHA256SUMS"} {
		content, err := os.ReadFile(filepath.Join(out, filepath.FromSlash(path)))
		if err != nil || len(content) == 0 {
			t.Errorf("the completed run did not retain %s: %v", path, err)
		}
	}
	raw, err = os.ReadFile(filepath.Join(out, "environment.json"))
	if err != nil {
		t.Fatal(err)
	}
	var manifest struct {
		Timestamp string `json:"timestamp"`
		Run       struct {
			Go      string `json:"go"`
			Timeout string `json:"timeout"`
		} `json:"run"`
	}
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatal(err)
	}
	if manifest.Run.Go != runtime.Version() || manifest.Run.Timeout != harness.SuiteTimeout.String() {
		t.Errorf("the manifest lost the actual compiler or workload bound: %+v", manifest)
	}
	if _, err := time.Parse(time.RFC3339, manifest.Timestamp); err != nil {
		t.Errorf("the actual execution timestamp is unreadable: %v", err)
	}
}

func TestEarlyRunnerChecksumsAreStableAndDetectChangedRawEvidence(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "raw.txt")
	if err := os.WriteFile(path, []byte("synthetic initial evidence\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := writeChecksums(dir); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(filepath.Join(dir, "SHA256SUMS"))
	if err != nil {
		t.Fatal(err)
	}
	if err := writeChecksums(dir); err != nil {
		t.Fatal(err)
	}
	again, err := os.ReadFile(filepath.Join(dir, "SHA256SUMS"))
	if err != nil || !bytes.Equal(before, again) {
		t.Fatalf("the checksum file included itself or changed without changed evidence: %v", err)
	}
	if err := os.WriteFile(path, []byte("synthetic changed evidence\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := writeChecksums(dir); err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(filepath.Join(dir, "SHA256SUMS"))
	if err != nil || bytes.Equal(before, after) || !strings.Contains(string(after), "raw.txt") {
		t.Fatalf("a changed raw artifact was not reflected in its recorded checksum: %v", err)
	}
}
