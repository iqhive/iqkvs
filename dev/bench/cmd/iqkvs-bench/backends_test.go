package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/dev/bench/suites"
	"github.com/iqhive/iqkvs/dev/integration"
)

// backedSuite is the probe suite pointed at a container, which is what a
// driver suite is from this program's point of view.
func backedSuite(service string) suites.Suite {
	s := probeSuite(2)
	s.Backend = service
	return s
}

// sweepingSuite is the probe suite pointed at a container and sweeping others
// beside it, which is what the Redis comparison and the etcd overhead suite are
// from this program's point of view.
func sweepingSuite(service string, dials ...string) suites.Suite {
	s := backedSuite(service)
	s.Dials = dials
	return s
}

// withTheStackUp puts the run inside the environment a campaign against the
// containers is made in, and takes it away again.
//
// The variable decides what a run may claim about the servers a sweep reached
// beside the one it could not start without, so a test of that claim has to set
// it rather than inherit whatever the machine happened to export.
func withTheStackUp(t *testing.T) {
	t.Helper()
	t.Setenv(stackEnabledVar, "1")
}

// TestThePinOfEveryBackendIsReadFromTheComposeFile holds the reading against
// the file itself, which is the only thing that makes the record a fact rather
// than a copy of a copy.
func TestThePinOfEveryBackendIsReadFromTheComposeFile(t *testing.T) {
	path := filepath.Join(devModuleRoot(), composeFile)
	pinned, err := stack(path)
	if err != nil {
		t.Fatal(err)
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, service := range []string{"redis8", "memcached", "etcd36"} {
		b, ok := pinned[service]
		if !ok {
			t.Errorf("%s pins no image for the %s service, and a suite names it", composeFile, service)
			continue
		}
		if !strings.Contains(string(raw), b.Image) {
			t.Errorf("the %s pin reads as %q, which is not in the file", service, b.Image)
		}
		if !strings.HasPrefix(b.Digest, "sha256:") || len(b.Digest) != len("sha256:")+64 {
			t.Errorf("the %s digest is %q", service, b.Digest)
		}
		if b.Version == "" {
			t.Errorf("the %s pin records no version, and the tag above it is where the server's version is written", service)
		}
	}

	// A service the file does not define is a refusal rather than an empty
	// record, because the record is what ties a figure to a server.
	if _, err := backendsOf(backedSuite("nosuchservice"), pinned, true); err == nil {
		t.Error("a suite naming a service the compose file does not define was given a backend record")
	}
	// The same for a service a sweep reaches beside the one it needs, which is
	// the half that produced a campaign nobody could attribute.
	if _, err := backendsOf(sweepingSuite("redis8", "nosuchcluster"), pinned, true); err == nil {
		t.Error("a suite dialling a service the compose file does not define was given a backend record")
	}
}

// TestASuiteNamingABackendItCannotResolveIsRefusedBeforeTheMeasurement keeps
// the refusal in front of the run.
//
// Learning after a quarter of an hour of container time that the artifact
// cannot say which server answered is learning it too late, and the pin is in
// the tree, so nothing about the answer needs the suite to have run.
func TestASuiteNamingABackendItCannotResolveIsRefusedBeforeTheMeasurement(t *testing.T) {
	dir := t.TempDir()
	spent := false
	err := runWith(backedSuite("nosuchservice"), dir, "refbox-amd64", true,
		func(suites.Suite) ([]byte, time.Duration, error) {
			spent = true
			return nil, 0, nil
		})
	if err == nil {
		t.Fatal("a suite whose backend could not be named was run")
	}
	if spent {
		t.Fatalf("the refusal came after the measurement: %v", err)
	}
	if !strings.Contains(err.Error(), "nosuchservice") {
		t.Errorf("the refusal does not name the service: %v", err)
	}
}

// TestTheManifestSaysWhichServerTheFiguresCameFrom is the fifth finding.
func TestTheManifestSaysWhichServerTheFiguresCameFrom(t *testing.T) {
	dir := t.TempDir()
	out := measured("BenchmarkProbe/cell=a") + measured("BenchmarkProbe/cell=b")
	if err := ranWith(t, dir, backedSuite("redis8"), out, nil); err != nil {
		t.Fatal(err)
	}

	runs := manifestOf(t, dir)
	if len(runs) != 1 || len(runs[0].Backends) != 1 {
		t.Fatalf("the run records %d backend(s)", len(runs[0].Backends))
	}
	b := runs[0].Backends[0]
	if b.Service != "redis8" || !strings.HasPrefix(b.Digest, "sha256:") || b.Version == "" {
		t.Fatalf("the backend is recorded as %+v", b)
	}

	raw, err := os.ReadFile(filepath.Join(dir, "environment.json"))
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Backends *backendRecord `json:"backends"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	if doc.Backends == nil {
		t.Fatal("the manifest's top level records no backend, which is where a reader of the directory looks")
	}
	if len(doc.Backends.Declared) != 1 || doc.Backends.Declared[0].Digest != b.Digest {
		t.Errorf("the directory records %+v", doc.Backends.Declared)
	}
	// The whole stack is beside it, because a driver suite may sweep several
	// of its servers while naming the one it cannot start without.
	if len(doc.Backends.Stack) < 2 {
		t.Errorf("the manifest records %d service(s) of the stack", len(doc.Backends.Stack))
	}
}

// TestADirectoryOfMemoryEnginesClaimsNoBackend keeps the record honest in the
// other direction: a campaign that touched no container has no server to name,
// and listing the stack beside its figures would invite a reader to think one
// of them was measured against a server.
func TestADirectoryOfMemoryEnginesClaimsNoBackend(t *testing.T) {
	dir := t.TempDir()
	out := measured("BenchmarkProbe/cell=a") + measured("BenchmarkProbe/cell=b")
	if err := ranWith(t, dir, probeSuite(2), out, nil); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "environment.json"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "\"backends\"") {
		t.Error("a directory whose suites touched no container records backends")
	}
}

// TestTheVersionsThatWereMeasuredTravelWithTheFigures is the part of the fifth
// finding that is about the comparison rather than the server.
func TestTheVersionsThatWereMeasuredTravelWithTheFigures(t *testing.T) {
	dir := t.TempDir()
	out := measured("BenchmarkProbe/cell=a") + measured("BenchmarkProbe/cell=b")
	if err := ranWith(t, dir, probeSuite(2), out, nil); err != nil {
		t.Fatal(err)
	}

	copied, err := os.ReadFile(filepath.Join(dir, "competitors.lock"))
	if err != nil {
		t.Fatalf("the directory holds no copy of the versions that were measured: %v", err)
	}
	original, err := os.ReadFile(filepath.Join(devModuleRoot(), competitorLock))
	if err != nil {
		t.Fatal(err)
	}
	if string(copied) != string(original) {
		t.Error("the copy in the directory is not the lock file the run was made under")
	}

	sums, err := os.ReadFile(filepath.Join(dir, "SHA256SUMS"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(sums), "competitors.lock") {
		t.Error("the checksums do not cover the copy, so an edited copy would not be detectable")
	}
}

// TestTheArtifactSaysWhatItDoesNotHold is what stops a directory being read as
// the whole of what a release is meant to hold.
//
// Section 28 lists ten things and a run of one suite writes five of them. A
// directory missing the rest looks exactly like one that is not missing them,
// and the campaign's own directory was missing three before anybody counted.
func TestTheArtifactSaysWhatItDoesNotHold(t *testing.T) {
	dir := t.TempDir()
	out := measured("BenchmarkProbe/cell=a") + measured("BenchmarkProbe/cell=b")
	if err := ranWith(t, dir, probeSuite(2), out, nil); err != nil {
		t.Fatal(err)
	}

	raw, err := os.ReadFile(filepath.Join(dir, "environment.json"))
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Artifact struct {
			Held    []string `json:"listed_by_section_11_6"`
			Missing []string `json:"missing"`
			Note    string   `json:"note"`
		} `json:"artifact"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"summary.json", "environment.json", "raw", "competitors.lock", "SHA256SUMS"} {
		if !slices.Contains(doc.Artifact.Held, name) {
			t.Errorf("the directory holds %s and the manifest does not say so", name)
		}
	}
	for _, name := range []string{"benchstat.txt", "regressions.md"} {
		if !slices.Contains(doc.Artifact.Missing, name) {
			t.Errorf("the directory does not hold %s and the manifest does not say so", name)
		}
	}
	if doc.Artifact.Note == "" {
		t.Error("nothing says why the missing files are missing, and a list of absences with no reason reads as a defect in the run")
	}
}

// TestAManifestWithAStackRecordIsStillReadable decides the thing that stopped a
// campaign: whether a second suite can merge into a directory the first one
// wrote.
//
// The directory's manifest records the whole stack under a key a single run
// also uses for its own list, so a reader that took the two for one shape
// refused every suite after the first with a type error. It is exercised here
// rather than end to end because the failure needs only the document: one run
// writes it, the next reads it, and reading is where it broke.
func TestAManifestWithAStackRecordIsStillReadable(t *testing.T) {
	dir := t.TempDir()
	document := `{
	  "name": "refbox-amd64",
	  "runs": [{"suite": "redis", "commit": "abc", "backends": [{"service": "redis8", "image": "redis@sha256:aa", "digest": "sha256:aa"}]}],
	  "backends": {"touched": ["redis8"], "stack": [{"service": "redis8", "image": "redis@sha256:aa", "digest": "sha256:aa"}]}
	}`
	if err := os.WriteFile(filepath.Join(dir, "environment.json"), []byte(document), 0o600); err != nil {
		t.Fatalf("writing the manifest: %v", err)
	}

	runs, err := readManifest(dir)
	if err != nil {
		t.Fatalf("a manifest carrying the stack record could not be read, so no second suite could merge into it: %v", err)
	}
	if len(runs) != 1 || runs[0].Suite != "redis" {
		t.Fatalf("the manifest read back as %+v", runs)
	}
	if len(runs[0].Backends) != 1 || runs[0].Backends[0].Service != "redis8" {
		t.Errorf("the run's own backends read back as %+v", runs[0].Backends)
	}
}

// The other shape of the same key: a manifest from before this one had runs at
// all, whose single suite carries its backends as a list at the top level.
func TestALegacyManifestKeepsItsOwnBackendList(t *testing.T) {
	dir := t.TempDir()
	document := `{
	  "suite": "redis",
	  "commit": "abc",
	  "backends": [{"service": "redis8", "image": "redis@sha256:aa", "digest": "sha256:aa"}]
	}`
	if err := os.WriteFile(filepath.Join(dir, "environment.json"), []byte(document), 0o600); err != nil {
		t.Fatalf("writing the manifest: %v", err)
	}

	runs, err := readManifest(dir)
	if err != nil {
		t.Fatalf("reading a legacy manifest: %v", err)
	}
	if len(runs) != 1 || runs[0].Suite != "redis" {
		t.Fatalf("the manifest read back as %+v", runs)
	}
	if len(runs[0].Backends) != 1 {
		t.Errorf("the legacy run lost its backend list: %+v", runs[0].Backends)
	}
}

// TestTheManifestNamesEveryServerASweepReached is the fourth finding of the
// closing audit.
func TestTheManifestNamesEveryServerASweepReached(t *testing.T) {
	withTheStackUp(t)
	dir := t.TempDir()
	out := measured("BenchmarkProbe/cell=a") + measured("BenchmarkProbe/cell=b")
	suite := sweepingSuite("redis8", "rediscluster1", "rediscluster2", "rediscluster3")
	if err := ranWith(t, dir, suite, out, nil); err != nil {
		t.Fatal(err)
	}

	runs := manifestOf(t, dir)
	if len(runs) != 1 {
		t.Fatalf("the manifest holds %d run(s)", len(runs))
	}
	named := make([]string, 0, len(runs[0].Backends))
	for _, b := range runs[0].Backends {
		named = append(named, b.Service)
		if !strings.HasPrefix(b.Digest, "sha256:") {
			t.Errorf("the %s service is recorded without a digest: %+v", b.Service, b)
		}
	}
	for _, want := range suite.Services() {
		if !slices.Contains(named, want) {
			t.Errorf("the run's cells open %s and the manifest records %v", want, named)
		}
	}
}

// TestASuiteRecordsNoServerItCouldNotHaveReached is the same check from the
// side that would make the record a lie.
//
// The two etcd suites of the etcd lease strategy dial the pinned cluster where the stack is up
// and prepare against an etcd inside the benchmark process where it is not, and
// they are in the default campaign for that reason. A run of one on a machine
// with no container that recorded the cluster's digests would attribute its
// rows to three servers it never spoke to, which is a worse record than none.
func TestASuiteRecordsNoServerItCouldNotHaveReached(t *testing.T) {
	t.Setenv(stackEnabledVar, "")
	dir := t.TempDir()
	out := measured("BenchmarkProbe/cell=a") + measured("BenchmarkProbe/cell=b")
	suite := probeSuite(2)
	suite.Dials = []string{"etcdc1", "etcdc2", "etcdc3"}
	if err := ranWith(t, dir, suite, out, nil); err != nil {
		t.Fatal(err)
	}
	runs := manifestOf(t, dir)
	if len(runs) != 1 {
		t.Fatalf("the manifest holds %d run(s)", len(runs))
	}
	if len(runs[0].Backends) != 0 {
		t.Errorf("a run made with no stack recorded %+v", runs[0].Backends)
	}

	// And the backend a suite cannot run without is still recorded, because a
	// suite that names one does not run at all without it: the two conditions
	// are different and only the second is decided by the environment.
	other := t.TempDir()
	if err := ranWith(t, other, sweepingSuite("redis8", "rediscluster1"), out, nil); err != nil {
		t.Fatal(err)
	}
	runs = manifestOf(t, other)
	if len(runs[0].Backends) != 1 || runs[0].Backends[0].Service != "redis8" {
		t.Errorf("a stackless run of a backed suite recorded %+v", runs[0].Backends)
	}
}

// TestTheStackVariableIsTheOneTheIntegrationPackageDefines holds the spelling
// in [stackEnabledVar] to the package that owns it.
//
// This program is a binary and that package is built on testing, so the name is
// written out there rather than imported. What a copy costs is going stale, and
// this is what stops it: a run that read a variable nobody sets would record
// the stack's servers for every run or for none.
func TestTheStackVariableIsTheOneTheIntegrationPackageDefines(t *testing.T) {
	if stackEnabledVar != integration.EnabledVar {
		t.Errorf("the runner reads %s and dev/integration defines %s", stackEnabledVar, integration.EnabledVar)
	}
}
