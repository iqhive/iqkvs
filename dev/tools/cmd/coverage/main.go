// Command coverage measures test coverage in the three groups section 3
// sets floors for, and renders the result as a page.
//
// Section 3 asks for 90 % of the core, 85 % of the memory engines and 80 %
// of the drivers, and until this command nothing measured any of them. It
// runs each group's tests with a coverage profile, counts statements the way
// the go tool does, and writes the counts, the date and the commit into
// dev/coverage/latest.json. The page is rendered from that file, so
// `generate-check` can hold the page to the data without running a test,
// and a run is a separate act from a render.
//
// A statement counts as covered when any test in the workspace ran it. Every
// module's tests run once, instrumenting every package the three groups count,
// and a block reported by several test binaries counts once. It used to be
// counted within the package's own module only, which charged the core with
// statements that its own module does not exercise and the rest of the
// repository does: internal/observe is exercised by the instrumentation
// modules, and kvtest is the conformance suite every driver module runs.
//
// A group under its floor is stated as under it, with the packages that put it
// there, lowest first, and nothing is rounded up. Whether the container stack
// was up is recorded with the data: with IQKVS_IT set, as `make
// coverage-integration` sets it, the drivers whose conformance needs a backend
// are measured against one, and without it they are measured on what runs
// without one. The page says which beside the figure.
//
// Usage:
//
//	go run ./dev/tools/cmd/coverage --run     # measure and write the data and the page
//	go run ./dev/tools/cmd/coverage           # render the page from the data
//	go run ./dev/tools/cmd/coverage --check   # fail if the page does not match the data
//	go run ./dev/tools/cmd/coverage --run --profile merged.out
//	                                          # also write the union as one profile,
//	                                          # for go tool cover -func or -html
//	go run ./dev/tools/cmd/coverage --run --timeout 90m
//	                                          # give each test binary longer than the
//	                                          # default 45 minutes; 0 means no limit
//
// Each test binary is given 45 minutes rather than go test's default of ten.
// Under set-mode coverage every instrumented block stores to a counter that
// all the goroutines running it share, and the memory package's tests that
// race many writers against one store are slow under it: with four processors
// the package ran past ten minutes.
//
// A module whose tests fail does not stop the run. Its report is written to
// stderr when it fails, the modules after it are tested, and the run then
// fails naming every package that failed, module by module, and a module that
// failed without naming one, so that a run names every failure and not the
// first. A module's report leads with every panic or fatal error, which for a
// timeout lists the tests it found running, the compiler's, vet's or the go
// command's errors for a package that does not build, what go test said of
// why a test binary ended, and every package that failed, then the first
// hundred lines of the failed tests' reports, and ends with the last forty
// lines of the output. The last lines alone need not show that a test timed
// out, the tests a timeout found running, or why a package did not build. A
// timeout's or a fatal error's output ends in goroutine stacks, which can be
// long enough to leave its first line, and a timeout's list of the tests it
// found running, far above the last lines, and go test prints the packages
// that come after it in import path order below those stacks. What go test
// prints below a package's build errors can push them out of the last lines
// the same way: after an error in a test file, or one of vet's, the lines of
// the packages printed after it, and after an error in the own code of a
// package the run counts, the [build failed] lines of the module's packages,
// since none of them then builds.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// defaultTimeout is each test binary's limit. The root module's tests run
// first, and a binary of theirs that hangs is stopped by go test, which names
// the test, well before the CI job's own limit is reached and the runner stops
// everything without naming anything.
const defaultTimeout = 45 * time.Minute

// goTool is the go command profileModule runs, which a test replaces.
var goTool = "go"

const (
	dataPath = "dev/coverage/latest.json"
	pagePath = "docs/benchmarks/coverage.md"
	begin    = "<!-- coverage:groups -->"
	end      = "<!-- /coverage -->"
)

// group is one of section 3's three, and a test of each package's import
// path that says whether the group counts it.
type group struct {
	Name  string
	Floor float64
	Match func(path string) bool
	Note  string
}

const root = "github.com/iqhive/iqkvs"

// inRootModule reports whether a package is the root module's rather than a
// nested module's. The nested modules are named by their directories, which
// is what the workspace lists.
func inRootModule(path string, nested []string) bool {
	for _, m := range nested {
		if path == root+"/"+m || strings.HasPrefix(path, root+"/"+m+"/") {
			return false
		}
	}
	return path == root || strings.HasPrefix(path, root+"/")
}

// backend is a variable a driver module's integration tests read a
// container's address from, and what does not run against a backend when it
// is empty.
type backend struct {
	Var string
	// Driver names the driver whose conformance suite the variable is for,
	// for the six whose suites the drivers group's note says ran against
	// their backends when their variables are set.
	Driver string

	Tests string
	// Required is set for a variable whose tests fail rather than skip when
	// it is empty, which fails the run.
	Required bool
	// unneeded reports whether another variable supplies what this one would,
	// so that its tests run with it empty.
	unneeded func(getenv func(string) string) bool
}

// faultTests are what the four fault injector variables are for: the
// memcached driver module's tests through a toxiproxy fault injector skip
// when any one of them is empty. The module's fault classification injects
// its faults in a wrapper inside the process and runs without them.
// dev/integration's wire-fault tests reach the fault injector through its own
// resolver and proxy ports, and the resolver takes the compose file's address
// for a variable that is empty, so they are not among these.
const faultTests = "the memcached driver module's own tests through a toxiproxy fault injector"

// backends are every address make coverage-integration exports, as make
// integration does, and what each is for. The first six are the drivers
// group's note's, in the order it names them. With IQKVS_IT set, the driver
// module tests that read IQKVS_REDIS_SERVERS, IQKVS_MEMCACHED_ADDR or
// IQKVS_ETCD_ENDPOINTS fail when it is empty, which fails the run, and every
// other driver module test described here skips, or leaves out a subtest,
// when its address is empty. make coverage-integration defaults every one of
// the variables, and an operator with no backend for one exports it empty, as
// for make integration.
//
// What each is for is said of the driver modules' own tests. The dev module's
// tests that reach the stack through dev/integration, among them a
// conformance run of both Redis drivers against the cluster, take their
// addresses from its resolver, so an empty variable here keeps none of them
// off a backend, and they are not named.
var backends = []backend{
	{
		Var: "IQKVS_REDIS_SERVERS", Driver: "Redis", Required: true,
		Tests: "the two Redis driver modules' own conformance suites and other tests against the servers it names",
	},
	{
		Var: "IQKVS_MEMCACHED_ADDR", Driver: "memcached", Required: true,
		Tests: "the memcached driver module's own conformance suite and other tests against the servers it names",
	},
	{
		Var: "IQKVS_ETCD_ENDPOINTS", Driver: "etcd", Required: true,
		Tests: "the etcd driver module's own conformance suite and other tests against the deployment it names",
	},
	{
		Var: "IQKVS_DYNAMODB_ADDR", Driver: "DynamoDB",
		Tests: "the DynamoDB driver module's own conformance suite, the driver report and other tests against DynamoDB Local",
	},
	{
		Var: "IQKVS_CONSUL_ADDR", Driver: "Consul",
		Tests: "the Consul driver module's own conformance suite, the driver report and other tests against an agent",
	},
	{
		Var: "IQKVS_FIRESTORE_ADDR", Driver: "Firestore",
		Tests: "the Firestore driver module's own conformance suite, the driver report and other tests against the Firestore emulator",
	},
	// The SQL engines' addresses, which each group of the SQL build adds
	// inside its own block.
	// --- SQL: postgres-base
	{Var: "IQKVS_POSTGRES15_ADDR", Tests: "the PostgreSQL driver module's own conformance suite and other tests against PostgreSQL 15"},
	{Var: "IQKVS_POSTGRES18_ADDR", Tests: "the PostgreSQL driver module's own conformance suite, benchmarks and other tests against PostgreSQL 18"},
	// --- SQL: mysql-base
	{Var: "IQKVS_MYSQL_ADDR", Tests: "the MySQL driver module's own conformance suite, benchmarks and other tests against MySQL 8.4"},
	{Var: "IQKVS_MARIADB_ADDR", Tests: "the MySQL driver module's own conformance suite and other tests against MariaDB 11.8"},
	// --- SQL: coverage
	{Var: "IQKVS_MYSQL9_ADDR", Tests: "the MySQL driver module's own conformance suite and other tests against MySQL 9"},
	{Var: "IQKVS_MARIADB12_ADDR", Tests: "the MySQL driver module's own conformance suite and other tests against MariaDB 12"},
	{Var: "IQKVS_POSTGRES_PGBOUNCER_ADDR", Tests: "the PostgreSQL driver module's own conformance and SQL suites through PgBouncer in transaction pooling mode"},
	{Var: "IQKVS_REDIS_CLUSTER", Tests: "the two Redis driver modules' own conformance suites and other tests against the cluster it names"},
	{Var: "IQKVS_REDIS_ACL_ADDR", Tests: "the two Redis driver modules' own access control tests against the server it names"},
	{
		Var:   "IQKVS_MEMCACHED_ADDR_SECOND",
		Tests: "the memcached driver module's own placement comparison that takes its second server from it",
		// The comparison takes the first two of IQKVS_MEMCACHED_ADDR and
		// this, so it needs this only when that names one server.
		unneeded: func(getenv func(string) string) bool {
			return len(strings.Split(getenv("IQKVS_MEMCACHED_ADDR"), ",")) > 1
		},
	},
	{Var: "IQKVS_ETCD_ENDPOINTS_ALT", Tests: "the etcd driver module's own conformance suite and other tests against its other pinned version"},
	{Var: "IQKVS_ETCD_CLUSTER", Tests: "the etcd driver module's own tests against the three-member cluster it names"},
	{Var: "IQKVS_IT_TOXIPROXY_ADDR", Tests: faultTests},
	{Var: "IQKVS_IT_MEMCACHED_UPSTREAM", Tests: faultTests},
	{Var: "IQKVS_IT_TOXIPROXY_PROXY_ADDR", Tests: faultTests},
	{Var: "IQKVS_IT_TOXIPROXY_PROXY_LISTEN", Tests: faultTests},
}

// stack reads from the environment whether the run uses the container stack,
// which IQKVS_IT says, and, when it does, which addresses it still lacks:
// those whose variable is empty, less one whose tests another supplies.
func stack(getenv func(string) string) (integration bool, unreached []backend) {
	if getenv("IQKVS_IT") == "" {
		return false, nil
	}
	for _, b := range backends {
		if getenv(b.Var) == "" && (b.unneeded == nil || !b.unneeded(getenv)) {
			unreached = append(unreached, b)
		}
	}
	return true, unreached
}

// driversNote says what the drivers group's figure was measured against.
func driversNote(integration bool, unreached []backend) string {
	if !integration {
		return "driver/file and every driver module, measured without the container stack: the Redis, memcached, " +
			"etcd, DynamoDB, Consul and Firestore drivers' conformance needs a container, so what is counted for them is " +
			"what runs without one"
	}
	empty := func(b backend) bool {
		return slices.ContainsFunc(unreached, func(u backend) bool { return u.Var == b.Var })
	}
	var ran, tests []string
	byTests := map[string][]string{}
	for _, b := range backends {
		switch {
		case empty(b):
			if _, seen := byTests[b.Tests]; !seen {
				tests = append(tests, b.Tests)
			}
			byTests[b.Tests] = append(byTests[b.Tests], b.Var)
		case b.Driver != "":
			ran = append(ran, b.Driver)
		}
	}
	var note strings.Builder
	note.WriteString("driver/file and every driver module, measured with the container stack up and IQKVS_IT set")
	switch len(ran) {
	case 1:
		note.WriteString(", so the " + ran[0] + " driver's conformance suite ran against its backend")
	default:
		if len(ran) > 1 {
			note.WriteString(", so the " + list(ran) + " drivers' conformance suites ran against their backends")
		}
	}

	for _, t := range tests {
		vars := byTests[t]
		verb := " was empty"
		if len(vars) > 1 {
			verb = " were empty"
		}
		note.WriteString("; " + list(vars) + verb + ", so " + t + " did not run")
	}
	return note.String()
}

// list joins names as a sentence does: "a", "a and b", "a, b and c".
func list(names []string) string {
	if len(names) < 2 {
		return strings.Join(names, "")
	}
	return strings.Join(names[:len(names)-1], ", ") + " and " + names[len(names)-1]
}

// groups is section 3's table, spelled as this repository's layout. nested
// is the workspace's modules other than the root, by directory; integration
// and unreached are what stack read.
func groups(nested []string, integration bool, unreached []backend) []group {
	memory := func(p string) bool { return p == root+"/memory" || strings.HasPrefix(p, root+"/memory/") }
	driver := func(p string) bool { return strings.HasPrefix(p, root+"/driver/") }
	return []group{
		{
			Name: "core", Floor: 90,
			Match: func(p string) bool {
				return inRootModule(p, nested) && !memory(p) && !driver(p) && !strings.HasPrefix(p, root+"/dev")
			},
			Note: "the root module less the memory engines and driver/file",
		},
		{
			Name: "memory", Floor: 95,
			Match: func(p string) bool { return inRootModule(p, nested) && memory(p) },
			Note:  "memory/... in the root module",
		},
		{
			Name: "drivers", Floor: 85,
			Match: driver,
			Note:  driversNote(integration, unreached),
		},
	}
}

// workspaceModules lists the workspace's modules by directory, the root as
// ".", in the order go.work gives them.
func workspaceModules() ([]string, error) {
	out, err := output(".", "go", "list", "-m", "-f", "{{.Dir}}")
	if err != nil {
		return nil, fmt.Errorf("listing the workspace's modules: %w", err)
	}
	here, err := os.Getwd()
	if err != nil {
		return nil, err
	}
	var mods []string
	for line := range strings.SplitSeq(out, "\n") {
		if line == "" {
			continue
		}
		rel, err := filepath.Rel(here, line)
		if err != nil || strings.HasPrefix(rel, "..") {
			continue
		}
		mods = append(mods, filepath.ToSlash(rel))
	}
	return mods, nil
}

// Result is what one run measured.
type Result struct {
	Date   string `json:"date"`
	Commit string `json:"commit"`
	Go     string `json:"go"`
	// Integration records that the container stack was up, which decides
	// what the drivers group's figure means.
	Integration bool `json:"integration"`
	// Unreached names the address variables that were empty although the
	// stack was up, so that the tests they are for did not run against a
	// backend. The drivers group's note names each with a description of
	// those tests.
	Unreached []string      `json:"unreached,omitempty"`
	Groups    []GroupResult `json:"groups"`
}

// GroupResult is one group's count.
type GroupResult struct {
	Name     string          `json:"name"`
	Floor    float64         `json:"floor"`
	Note     string          `json:"note"`
	Covered  int64           `json:"covered"`
	Total    int64           `json:"total"`
	Packages []PackageResult `json:"packages"`
}

// PackageResult is one package's count.
type PackageResult struct {
	Path    string `json:"path"`
	Covered int64  `json:"covered"`
	Total   int64  `json:"total"`
}

// Percent is covered over total, in percent.
func (g GroupResult) Percent() float64 { return percent(g.Covered, g.Total) }

func percent(covered, total int64) float64 {
	if total == 0 {
		return 0
	}
	return 100 * float64(covered) / float64(total)
}

func main() {
	run := flag.Bool("run", false, "run the tests and write the data")
	check := flag.Bool("check", false, "fail if the page does not match the data")
	profile := flag.String("profile", "", "with --run, also write the union of every module's profile here")
	timeout := flag.Duration("timeout", defaultTimeout, "with --run, each test binary's limit, passed to go test; 0 means none")
	flag.Parse()
	if *profile != "" && !*run {
		fmt.Fprintln(os.Stderr, "coverage: --profile needs --run")
		os.Exit(2)
	}
	if *timeout < 0 {
		fmt.Fprintln(os.Stderr, "coverage: --timeout cannot be negative")
		os.Exit(2)
	}
	if err := do(*run, *check, *profile, *timeout); err != nil {
		fmt.Fprintln(os.Stderr, "coverage:", err)
		os.Exit(1)
	}
}

func do(run, check bool, profile string, timeout time.Duration) error {
	if run {
		res, err := measure(profile, timeout)
		if err != nil {
			return err
		}
		b, err := json.MarshalIndent(res, "", "  ")
		if err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(dataPath), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(dataPath, append(b, '\n'), 0o644); err != nil {
			return err
		}
	}
	region, groups, err := renderData(dataPath)
	if err != nil {
		return err
	}
	if err := sameFloors(groups); err != nil {
		return err
	}
	page, err := os.ReadFile(pagePath)
	if err != nil {
		return err
	}
	want, err := splice(string(page), region)
	if err != nil {
		return err
	}
	if check {
		if want != string(page) {
			return fmt.Errorf("%s does not match %s; run 'go run ./dev/tools/cmd/coverage'", pagePath, dataPath)
		}
		return nil
	}
	if err := os.WriteFile(pagePath, []byte(want), 0o644); err != nil {
		return err
	}
	for _, g := range groups {
		fmt.Printf("coverage: %s %.1f %% against a floor of %.0f %%\n", g.Name, g.Percent(), g.Floor)
	}
	return nil
}

// plan reads from getenv what a run is measured against, before any test
// runs. It records in the result whether the stack is up and every address
// variable that was empty and keeps tests off a backend, writes a line to w
// for each such variable describing the tests it keeps off one, which says
// that the run will fail when the variable is one a driver requires, and
// returns the groups, whose drivers note names the same variables with the
// same descriptions. nested is the workspace's modules other than the root,
// by directory.
//
// The line for a required variable says that its tests fail without it. It
// said too that the run stops at the first module whose tests fail, which it
// did, so that a later module that needed the variable, such as the second of
// the two Redis driver modules, was not tested. A module that fails no longer
// stops the run, so every module that needs the variable is tested, fails,
// and is named in the list the run ends with.
func plan(getenv func(string) string, w io.Writer, nested []string) (Result, []group) {
	integration, unreached := stack(getenv)
	res := Result{Integration: integration}
	for _, b := range unreached {
		switch {
		case b.Required:
			fmt.Fprintf(w, "coverage: IQKVS_IT is set and %s is empty, so the run will fail: %s fail without it\n",
				b.Var, b.Tests)
		default:
			fmt.Fprintf(w, "coverage: IQKVS_IT is set and %s is empty, so %s will not run\n", b.Var, b.Tests)
		}
		res.Unreached = append(res.Unreached, b.Var)
	}
	return res, groups(nested, integration, unreached)
}

// measure runs every module's tests once with a coverage profile over every
// package the groups count, and counts each group from the union.
func measure(profile string, timeout time.Duration) (Result, error) {
	commit, err := output(".", "git", "rev-parse", "--short", "HEAD")
	if err != nil {
		return Result{}, err
	}
	if dirty, _ := output(".", "git", "status", "--porcelain"); dirty != "" {
		commit += " (with uncommitted changes)"
	}
	goVersion, _ := output(".", "go", "env", "GOVERSION")

	mods, err := workspaceModules()
	if err != nil {
		return Result{}, err
	}
	nested := slices.DeleteFunc(slices.Clone(mods), func(m string) bool { return m == "." })
	res, gs := plan(os.Getenv, os.Stderr, nested)
	res.Date, res.Commit, res.Go = time.Now().UTC().Format(time.RFC3339), commit, goVersion

	var counted []string
	for _, mod := range mods {
		pkgs, err := output(mod, "go", "list", "-f", "{{.ImportPath}}", "./...")
		if err != nil {
			return Result{}, fmt.Errorf("%s: listing its packages: %w", mod, err)
		}
		for p := range strings.SplitSeq(pkgs, "\n") {
			if p != "" && slices.ContainsFunc(gs, func(g group) bool { return g.Match(p) }) {
				counted = append(counted, p)
			}
		}
	}
	slices.Sort(counted)

	blocks, err := profileModules(mods, counted, timeout, os.Stderr)
	if err != nil {
		return Result{}, err
	}

	if profile != "" {
		if err := writeProfile(profile, blocks); err != nil {
			return Result{}, err
		}
	}

	for _, g := range gs {
		gr := GroupResult{Name: g.Name, Floor: g.Floor, Note: g.Note}
		for _, p := range tally(blocks, g.Match) {
			gr.Covered += p.Covered
			gr.Total += p.Total
			gr.Packages = append(gr.Packages, p)
		}
		slices.SortFunc(gr.Packages, func(a, b PackageResult) int {
			if c := compareFloat(percent(a.Covered, a.Total), percent(b.Covered, b.Total)); c != 0 {
				return c
			}
			return strings.Compare(a.Path, b.Path)
		})
		res.Groups = append(res.Groups, gr)
	}
	return res, nil
}

// profileModules runs every module's tests with a coverage profile over the
// packages counted, and merges the profiles into one set of blocks.
//
// A module whose tests fail does not stop it. Its report is written to log
// when it fails, the modules after it are tested, and once every module has
// been tested the error names every package that failed, module by module,
// and a module that failed without naming one. The run used to stop at the first
// module whose tests failed, and since a failure is most often met in CI on a
// commit already pushed, a run named one failing module and the run after its
// fix named the next. The data and the page are not written when any module
// failed, as before: a module that failed records no coverage, and a figure
// without it would be low for a reason the page does not give.
func profileModules(mods, counted []string, timeout time.Duration, log io.Writer) (map[string]*block, error) {
	blocks := map[string]*block{}
	var failed []string
	nFailed := 0
	for _, mod := range mods {
		fmt.Fprintf(log, "coverage: %s\n", mod)
		profile, err := profileModule(mod, counted, timeout)
		var tf *testsFailed
		if errors.As(err, &tf) {
			fmt.Fprintf(log, "coverage: %s: %v\n", mod, err)
			nFailed++
			for _, p := range tf.packages {
				failed = append(failed, "  "+mod+": "+p)
			}
			if len(tf.packages) == 0 {
				failed = append(failed, "  "+mod+": the go command failed without naming a package; its report is above")
			}
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("%s: %w", mod, err)
		}
		err = merge(profile, blocks)
		_ = os.Remove(profile)
		if err != nil {
			return nil, err
		}
	}
	if nFailed > 0 {
		return nil, fmt.Errorf("the tests of %d of the %d modules failed, so neither the data nor the page is written; what failed:\n%s",
			nFailed, len(mods), strings.Join(failed, "\n"))
	}
	return blocks, nil
}

func compareFloat(a, b float64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

// profileModule runs a module's tests once with a coverage profile over the
// packages named, wherever in the workspace they are, and returns the
// profile's path. timeout is each test binary's limit, 0 for none.
func profileModule(dir string, pkgs []string, timeout time.Duration) (string, error) {
	f, err := os.CreateTemp("", "iqkvs-cover-*.out")
	if err != nil {
		return "", err
	}
	_ = f.Close()
	abs, err := filepath.Abs(f.Name())
	if err != nil {
		return "", err
	}
	cmd := exec.Command(goTool, "test", "-count=1", "-timeout="+timeout.String(), "-covermode=set",
		"-coverpkg="+strings.Join(pkgs, ","), "-coverprofile="+abs, "./...")
	cmd.Dir = dir
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Run(); err != nil {
		_ = os.Remove(abs)
		return "", &testsFailed{err: err, report: failureReport(out.String()), packages: failedPackages(out.String())}
	}
	return abs, nil
}

// testsFailed is a module's run of go test that failed: how it ended, the
// report failureReport made of its output, and the packages its FAIL lines
// named, in the order go test printed them.
type testsFailed struct {
	err      error
	report   string
	packages []string
}

func (e *testsFailed) Error() string {
	return fmt.Sprintf("the tests failed, so no coverage is recorded for them: %v\n%s", e.err, e.report)
}

func (e *testsFailed) Unwrap() error { return e.err }

// failedPackages returns the packages go test's FAIL lines name, as
// "path" for a package whose tests failed and as "path [build failed]" or
// "path [setup failed]" for one that did not build, without the time.
func failedPackages(out string) []string {
	var pkgs []string
	for line := range strings.SplitSeq(out, "\n") {
		rest, ok := strings.CutPrefix(line, "FAIL\t")
		if !ok {
			rest, ok = strings.CutPrefix(line, "FAIL ")
		}
		if pkg, _, _ := strings.Cut(strings.TrimSpace(rest), "\t"); ok && pkg != "" {
			pkgs = append(pkgs, pkg)
		}
	}
	return pkgs
}

// tailLines is how many of the output's last lines a failed module's report
// keeps.
const tailLines = 40

// failureReport is what an error says about a failed run: the lines that name
// what failed, then the failed tests' reports, then the last lines of the
// output.
//
// The last lines alone are not enough. A test that times out panics and
// prints every goroutine's stack, and a runtime fatal error such as a stack
// overflow or concurrent map writes prints stacks too, so its test binary's
// output ends in stacks, and go test prints the packages that come after it
// below them. The panic's or the fatal error's first line and the tests a
// timeout found running can be thousands of lines above the end of the
// output; a test that fails early in a long run is as far from the end, and
// so are the compiler's or vet's errors for a package that does not build
// when the lines go test prints below them are many: those of the packages
// after it, or, when the package is one the run counts and its own code does
// not compile, the [build failed] lines of the module's packages, none of
// which then builds.
func failureReport(out string) string {
	causes, tests := whatFailed(out)
	if len(causes) == 0 && len(tests) == 0 {
		return tail(out, tailLines)
	}
	var b strings.Builder
	if len(causes) > 0 {
		b.WriteString("what failed:\n" + strings.Join(causes, "\n") + "\n")
	}
	if len(tests) > 0 {
		b.WriteString("the tests that failed:\n" + strings.Join(tests, "\n") + "\n")
	}
	fmt.Fprintf(&b, "the last %d lines of the output:\n", tailLines)
	return b.String() + tail(out, tailLines)
}

// maxTestLines bounds the failed tests' reports whatFailed keeps, since a
// change that fails every test in a package would otherwise repeat the whole
// output.
const maxTestLines = 100

// maxBuildLines bounds the lines whatFailed keeps under one package's build
// header. The compiler stops at ten errors, but vet reports every call it
// refuses.
const maxBuildLines = 20

// importPath is a path as go test prints it in a build header. It has no
// blank or bracket in it, and it has a '/' or a '.' in it, as every package of
// the workspace's modules, which are the modules the tool tests, and of the
// modules they require does.
const importPath = `[^\s\[\]]*[./][^\s\[\]]*`

// buildHeader is the line go test prints above a package's compiler, vet or
// setup errors: "# path", "# path [path.test]" for the package built with its
// tests, or "# [path]" for vet's. A heading a failing test printed is taken
// for one when it has one of those shapes with a '/' or a '.' in each path,
// such as "# notes.md", "# [notes.md]" or "# summary.txt [draft.v2]", and a
// heading of any other shape is not, such as "# Rendered page" or
// "# Coverage". Nor is the header of a standard library package whose path has
// neither, such as net's.
var buildHeader = regexp.MustCompile(`^# (\[` + importPath + `\]|` + importPath + `( \[` + importPath + `\])?)$`)

// whatFailed picks out of go test's output the lines that say what failed,
// each part in the order go test printed it.
//
// causes are every panic or fatal error with the lines indented under it,
// which for a timeout are the tests it found running; every package's build
// header with the compiler's, vet's or the go command's errors under it, up
// to maxBuildLines of them; every line in which go test says why a test
// binary ended (that go test killed it for running too long, that it left its
// output open after exiting, or the signal that ended it, which is all the
// output says of a binary the kernel killed for using too much memory); and
// every FAIL line naming a package. All of them are kept: a panic or a fatal
// error ends its test binary, a package that does not build has no test
// binary, and go test says once why a binary ended and prints one FAIL line
// for a package, so there are few of them for each package. A fatal error
// prints no --- FAIL line, and a package that does not build prints only
// "[build failed]" or "[setup failed]" on its FAIL line, so without their own
// lines here the report would name the package and not what went wrong in it.
//
// tests are every --- FAIL line of a test or subtest with the lines indented
// under it, which are the test's own messages. Only the first maxTestLines of
// them are kept, with a count of the lines left out. They are bounded apart
// from the causes because go test prints packages in the order of their
// import paths, so one package's many failed tests would otherwise push a
// later package's timeout and FAIL line out of the report.
func whatFailed(out string) (causes, tests []string) {
	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	for i := 0; i < len(lines); i++ {
		line := lines[i]
		var into *[]string
		switch {
		case strings.HasPrefix(line, "panic: "), strings.HasPrefix(line, "fatal error: "):
			into = &causes
		case buildHeader.MatchString(line):
			causes = append(causes, line)
			var under []string
			for i+1 < len(lines) && !endsBuildOutput(lines[i+1]) {
				i++
				under = append(under, lines[i])
			}
			if len(under) > maxBuildLines {
				under = append(under[:maxBuildLines], fmt.Sprintf("... and %d more lines", len(under)-maxBuildLines))
			}
			causes = append(causes, under...)
			continue
		case strings.HasPrefix(line, "*** Test "), strings.HasPrefix(line, "signal: "):
			causes = append(causes, line)
			continue
		case strings.HasPrefix(strings.TrimLeft(line, " \t"), "--- FAIL"):
			into = &tests
		case strings.HasPrefix(line, "FAIL\t"), strings.HasPrefix(line, "FAIL "):
			causes = append(causes, line)
			continue
		default:
			continue
		}
		*into = append(*into, line)
		for depth := indent(line); i+1 < len(lines) && indent(lines[i+1]) > depth; {
			i++
			*into = append(*into, lines[i])
		}
	}
	if len(tests) > maxTestLines {
		more := len(tests) - maxTestLines
		tests = append(tests[:maxTestLines], fmt.Sprintf("... and %d more lines", more))
	}
	return causes, tests
}

// endsBuildOutput reports whether a line ends the errors under a build
// header: a blank line, another header, or a line go test prints of its own.
// The compiler indents the lines that continue an error, and go test prints a
// package without tests as an indented line ending in its coverage, which
// may come straight after another package's errors, since go test prints a
// build's output when the build ends.
func endsBuildOutput(line string) bool {
	if strings.TrimSpace(line) == "" || buildHeader.MatchString(line) {
		return true
	}
	for _, p := range []string{"ok  ", "?   ", "FAIL", "PASS", "--- ", "=== ", "panic: ", "fatal error: ", "*** Test ", "signal: "} {
		if strings.HasPrefix(line, p) {
			return true
		}
	}
	return strings.HasPrefix(line, "\t") && strings.Contains(line, "\tcoverage: ")
}

// indent is the width of a line's leading blanks, and -1 for a blank line,
// which ends whatever was indented above it.
func indent(line string) int {
	body := strings.TrimLeft(line, " \t")
	if body == "" {
		return -1
	}
	return len(line) - len(body)
}

func tail(s string, n int) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}

// block is one basic block of a profile, by its position.
type block struct {
	stmts   int64
	covered bool
}

// merge adds a profile's blocks to blocks. A block that appears more than
// once, in one profile or across several, counts once and counts as covered if
// any run covered it.
func merge(profile string, blocks map[string]*block) error {
	f, err := os.Open(profile)
	if err != nil {
		return err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "mode:") || line == "" {
			continue
		}
		// file.go:12.3,14.5 2 1
		fields := strings.Fields(line)
		if len(fields) != 3 {
			return fmt.Errorf("a profile line this does not read: %q", line)
		}
		stmts, err1 := strconv.ParseInt(fields[1], 10, 64)
		hits, err2 := strconv.ParseInt(fields[2], 10, 64)
		if err1 != nil || err2 != nil {
			return fmt.Errorf("a profile line this does not read: %q", line)
		}
		b, ok := blocks[fields[0]]
		if !ok {
			b = &block{stmts: stmts}
			blocks[fields[0]] = b
		}
		b.covered = b.covered || hits > 0
	}
	return sc.Err()
}

// writeProfile writes blocks as one profile in set mode, which is the union
// the figures were counted from and what go tool cover reads.
func writeProfile(path string, blocks map[string]*block) error {
	positions := slices.Sorted(maps.Keys(blocks))
	var b strings.Builder
	b.WriteString("mode: set\n")
	for _, pos := range positions {
		hit := 0
		if blocks[pos].covered {
			hit = 1
		}
		fmt.Fprintf(&b, "%s %d %d\n", pos, blocks[pos].stmts, hit)
	}
	return os.WriteFile(path, []byte(b.String()), 0o644)
}

// tally counts the blocks of the packages match accepts, per package.
func tally(blocks map[string]*block, match func(string) bool) []PackageResult {
	perPkg := map[string]*PackageResult{}
	for pos, b := range blocks {
		file := pos[:strings.LastIndex(pos, ":")]
		pkg := filepath.ToSlash(filepath.Dir(file))
		if !match(pkg) {
			continue
		}
		p, ok := perPkg[pkg]
		if !ok {
			p = &PackageResult{Path: pkg}
			perPkg[pkg] = p
		}
		p.Total += b.stmts
		if b.covered {
			p.Covered += b.stmts
		}
	}
	out := make([]PackageResult, 0, len(perPkg))
	for _, p := range perPkg {
		out = append(out, *p)
	}
	return out
}

func output(dir, name string, args ...string) (string, error) {
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	b, err := cmd.Output()
	return strings.TrimSpace(string(b)), err
}

// notMeasured is the region before the first run has written any data, so
// that the tool can be committed before the commit it measures exists.
const notMeasured = "Not measured yet: `make coverage` writes the data this section is rendered from.\n"

// renderData draws the generated region from the data file at path, and
// returns the groups it drew, or says there is no data.
func renderData(path string) (string, []GroupResult, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return notMeasured, nil, nil
	}
	if err != nil {
		return "", nil, err
	}
	var res Result
	if err := json.Unmarshal(b, &res); err != nil {
		return "", nil, fmt.Errorf("%s: %w", path, err)
	}
	return render(res), res.Groups, nil
}

// sameFloors reports an error when the data was measured against floors other
// than section 3's, as this tool spells them. A page rendered from such data
// would judge each group against a floor the design no longer sets, so
// a change of floor is not done until the groups have been measured again.
func sameFloors(measured []GroupResult) error {
	want := map[string]float64{}
	for _, g := range groups(nil, false, nil) {
		want[g.Name] = g.Floor
	}
	var stale []string
	for _, g := range measured {
		if f, ok := want[g.Name]; ok && f != g.Floor {
			stale = append(stale, fmt.Sprintf("%s at %.0f %% rather than %.0f %%", g.Name, g.Floor, f))
		}
	}
	if len(stale) > 0 {
		return fmt.Errorf("%s was measured against other floors (%s); measure again with make coverage or make coverage-integration",
			dataPath, strings.Join(stale, ", "))
	}
	return nil
}

// render draws the generated region.
func render(res Result) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Measured %s at commit `%s` with %s.\n\n", res.Date, res.Commit, res.Go)
	b.WriteString("| Group | Floor | Measured | Statements | Standing |\n|---|---:|---:|---:|---|\n")
	for _, g := range res.Groups {
		standing := "at or above its floor"
		if g.Percent() < g.Floor {
			standing = "**under its floor**"
		}
		fmt.Fprintf(&b, "| %s | %.0f %% `[target]` | %.1f %% `[measured]` | %d of %d | %s |\n",
			g.Name, g.Floor, g.Percent(), g.Covered, g.Total, standing)
	}
	for _, g := range res.Groups {
		fmt.Fprintf(&b, "\n### %s\n\n%s.\n\n", g.Name, capitalise(g.Note))
		if g.Percent() >= g.Floor {
			fmt.Fprintf(&b, "At %.1f %% `[measured]`, above its floor.\n", g.Percent())
			continue
		}
		fmt.Fprintf(&b, "At %.1f %% `[measured]`, under its floor of %.0f %% `[target]`. The packages that put it there, lowest first:\n\n",
			g.Percent(), g.Floor)
		b.WriteString("| Package | Measured | Statements |\n|---|---:|---:|\n")
		for _, p := range g.Packages {
			pc := percent(p.Covered, p.Total)
			if pc >= g.Floor {
				continue
			}
			fmt.Fprintf(&b, "| `%s` | %.1f %% `[measured]` | %d of %d |\n", p.Path, pc, p.Covered, p.Total)
		}
	}
	return b.String()
}

func capitalise(s string) string {
	if s == "" {
		return s
	}
	return strings.ToUpper(s[:1]) + s[1:]
}

// splice replaces the generated region of page with region.
func splice(page, region string) (string, error) {
	i := strings.Index(page, begin)
	j := strings.Index(page, end)
	if i < 0 || j < i {
		return "", fmt.Errorf("%s has no %s ... %s region", pagePath, begin, end)
	}
	return page[:i+len(begin)] + "\n" + region + page[j:], nil
}
