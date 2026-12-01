package integration

import (
	"maps"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// The fourth place the ports are written, and the one that decides whether a
// run reaches them at all.
//
// The compose file publishes the ports, the switch in this package dials them
// and the README's table describes them, and none of those three puts an
// address in front of a driver suite. Each remote driver is a module of its
// own and none of them may require this package, so what a driver suite has is
// the name of an environment variable; what puts a value in that variable, for
// the documented command, is the makefile. A target that guarantees the flag
// and no address turns most of the table into skips and the etcd conformance
// run into a failure, and still exits zero, which is why this file exists.
//
// The reconciliation is the same arrangement as compose_test.go's: the
// makefile is read as the statement it is, and a disagreement with the ports
// this package dials stops a run and names itself.
const makefilePath = "../../Makefile"

// backendDefault is one address variable the integration target guarantees.
type backendDefault struct {
	// variable is the name a driver suite reads.
	variable string
	// services are the backends the default value must name, in the order it
	// names them, because an address list whose entries moved is a suite
	// talking to the wrong server under the right name.
	services []Service
	// named says the value is a list of name=host:port rather than of
	// addresses, which is the form the Redis matrix takes so that a failure
	// reports the version rather than the port.
	named bool
}

// backendDefaults returns every backend address the documented command has to
// supply, and what each one is an address of.
//
// The variable names are the driver suites' own and are repeated here rather
// than imported, because importing them is exactly what a driver module may
// not do in the other direction: this package is in the development module and
// a driver must not require it. What the repetition costs is this list going
// stale, and what it buys is the makefile being checked against something.
func backendDefaults() []backendDefault {
	return []backendDefault{
		{
			variable: "IQKVS_REDIS_SERVERS",
			services: []Service{Redis7, Redis8, Valkey8, Valkey9},
			named:    true,
		},
		{
			variable: "IQKVS_REDIS_CLUSTER",
			services: []Service{RedisCluster1, RedisCluster2, RedisCluster3},
		},
		{
			variable: "IQKVS_REDIS_ACL_ADDR",
			services: []Service{RedisACL},
		},
		{
			variable: "IQKVS_MEMCACHED_ADDR",
			services: []Service{Memcached},
		},
		{
			variable: "IQKVS_MEMCACHED_ADDR_SECOND",
			services: []Service{Memcached2},
		},
		{
			variable: "IQKVS_ETCD_ENDPOINTS",
			services: []Service{Etcd36},
		},
		{
			variable: "IQKVS_ETCD_ENDPOINTS_ALT",
			services: []Service{Etcd37},
		},
		{
			variable: "IQKVS_ETCD_CLUSTER",
			services: []Service{EtcdC1, EtcdC2, EtcdC3},
		},
		{
			variable: "IQKVS_DYNAMODB_ADDR",
			services: []Service{DynamoDB},
		},
		{
			variable: "IQKVS_CONSUL_ADDR",
			services: []Service{Consul},
		},
		{
			variable: "IQKVS_FIRESTORE_ADDR",
			services: []Service{Firestore},
		},
		// --- SQL: postgres-base
		{
			variable: "IQKVS_POSTGRES15_ADDR",
			services: []Service{Postgres15},
		},
		{
			variable: "IQKVS_POSTGRES18_ADDR",
			services: []Service{Postgres18},
		},
		// --- SQL: mysql-base
		{
			variable: "IQKVS_MYSQL_ADDR",
			services: []Service{MySQL84},
		},
		{
			variable: "IQKVS_MARIADB_ADDR",
			services: []Service{MariaDB118},
		},
		// --- SQL: coverage
		{
			variable: "IQKVS_MYSQL9_ADDR",
			services: []Service{MySQL9},
		},
		{
			variable: "IQKVS_MARIADB12_ADDR",
			services: []Service{MariaDB12},
		},
		{
			variable: "IQKVS_POSTGRES_PGBOUNCER_ADDR",
			services: []Service{PgBouncer},
		},
	}
}

// makefileDefaults returns the variables the makefile defaults with `?=`,
// which is the assignment that leaves an operator's own value alone.
//
// A plain `=` would be a different thing entirely and is reported as a missing
// default rather than passed over, because a target that overrode the address
// an operator exported would point their run at this machine's containers.
func makefileDefaults(tb testing.TB) map[string]string {
	tb.Helper()

	content, err := os.ReadFile(makefilePath)
	if err != nil {
		tb.Fatalf("reading the makefile: %v", err)
	}

	out := map[string]string{}
	for line := range strings.SplitSeq(string(content), "\n") {
		if strings.HasPrefix(line, "\t") || strings.HasPrefix(strings.TrimSpace(line), "#") {
			continue
		}
		name, value, ok := strings.Cut(line, "?=")
		if !ok {
			continue
		}
		name = strings.TrimSpace(name)
		if name == "" || strings.ContainsAny(name, " \t") {
			continue
		}
		out[name] = strings.TrimSpace(value)
	}
	return out
}

// integrationExports returns the variables the integration target puts into
// the environment of the test processes it starts.
//
// Make does not hand its own variables to a recipe, so a default that is not
// exported here is a default no driver suite ever sees. That is the half of
// the defect that would survive adding the assignments and nothing else.
func integrationExports(tb testing.TB) map[string]bool {
	tb.Helper()
	return targetExports(tb, "integration")
}

// exportName finds the variables a line of shell exports.
var exportName = regexp.MustCompile(`export ([A-Z0-9_]+)=`)

// makeExport finds a variable make's export directive exports: a line of the
// makefile, not of a recipe, that begins with export.
var makeExport = regexp.MustCompile(`^export ([A-Z0-9_]+)\s*(?:$|[:?+]?=)`)

// targetExports returns the variables a target's recipe exports to the go
// command it runs, counting the shared list it names as $(it_exports) as its
// own, since that list is how the integration run and the coverage run with
// the stack up are kept pointed at the same addresses.
func targetExports(tb testing.TB, target string) map[string]bool {
	tb.Helper()

	content, err := os.ReadFile(makefilePath)
	if err != nil {
		tb.Fatalf("reading the makefile: %v", err)
	}
	return exportsReachingGo(string(content), target)
}

// exportsReachingGo returns the variables target's recipe in makefile exports
// to a $(GO) command.
//
// Make hands each line of a recipe to a shell of its own, so an export reaches
// only what runs after it in the same shell. A line continued with a backslash
// is one shell with the next, and they are joined before anything is read; an
// export then counts when $(GO) comes after it on the line it was joined into.
// `@$(it_exports)` on a line of its own, followed by the command on the next,
// exports every address to a shell that exits at once and none to the command.
// A variable the makefile exports with make's own export directive, outside
// any recipe, is in the environment of every command every recipe runs.
func exportsReachingGo(makefile, target string) map[string]bool {
	lines := strings.Split(makefile, "\n")

	out := map[string]bool{}
	shared := ""
	for _, line := range logicalLines(lines) {
		if rest, ok := strings.CutPrefix(line, "it_exports ="); ok {
			shared = rest
		}
		if m := makeExport.FindStringSubmatch(line); m != nil {
			out[m[1]] = true
		}
	}

	var recipe []string
	inTarget := false
	for _, line := range lines {
		if strings.HasPrefix(line, target+":") {
			inTarget = true
			continue
		}
		if inTarget && !strings.HasPrefix(line, "\t") {
			break
		}
		if inTarget {
			recipe = append(recipe, line)
		}
	}

	for _, line := range logicalLines(recipe) {
		line = strings.ReplaceAll(line, "$(it_exports)", shared)
		last := strings.LastIndex(line, "$(GO)")
		for _, m := range exportName.FindAllStringSubmatchIndex(line, -1) {
			if m[0] < last {
				out[line[m[2]:m[3]]] = true
			}
		}
	}
	return out
}

// logicalLines joins every line that ends in a backslash to the one after it,
// which is how make reads a variable's value and how it hands a recipe line
// to the shell.
func logicalLines(lines []string) []string {
	var out []string
	var cur strings.Builder
	for _, line := range lines {
		body, continued := strings.CutSuffix(line, "\\")
		cur.WriteString(body)
		if continued {
			cur.WriteString(" ")
			continue
		}
		out = append(out, cur.String())
		cur.Reset()
	}
	if cur.Len() > 0 {
		out = append(out, cur.String())
	}
	return out
}

// An export reaches the go command only when the two are one shell line, and
// the test that holds the coverage run to the integration run's addresses is
// only as good as that reading of the makefile.
func TestAnExportCountsOnlyOnTheShellLineThatRunsGo(t *testing.T) {
	const shared = "it_exports = export IQKVS_A=\"$(IQKVS_A)\"; \\\n\texport IQKVS_B=\"$(IQKVS_B)\";\n\n"
	for _, tc := range []struct {
		name, recipe string
		want         []string
	}{
		{"the list and the command on one line", "\t@$(it_exports) $(GO) run ./x\n", []string{"IQKVS_A", "IQKVS_B"}},
		{"the list continued onto the command", "\t@$(it_exports) \\\n\tfailed=0; \\\n\t$(GO) test ./...\n", []string{"IQKVS_A", "IQKVS_B"}},
		{"the list on a line of its own", "\t@$(it_exports)\n\t@$(GO) run ./x\n", nil},
		{"the list after the command", "\t@$(GO) run ./x; $(it_exports)\n", nil},
		{"the list and no go command", "\t@$(it_exports) echo done\n", nil},
		{"an export on the command's line", "\t@export IQKVS_C=1; $(GO) test ./...\n", []string{"IQKVS_C"}},
		{"an export on a line of its own", "\t@export IQKVS_C=1\n\t@$(GO) test ./...\n", nil},
		{"an export after the command", "\t@$(GO) test ./...; export IQKVS_C=1\n", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := exportsReachingGo(shared+"run:\n"+tc.recipe+"\nother:\n\t@export IQKVS_D=1; $(GO) vet\n", "run")
			want := map[string]bool{}
			for _, name := range tc.want {
				want[name] = true
			}
			if !maps.Equal(got, want) {
				t.Errorf("the recipe\n%s\nis read as exporting %v to the go command, want %v", tc.recipe, slices.Sorted(maps.Keys(got)), tc.want)
			}
		})
	}
}

// A variable make exports outside any recipe reaches every recipe's commands,
// and one a recipe's shell exports on its own line reaches none of them.
func TestAVariableMakeExportsReachesEveryRecipe(t *testing.T) {
	for _, tc := range []struct {
		name, makefile string
		want           []string
	}{
		{"exported after its default", "IQKVS_E ?= 16\nexport IQKVS_E\n", []string{"IQKVS_E"}},
		{"exported where it is set", "export IQKVS_E := 16\n", []string{"IQKVS_E"}},
		{"exported with ?=", "export IQKVS_E ?= 16\n", []string{"IQKVS_E"}},
		{"not exported", "IQKVS_E ?= 16\n", nil},
		{"exported by a recipe's shell", "IQKVS_E ?= 16\nother:\n\texport IQKVS_E\n", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := exportsReachingGo(tc.makefile+"run:\n\t@$(GO) test ./...\n", "run")
			want := map[string]bool{}
			for _, name := range tc.want {
				want[name] = true
			}
			if !maps.Equal(got, want) {
				t.Errorf("the makefile\n%s\nis read as exporting %v to the go command, want %v", tc.makefile, slices.Sorted(maps.Keys(got)), tc.want)
			}
		})
	}
}

// The coverage run with the stack up measures the drivers against the same
// backends the integration run tests them against, so it exports the same
// addresses. A second list would be a copy that nothing reconciles.
func TestTheCoverageRunReachesTheIntegrationStack(t *testing.T) {
	want, got := targetExports(t, "integration"), targetExports(t, "coverage-integration")
	if len(want) == 0 {
		t.Fatal("the integration target exports nothing, so this comparison would pass on nothing")
	}
	for name := range want {
		if !got[name] {
			t.Errorf("coverage-integration does not export %s, which the integration run does", name)
		}
	}
}

// The documented command has to reach the work it claims to run, and every
// address in it has to be the address of the service it names.
//
// Two failures rather than one, because they send a reader to different
// places: a variable with no default at all is a suite that skipped or failed
// for want of an address, and a default naming the wrong port is a suite that
// talked to whatever else is listening there.
func TestTheIntegrationTargetSuppliesEveryBackendAddress(t *testing.T) {
	defaults := makefileDefaults(t)
	exported := integrationExports(t)

	for _, want := range backendDefaults() {
		value, defaulted := defaults[want.variable]
		if !defaulted {
			t.Errorf("the makefile does not default %s, so the documented command runs that suite without an address", want.variable)
			continue
		}
		if !exported[want.variable] {
			t.Errorf("the integration target does not export %s, so the value it defaults reaches no test process", want.variable)
		}

		entries := strings.Split(value, ",")
		if len(entries) != len(want.services) {
			t.Errorf("%s names %d addresses and the stack has %d for it: %q", want.variable, len(entries), len(want.services), value)
			continue
		}
		for i, entry := range entries {
			svc := want.services[i]
			addr := strings.TrimSpace(entry)
			if want.named {
				name, rest, ok := strings.Cut(addr, "=")
				if !ok {
					t.Errorf("%s entry %q does not name its server, and a failure in that table has to say which version produced it", want.variable, entry)
					continue
				}
				if name != string(svc) {
					t.Errorf("%s names entry %d %q and the compose service is %s", want.variable, i, name, svc)
				}
				addr = rest
			}
			checkLoopbackAddress(t, want.variable, svc, addr)
		}
	}
}

// checkLoopbackAddress holds one default to the port this package dials and to
// the interface the whole stack is on.
//
// Loopback rather than any reachable address, because a default nobody chose
// must not be able to point a suite that clears a prefix at a colleague's
// server. An operator who means to do that exports the variable themselves,
// which is what [AllowNonLocalVar] is for.
func checkLoopbackAddress(tb testing.TB, variable string, svc Service, addr string) {
	tb.Helper()

	host, port, ok := strings.Cut(addr, ":")
	if !ok {
		tb.Errorf("%s gives %s the address %q, which has no port", variable, svc, addr)
		return
	}
	if host != "127.0.0.1" {
		tb.Errorf("%s gives %s the host %q, and a default this machine did not choose stays on the loopback interface", variable, svc, host)
	}
	want, has := svc.hostPort()
	if !has {
		tb.Errorf("%s names %s, which has no port on this machine for anything to dial", variable, svc)
		return
	}
	if port != strconv.Itoa(want) {
		tb.Errorf("%s dials %s on port %s and this package dials it on %d", variable, svc, port, want)
	}
}

// Every address the makefile defaults has to reach a test process, whichever
// variable it is.
//
// The check above knows the backends by name and would pass over a variable
// added later; this one knows only that a default the target does not export
// is a default nothing reads. The four fault-injection variables are the
// worked example, and they are covered here rather than listed twice.
func TestEveryDefaultedIntegrationVariableIsExported(t *testing.T) {
	exported := integrationExports(t)

	for name := range makefileDefaults(t) {
		if !strings.HasPrefix(name, "IQKVS_") {
			continue
		}
		if !exported[name] {
			t.Errorf("the makefile defaults %s and the integration target does not export it, so no test process sees it", name)
		}
	}
}

// integrationEchoes returns the lines the integration target prints before it
// starts.
func integrationEchoes(tb testing.TB) []string {
	tb.Helper()

	content, err := os.ReadFile(makefilePath)
	if err != nil {
		tb.Fatalf("reading the makefile: %v", err)
	}

	var out []string
	inTarget := false
	for line := range strings.SplitSeq(string(content), "\n") {
		if strings.HasPrefix(line, "integration:") {
			inTarget = true
			continue
		}
		if inTarget && !strings.HasPrefix(line, "\t") {
			break
		}
		if !inTarget {
			continue
		}
		body := strings.TrimPrefix(strings.TrimSpace(strings.TrimPrefix(line, "\t")), "@")
		if strings.HasPrefix(body, "echo ") {
			out = append(out, body)
		}
	}
	return out
}

// The report a run prints says where it was pointed, and an address it was
// pointed at by somebody else is not the report's to print.
//
// A defaulted address is this file's own and is loopback, and printing it is
// the whole point: a run that does not say which stack it reached is the run
// this target was fixed for. An address the operator exported is their
// deployment, it is the one that might carry a credential in it, and a test log
// is read by more people than a production log. The makefile can tell the two
// apart and `shown` is where it does, so the check is that every address in the
// report goes through it.
func TestTheIntegrationReportPrintsNoAddressTheOperatorSupplied(t *testing.T) {
	echoes := integrationEchoes(t)
	if len(echoes) == 0 {
		t.Fatal("the integration target prints nothing about where it is pointed, so this test is reading the wrong thing")
	}

	for _, line := range echoes {
		if strings.Contains(line, "$(IQKVS_") {
			t.Errorf("the report expands a variable directly and would print an address the operator exported: %s", line)
		}
	}
}
