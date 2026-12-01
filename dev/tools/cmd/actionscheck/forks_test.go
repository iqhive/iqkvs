package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const (
	selfHosted = `${{ fromJSON(vars.IQKVS_RUNS_ON || '["self-hosted","Linux","X64","private"]') }}`
	routed     = `${{ (github.event_name == 'pull_request' && github.event.pull_request.head.repo.full_name != github.repository) && 'ubuntu-latest' || fromJSON(vars.IQKVS_RUNS_ON || '["self-hosted","Linux","X64","private"]') }}`
	guard      = `github.event_name != 'pull_request' || github.event.pull_request.head.repo.full_name == github.repository`
)

// prWorkflow is a workflow a pull request starts, with one job whose job-level
// keys are given.
func prWorkflow(jobKeys string) string {
	return "name: x\non:\n  push:\n    branches: [main]\n  pull_request:\npermissions:\n  contents: read\njobs:\n  a:\n    name: a\n" +
		jobKeys + "    steps:\n      - run: echo\n"
}

func readLines(t *testing.T, path string) []string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(string(b), "\n")
}

func forkProblems(t *testing.T, content string) []string {
	t.Helper()
	_, path := writeWorkflow(t, content)
	problems, err := forkSafety(path, "x.yml")
	if err != nil {
		t.Fatal(err)
	}
	return problems
}

func TestAJobAForkCanReachOnASelfHostedRunnerIsRefused(t *testing.T) {
	for _, c := range []struct {
		name, keys string
		refused    bool
	}{
		{"no if, self-hosted", "    runs-on: " + selfHosted + "\n", true},
		{"no if, a self-hosted list", "    runs-on: [self-hosted, linux]\n", true},
		{"no if, a self-hosted block list", "    runs-on:\n      - self-hosted\n      # the private ones\n      - private\n", true},
		{"no if, a matrix label", "    runs-on: ${{ matrix.os }}\n", true},
		{"the guard", "    if: " + guard + "\n    runs-on: " + selfHosted + "\n", false},
		{"the guard, quoted", `    if: "` + guard + `"` + "\n    runs-on: " + selfHosted + "\n", false},
		{"the guard in ${{ }}", "    if: ${{ " + guard + " }}\n    runs-on: " + selfHosted + "\n", false},
		{"the guard, folded, with a label", "    if: >\n      github.event_name != 'pull_request' ||\n" +
			"      (contains(github.event.pull_request.labels.*.name, 'ci:full') &&\n" +
			"       github.event.pull_request.head.repo.full_name == github.repository)\n    runs-on: " + selfHosted + "\n", false},
		// A label a maintainer adds, or the repository's visibility, is not
		// something a fork's pull request fixes, so an or with one of them
		// lets the fork through.
		{"the guard or a label", "    if: " + guard + " || contains(github.event.pull_request.labels.*.name, 'ok')\n    runs-on: " + selfHosted + "\n", true},
		{"the guard or public", "    if: " + guard + " || github.event.repository.visibility == 'public'\n    runs-on: " + selfHosted + "\n", true},
		{"the guard turned round", "    if: github.event.pull_request.head.repo.full_name != github.repository\n    runs-on: " + selfHosted + "\n", true},
		{"the guard negated", "    if: ${{ !(" + guard + ") }}\n    runs-on: " + selfHosted + "\n", true},
		{"only by hand", "    if: github.event_name == 'workflow_dispatch' && inputs.hosted_os\n    runs-on: ${{ matrix.os }}\n", false},
		{"a hosted label", "    runs-on: ubuntu-latest\n", false},
		{"a hosted label in a list", "    runs-on: [ubuntu-24.04]\n", false},
		{"routed, for anyone once public", "    if: " + guard + " || github.event.repository.visibility == 'public'\n    runs-on: " + routed + "\n", false},
		{"routed the wrong way round", "    runs-on: " + strings.Replace(routed, "!= github.repository", "== github.repository", 1) + "\n", true},
		{"routed to a self-hosted label", "    runs-on: " + strings.Replace(routed, "'ubuntu-latest'", "'self-hosted'", 1) + "\n", true},
		{"no runs-on", "    uses: ./.github/workflows/y.yml\n", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			problems := forkProblems(t, prWorkflow(c.keys))
			if c.refused && (len(problems) != 1 || !strings.Contains(problems[0], "job a ")) {
				t.Errorf("want one problem naming job a, got %v", problems)
			}
			if !c.refused && len(problems) != 0 {
				t.Errorf("want none, got %v", problems)
			}
		})
	}
}

// A workflow no pull request starts may use any runner it likes.
func TestAWorkflowNoPullRequestStartsMayUseSelfHostedRunners(t *testing.T) {
	content := "name: x\non:\n  push:\n  workflow_dispatch:\njobs:\n  a:\n    runs-on: " + selfHosted + "\n    steps:\n      - run: echo\n"
	if problems := forkProblems(t, content); len(problems) != 0 {
		t.Errorf("problems: %v", problems)
	}
	inline := "name: x\non: [push, pull_request]\njobs:\n  a:\n    runs-on: [self-hosted]\n    steps:\n      - run: echo\n"
	if problems := forkProblems(t, inline); len(problems) != 1 {
		t.Errorf("a pull_request named inline was missed: %v", problems)
	}
}

func TestAnEventAnybodyCanCauseIsRefused(t *testing.T) {
	for _, content := range []string{
		"name: x\non:\n  issue_comment:\n    types: [created]\njobs:\n  a:\n    runs-on: ubuntu-latest\n",
		"name: x\non: [push, workflow_run]\njobs:\n  a:\n    runs-on: ubuntu-latest\n",
		"name: x\non: pull_request_review\njobs:\n  a:\n    runs-on: ubuntu-latest\n",
		"name: x\non:\n  watch:\n    types: [started] # a star\njobs:\n  a:\n    runs-on: ubuntu-latest\n",
	} {
		problems := forkProblems(t, content)
		if len(problems) != 1 || !strings.Contains(problems[0], "anybody can cause") {
			t.Errorf("%q: problems: %v", content, problems)
		}
	}
}

func TestTheDefaultPermissionsAreRead(t *testing.T) {
	for _, c := range []struct {
		name, perms string
		ok          bool
	}{
		{"read alone", "permissions:\n  contents: read\n", true},
		{"read and none", "permissions:\n  contents: read\n  # nothing else\n  actions: none\n", true},
		{"read-all", "permissions: read-all\n", true},
		{"nothing", "permissions: {}\n", true},
		{"unset", "", false},
		{"write-all", "permissions: write-all\n", false},
		{"a write", "permissions:\n  contents: read\n  issues: write\n", false},
		{"empty", "permissions:\n", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			content := "name: x\non:\n  push:\n" + c.perms + "jobs:\n  a:\n    permissions:\n      contents: write\n    runs-on: ubuntu-latest\n"
			_, path := writeWorkflow(t, content)
			problems, err := defaultPermissions(path, "x.yml")
			if err != nil {
				t.Fatal(err)
			}
			if c.ok != (len(problems) == 0) {
				t.Errorf("problems: %v", problems)
			}
		})
	}
}

func TestExpressionsOverAForksPullRequest(t *testing.T) {
	for _, c := range []struct {
		expr  string
		truth int
	}{
		{"github.event_name == 'pull_request'", 1},
		{"github.event_name == 'PULL_REQUEST'", 1},
		{"github.event_name != 'pull_request'", -1},
		{"github.event.pull_request.head.repo.full_name == github.repository", -1},
		{"github.event.pull_request.head.repo.fork", 1},
		{"github.event.repository.visibility == 'public'", 0},
		{"vars.X", 0},
		{"!vars.X", 0},
		{"vars.X && false", -1},
		{"vars.X || true", 1},
		{"vars.X || false", 0},
		{"!(vars.X && false)", 1},
		{"contains('a, b', 'B')", 1},
		{"contains(github.event.pull_request.labels.*.name, 'x')", 0},
		{"startsWith('refs/tags/v1', 'refs/tags/')", 1},
		{"1 == '1'", 1},
		{"null == 0", 1},
		{"'it''s' == 'it''s'", 1},
		{"github.event.inputs['x'] == 'y'", 0},
		{"success() && " + guard, -1},
	} {
		v, err := evalExpr(c.expr, true)
		if err != nil {
			t.Errorf("%s: %v", c.expr, err)
			continue
		}
		if got := v.truthiness(); got != c.truth {
			t.Errorf("%s: truthiness %d, want %d", c.expr, got, c.truth)
		}
	}
	for _, bad := range []string{"'unterminated", "a ==", "(a", "a b", "f(a b)", "a @ b"} {
		if _, err := evalExpr(bad, true); err == nil {
			t.Errorf("%q was read", bad)
		}
	}
}

// The repository's own workflows: none sends a fork's pull request to a
// self-hosted runner, each sets read as its default, and the check has jobs
// to look at, so that a parser that found none could not pass it.
func TestTheRepositorysWorkflowsKeepForksOffSelfHostedRunners(t *testing.T) {
	root := filepath.Join("..", "..", "..", "..")
	files, err := collect(root)
	if err != nil {
		t.Fatal(err)
	}
	checked, routedJobs := 0, 0
	for _, f := range files {
		rel, _ := filepath.Rel(root, f)
		problems, err := forkSafety(f, filepath.ToSlash(rel))
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range problems {
			t.Error(p)
		}
		if isWorkflow(root, f) {
			problems, err = defaultPermissions(f, filepath.ToSlash(rel))
			if err != nil {
				t.Fatal(err)
			}
			for _, p := range problems {
				t.Error(p)
			}
		}
		lines := readLines(t, f)
		if _, ok := triggers(lines)["pull_request"]; !ok {
			continue
		}
		for _, j := range jobs(lines) {
			checked++
			if hosted, _ := runsHosted(j); hosted {
				routedJobs++
			}
		}
	}
	if checked < 10 {
		t.Errorf("found %d jobs in the workflows a pull request starts; the parser has lost them", checked)
	}
	if routedJobs < 5 {
		t.Errorf("found %d jobs that send a fork to a hosted runner; ci.yml's lint, test and gates are three", routedJobs)
	}
}
