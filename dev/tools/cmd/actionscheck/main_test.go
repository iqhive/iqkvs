package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeWorkflow(t *testing.T, content string) (dir, path string) {
	t.Helper()
	dir = t.TempDir()
	wf := filepath.Join(dir, ".github", "workflows")
	if err := os.MkdirAll(wf, 0o755); err != nil {
		t.Fatal(err)
	}
	path = filepath.Join(wf, "x.yml")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir, path
}

func TestPinnedActionsPass(t *testing.T) {
	_, path := writeWorkflow(t, `name: x
on:
  pull_request:
jobs:
  a:
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1
      - uses: ./.github/actions/setup-go
`)
	problems, pinned, err := check(path, "x.yml")
	if err != nil {
		t.Fatal(err)
	}
	if len(problems) != 0 {
		t.Fatalf("problems: %v", problems)
	}
	if pinned != 1 {
		t.Errorf("pinned = %d, want 1 (local actions are not counted)", pinned)
	}
}

func TestTagReferenceIsRejected(t *testing.T) {
	_, path := writeWorkflow(t, "jobs:\n  a:\n    steps:\n      - uses: actions/checkout@v4\n")
	problems, _, err := check(path, "x.yml")
	if err != nil {
		t.Fatal(err)
	}
	if len(problems) != 1 || !strings.Contains(problems[0], "commit SHA") {
		t.Fatalf("problems: %v", problems)
	}
}

func TestContainerActionNeedsDigest(t *testing.T) {
	_, path := writeWorkflow(t, "jobs:\n  a:\n    steps:\n      - uses: docker://alpine:3.20\n")
	problems, _, err := check(path, "x.yml")
	if err != nil {
		t.Fatal(err)
	}
	if len(problems) != 1 || !strings.Contains(problems[0], "digest") {
		t.Fatalf("problems: %v", problems)
	}
}

func TestPullRequestTargetTriggerIsRejected(t *testing.T) {
	_, path := writeWorkflow(t, "name: x\non:\n  pull_request_target:\n    branches: [main]\njobs: {}\n")
	problems, _, err := check(path, "x.yml")
	if err != nil {
		t.Fatal(err)
	}
	if len(problems) != 1 || !strings.Contains(problems[0], "pull_request_target") {
		t.Fatalf("problems: %v", problems)
	}
}

// A script can mention a trigger name without enabling that event.
// Keep trigger validation separate from script contents.
func TestPullRequestTargetInAScriptIsNotATrigger(t *testing.T) {
	_, path := writeWorkflow(t, `name: x
on:
  pull_request:
jobs:
  a:
    steps:
      - run: |
          if grep -rn 'pull_request_target' .github/workflows; then exit 1; fi
`)
	problems, _, err := check(path, "x.yml")
	if err != nil {
		t.Fatal(err)
	}
	if len(problems) != 0 {
		t.Fatalf("problems: %v", problems)
	}
}

// proseWorkflow is a workflow carrying the prose filter on both of its
// triggers, with the last entry given, and a filter of another kind beside it.
func proseWorkflow(last string) string {
	return `name: x
on:
  push:
    branches: [main]
    paths:
      - "**"
      # The prose.
      - "!*.md"

      - '!docs/**' # the site
      - ` + last + `
  pull_request:
    paths:
      - "**"
      - "!*.md"
      - "!docs/**"
      - ` + last + `
  workflow_dispatch:
jobs:
  a:
    steps:
      - run: echo paths:
`
}

func TestPathListsReadsBlockListsAsTheFilterDoes(t *testing.T) {
	_, path := writeWorkflow(t, proseWorkflow(`docs/drivers/**`)+`
  b:
    with:
      paths:
        - memory/**
`)
	lists, err := pathLists(path, "x.yml")
	if err != nil {
		t.Fatal(err)
	}
	want := [][]string{
		{"**", "!*.md", "!docs/**", "docs/drivers/**"},
		{"**", "!*.md", "!docs/**", "docs/drivers/**"},
		{"memory/**"},
	}
	if len(lists) != len(want) {
		t.Fatalf("found %d list(s), want %d: %+v", len(lists), len(want), lists)
	}
	for i, l := range lists {
		if strings.Join(l.entries, " ") != strings.Join(want[i], " ") {
			t.Errorf("list %d at %s is %q, want %q", i, l.at, l.entries, want[i])
		}
	}
	if lists[0].at != "x.yml:5" || lists[1].at != "x.yml:13" {
		t.Errorf("the lists are placed at %s and %s, want x.yml:5 and x.yml:13", lists[0].at, lists[1].at)
	}
}

func TestProseFiltersThatAgreePass(t *testing.T) {
	_, path := writeWorkflow(t, proseWorkflow(`"docs/drivers/**"`))
	lists, err := pathLists(path, ".github/workflows/ci.yml")
	if err != nil {
		t.Fatal(err)
	}
	other := []pathList{
		{at: "other.yml:3", entries: []string{"**", "!*.md", "!docs/**", "docs/drivers/**"}},
		{at: "narrow.yml:3", entries: []string{"memory/**", "internal/**"}},
	}
	problems, copies := proseFilters(append(lists, other...))
	if len(problems) != 0 {
		t.Fatalf("problems: %v", problems)
	}
	if copies != 3 {
		t.Errorf("copies = %d, want 3: the filter that does not begin with ** is not one", copies)
	}
}

// A copy is held to ci.yml's rather than to whichever was read first, so the
// problem is reported against the copy and names the filter it should match.
func TestAProseFilterThatDriftedIsNamed(t *testing.T) {
	lists := []pathList{
		{at: ".github/workflows/a.yml:5", entries: []string{"**", "!*.md"}},
		{at: ".github/workflows/ci.yml:5", entries: []string{"**", "!*.md", "SECURITY.md"}},
		{at: ".github/workflows/z.yml:5", entries: []string{"**", "!*.md", "GUIDE.md"}},
	}
	problems, _ := proseFilters(lists)
	if len(problems) != 2 {
		t.Fatalf("problems: %v", problems)
	}
	for _, c := range []struct{ at, says string }{
		{".github/workflows/a.yml:5", `it stops before "SECURITY.md", which is entry 3 there`},
		{".github/workflows/z.yml:5", `entry 3 is "SECURITY.md" there and "GUIDE.md" here`},
	} {
		found := false
		for _, p := range problems {
			if strings.HasPrefix(p, c.at+":") && strings.Contains(p, "prose filter at .github/workflows/ci.yml:5") &&
				strings.Contains(p, c.says) {
				found = true
			}
		}
		if !found {
			t.Errorf("no problem at %s saying %s: %v", c.at, c.says, problems)
		}
	}
}

// The repository's own workflows, which is what the check is for: the copies
// in them agree, and there is more than one of them to agree.
func TestTheRepositorysProseFiltersAgree(t *testing.T) {
	root := filepath.Join("..", "..", "..", "..")
	files, err := collect(root)
	if err != nil {
		t.Fatal(err)
	}
	var lists []pathList
	for _, f := range files {
		rel, _ := filepath.Rel(root, f)
		l, lerr := pathLists(f, filepath.ToSlash(rel))
		if lerr != nil {
			t.Fatal(lerr)
		}
		lists = append(lists, l...)
	}
	problems, copies := proseFilters(lists)
	if len(problems) != 0 {
		t.Fatalf("problems: %v", problems)
	}
	if copies < 2 {
		t.Errorf("found %d copy of the prose filter; ci.yml's and at least one other were expected", copies)
	}
}

func TestCollectFindsWorkflowsAndActions(t *testing.T) {
	dir, _ := writeWorkflow(t, "jobs: {}\n")
	actions := filepath.Join(dir, ".github", "actions", "setup")
	if err := os.MkdirAll(actions, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(actions, "action.yml"), []byte("runs: {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	files, err := collect(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 2 {
		t.Fatalf("collect found %d files, want 2", len(files))
	}
}

// Unread inputs can make a requested workload differ from the executed one.
// Exercise dispatch, call and composite declarations against that failure.
func TestAnInputNothingReadsIsRefused(t *testing.T) {
	for _, c := range []struct {
		name, content string
		unread        []string
	}{
		{
			name: "a dispatch input read by a step and one read by nothing",
			content: `name: x
on:
  workflow_dispatch:
    inputs:
      minutes:
        description: Minutes per target, which inputs.minutes would give
        default: "15"
      force:
        description: Run whatever the history says
        type: boolean
  pull_request:
jobs:
  a:
    steps:
      - run: bash dev/fuzz/campaign.sh 1
        env:
          FORCE: ${{ inputs.force }}
`,
			unread: []string{`"minutes"`},
		},
		{
			name: "every input read, one through github.event.inputs",
			content: `on:
  workflow_call:
    inputs:
      go-version:
        type: string
  workflow_dispatch:
    inputs:
      targets:
        description: A regexp
jobs:
  a:
    steps:
      - uses: ./.github/actions/setup-go
        with:
          go-version: ${{ inputs.go-version }}
      - run: echo "$T"
        env:
          T: ${{ github.event.inputs.targets }}
`,
		},
		{
			name: "a composite action's input read by nothing",
			content: `name: Set up
inputs:
  go-version:
    description: Go version
  cache:
    description: Restore the caches
runs:
  using: composite
  steps:
    - uses: actions/setup-go@b7ad1dad31e06c5925ef5d2fc7ad053ef454303e # v7.0.0
      with:
        go-version: ${{ inputs.go-version }}
`,
			unread: []string{`"cache"`},
		},
		{
			name: "a name that another input's name begins with",
			content: `on:
  workflow_dispatch:
    inputs:
      minutes:
        description: m
      minutes-each:
        description: e
jobs:
  a:
    steps:
      - run: echo ${{ inputs.minutes-each }}
`,
			unread: []string{`"minutes"`},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, path := writeWorkflow(t, c.content)
			problems, err := unreadInputs(path, "x.yml")
			if err != nil {
				t.Fatal(err)
			}
			if len(problems) != len(c.unread) {
				t.Fatalf("problems: %q, want one for each of %v", problems, c.unread)
			}
			for i, name := range c.unread {
				if !strings.Contains(problems[i], name) {
					t.Errorf("problem %q does not name the input %s", problems[i], name)
				}
			}
		})
	}
}

// Every input a workflow or an action in this repository declares is read.
func TestTheRepositorysInputsAreAllRead(t *testing.T) {
	files, err := collect("../../../..")
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Fatal("no workflows found")
	}
	for _, f := range files {
		problems, err := unreadInputs(f, f)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range problems {
			t.Error(p)
		}
	}
}
