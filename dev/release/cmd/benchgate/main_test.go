package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/dev/release/internal/gate"
)

// The refusal is read by whoever has just been stopped from cutting a release,
// so it has to name the run that would clear it rather than only the rule that
// was broken.
func TestTheRefusalNamesTheRunThatWouldClearIt(t *testing.T) {
	got := advice("v0.3.0")
	for _, want := range []string{
		"v0.3.0 cannot be released",
		"gh workflow run bench-release -f version=v0.3.0 -f machine=refbox-amd64",
		"dev/bench/results/v0.3.0/",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("the refusal should say %q:\n%s", want, got)
		}
	}
	// The project optimises for amd64 alone, so the refusal must not send
	// anybody to run the suite on a machine that was never procured.
	if strings.Contains(got, "refbox-arm64") {
		t.Errorf("the refusal asks for a refbox-arm64 run, which no release needs:\n%s", got)
	}
}

// A release candidate is before v1 by gate.PreV1, which the notes and tagcheck
// apply, so the flag the workflow passes has to let one quote a provisional
// machine, and it has to go on refusing one at v1.
func TestProvisionalBeforeV1AppliesTheGatesOwnRule(t *testing.T) {
	root := t.TempDir()
	for _, tag := range []string{"v1.0.0-rc.1", "v1.0.0"} {
		artefact(t, root, tag, "abc", true)
	}

	var out, errs strings.Builder
	if code := run([]string{"-root", root, "-tag", "v1.0.0-rc.1", "-commit", "abc", "-provisional-before-v1"}, &out, &errs); code != 0 {
		t.Errorf("a release candidate on a provisional machine was refused (exit %d):\n%s", code, errs.String())
	}
	errs.Reset()
	if code := run([]string{"-root", root, "-tag", "v1.0.0", "-commit", "abc", "-provisional-before-v1"}, &out, &errs); code != 1 {
		t.Errorf("a v1 release on a provisional machine exited %d, want a refusal", code)
	}
	if !strings.Contains(errs.String(), "marked provisional and may not be quoted") {
		t.Errorf("the v1 refusal should name the provisional machine:\n%s", errs.String())
	}
}

// A provisional machine is refused unless the release opts in, and a tag
// gate.PreV1 accepts is not an opt-in by itself. Somebody who runs this
// command by hand for a v0 tag or a release candidate, without either flag,
// must be told the machine may not be quoted. The same artefacts from a
// machine whose results may be quoted pass, so the refusal is the provisional
// machine's and not some other gap in the artefact.
func TestNoFlagIsNoOptIn(t *testing.T) {
	for _, tag := range []string{"v0.4.0", "v0.4.0-rc.1", "driver/redis/v0.4.0", "v1.0.0-rc.1", "v1.0.0"} {
		for _, provisional := range []bool{true, false} {
			root := t.TempDir()
			artefact(t, root, tag, "abc", provisional)
			var out, errs strings.Builder
			code := run([]string{"-root", root, "-tag", tag, "-commit", "abc"}, &out, &errs)
			switch {
			case provisional && (code != 1 || !strings.Contains(errs.String(), "marked provisional and may not be quoted")):
				t.Errorf("%s on a provisional machine with neither opt-in flag exited %d, want a refusal naming "+
					"the provisional machine:\n%s", tag, code, errs.String())
			case !provisional && code != 0:
				t.Errorf("%s on a machine whose results may be quoted, with neither opt-in flag, exited %d:\n%s",
					tag, code, errs.String())
			}
		}
	}
}

// -allow-provisional is the opt-in for somebody running this command by hand,
// and the release workflow does not pass it. It opts in outright for a tag
// gate.PreV1 accepts, without -provisional-before-v1 beside it. For any other
// tag the flag is itself the refusal, whatever machine the results came from:
// gate.Refusals refuses -allow-provisional for such a tag before it reads the
// artefact.
func TestAllowProvisionalOptsInByHand(t *testing.T) {
	for _, c := range []struct {
		tag     string
		refused bool
	}{
		{"v0.4.0", false},
		{"v0.4.0-rc.1", false},
		{"driver/redis/v0.4.0", false},
		{"v1.0.0-rc.1", false},
		{"v2.1.0-rc.1", false},
		{"v1.0.0", true},
		{"driver/redis/v1.2.3", true},
	} {
		for _, provisional := range []bool{true, false} {
			root := t.TempDir()
			artefact(t, root, c.tag, "abc", provisional)
			var out, errs strings.Builder
			code := run([]string{"-root", root, "-tag", c.tag, "-commit", "abc", "-allow-provisional"}, &out, &errs)
			switch {
			case !c.refused && code != 0:
				t.Errorf("%s on a machine with provisional=%v, with -allow-provisional alone, exited %d, want 0:\n%s",
					c.tag, provisional, code, errs.String())
			case c.refused && (code != 1 || !strings.Contains(errs.String(), "-allow-provisional is not permitted")):
				t.Errorf("%s on a machine with provisional=%v, with -allow-provisional alone, exited %d, want 1 "+
					"and the refusal of the flag itself:\n%s", c.tag, provisional, code, errs.String())
			}
		}
	}
}

// Whether a tag may quote a provisional machine is decided once, by
// gate.PreV1, and the release workflow must not decide it a second time.
//
// It did: the benchmark step computed -allow-provisional from the tag in a
// workflow expression, which treated a v0 tag, its pre-releases included, as
// before v1 and a pre-release of v1 or later as not, while the release notes
// and tagcheck call gate.PreV1, which treats both as before v1. A v1.0.0-rc.1
// with complete results from the provisional machine would have been refused
// by the workflow and described by its notes as a release the gate had
// nothing to refuse.
//
// What the workflow makes of a tag is what the step and its job make of it,
// not only what the command prints, so this reads both. The step may have no
// key but name and run, and its run block may be this one command and
// nothing else, with no shell operator such as || and no expression anywhere
// in the step but the tag; the job the step is in may have no if: and no
// continue-on-error:. An if: can skip the step or the job,
// continue-on-error: lets a failure through, and a second command or an
// operator can change what the step exits with, and the notes would know
// nothing of any of them. The command may be given -tag, -commit,
// -provisional-before-v1 and -allow-provisional and no other flag: this test
// supplies -root itself, so a root the step chose would never be tried. Then
// this gives the command its arguments for each tag below, over an artefact
// from the provisional machine and over one from a machine whose results may
// be quoted, each measured at the commit the step passes and at another, and
// requires the verdict the notes would report. The artefact from the machine
// whose results may be quoted is what catches a workflow that opts in for
// every tag: -allow-provisional refuses outright any tag gate.PreV1 does not
// accept, such as v1.0.0, whatever machine its results came from. The
// artefacts measured at another commit, which the notes refuse, catch a step
// that no longer passes the released commit.
func TestTheWorkflowLeavesTheProvisionalRuleToTheGate(t *testing.T) {
	workflow, err := os.ReadFile(filepath.Join(repoRoot(t), ".github", "workflows", "release.yml"))
	if err != nil {
		t.Fatalf("reading the release workflow: %v", err)
	}
	steps, err := benchgateSteps(string(workflow))
	if err != nil {
		t.Fatalf("reading the release workflow: %v", err)
	}
	if len(steps) == 0 {
		t.Fatal("the release workflow no longer runs dev/release/cmd/benchgate")
	}

	const tagExpr, commitVar, commit = "${{ steps.tag.outputs.tag }}", "$RELEASE_COMMIT", "0123456789abcdef"
	const otherCommit = "fedcba9876543210"
	for _, step := range steps {
		for _, k := range step.keys {
			if k != "name" && k != "run" {
				t.Fatalf("the step at line %d of the release workflow, which runs benchgate, has the key %s:. "+
					"The workflow's verdict on a tag is this step's, and a key such as if: or continue-on-error: "+
					"gives it one the command did not reach, so the step may have a name and a run block and "+
					"nothing else", step.line, k)
			}
		}
		for _, k := range step.jobKeys {
			if k == "if" || k == "continue-on-error" {
				t.Fatalf("the job that holds the step at line %d of the release workflow, which runs benchgate, "+
					"has the key %s:, which lets the workflow reach a verdict on a tag that the command did not",
					step.line, k)
			}
		}
		for _, e := range expressions(step.text) {
			if e != tagExpr {
				t.Fatalf("the workflow computes %s in the step that runs benchgate, which this test cannot "+
					"evaluate and which is where a second copy of the provisional rule lived; pass "+
					"-provisional-before-v1 and let gate.PreV1 decide:\n%s", e, step.text)
			}
		}
		if len(step.run) != 1 {
			t.Fatalf("the run block of the step at line %d of the release workflow holds %d commands, and it may "+
				"hold benchgate alone, because anything else in it can change what the step exits with:\n%s",
				step.line, len(step.run), strings.Join(step.run, "\n"))
		}
		rest, ok := strings.CutPrefix(step.run[0], benchgateCommand)
		if !ok {
			t.Fatalf("the run block of the step at line %d of the release workflow does not begin with %s:\n%s",
				step.line, benchgateCommand, step.run[0])
		}
		rest = strings.ReplaceAll(strings.ReplaceAll(rest, tagExpr, "TAG"), commitVar, commit)
		words, werr := shellWords(rest)
		if werr != nil {
			t.Fatalf("%v:\n%s", werr, step.run[0])
		}
		for _, w := range words {
			name, isFlag := strings.CutPrefix(w, "-")
			if !isFlag {
				continue
			}
			name, _, _ = strings.Cut(strings.TrimPrefix(name, "-"), "=")
			if !workflowFlags[name] {
				t.Fatalf("the step at line %d passes benchgate %s, which this test supplies itself or does not "+
					"model; the step may pass -tag, -commit, -provisional-before-v1 and -allow-provisional:\n%s",
					step.line, w, step.run[0])
			}
		}

		for _, tag := range []string{
			"v0.3.0", "driver/redis/v0.3.0", "v1.0.0-rc.1", "driver/redis/v1.0.0-rc.2",
			"v1.0.0-beta.1", "v2.1.0-rc.1", "v1.0.0", "driver/redis/v1.2.3", "v2.1.0",
		} {
			for _, c := range []struct {
				provisional bool
				measured    string
			}{
				{true, commit},
				{false, commit},
				// Measured at another commit, which the notes refuse, so a
				// step that stops passing the released commit is caught.
				{true, otherCommit},
				{false, otherCommit},
			} {
				provisional := c.provisional
				root := t.TempDir()
				artefact(t, root, tag, c.measured, provisional)

				args := make([]string, 0, len(words)+2)
				for _, w := range words {
					args = append(args, strings.ReplaceAll(w, "TAG", tag))
				}
				args = append(args, "-root", root)

				var out, errs strings.Builder
				workflowPasses := run(args, &out, &errs) == 0
				notesPass := len(gate.Refusals(root, tag, commit, gate.PreV1(tag))) == 0
				if workflowPasses != notesPass {
					t.Errorf("for %s measured at %s on a machine with provisional=%v, the workflow's benchmark gate "+
						"passes=%v and the release notes report passes=%v; the workflow runs benchgate %s\n%s",
						tag, c.measured, provisional, workflowPasses, notesPass, strings.Join(args, " "), errs.String())
				}
			}
		}
	}
}

// The reader below has to find what the workflow test looks for in the
// shapes a workflow is written in, and to find the keys that would defeat it
// wherever they would be put, or the test passes over a workflow it has not
// read.
func TestBenchgateStepsReadsTheStepAndItsJob(t *testing.T) {
	const workflow = `jobs:
  gate:
    name: gates
    continue-on-error: true
    steps:
      - uses: actions/checkout@v7
      # A comment at the step's own indentation.
      - name: first
        if: always()
        run: |
          go run ./dev/release/cmd/benchgate \
            -tag "x" \
            -provisional-before-v1
          exit 0

      - run: go run ./dev/release/cmd/benchgate -tag "y"
        continue-on-error: true
  other:
    steps:
    - name: unindented list
      run: |
        # a shell comment
        go run ./dev/release/cmd/benchgate -tag "z"
`
	steps, err := benchgateSteps(workflow)
	if err != nil {
		t.Fatal(err)
	}
	want := []struct {
		line    int
		keys    string
		jobKeys string
		run     []string
	}{
		{8, "name if run", "name continue-on-error steps", []string{
			benchgateCommand + ` -tag "x" -provisional-before-v1`, "exit 0",
		}},
		{16, "run continue-on-error", "name continue-on-error steps", []string{benchgateCommand + ` -tag "y"`}},
		{20, "name run", "steps", []string{"# a shell comment", benchgateCommand + ` -tag "z"`}},
	}
	if len(steps) != len(want) {
		t.Fatalf("read %d steps that run benchgate, want %d: %+v", len(steps), len(want), steps)
	}
	for i, w := range want {
		s := steps[i]
		if s.line != w.line || strings.Join(s.keys, " ") != w.keys || strings.Join(s.jobKeys, " ") != w.jobKeys ||
			strings.Join(s.run, "\n") != strings.Join(w.run, "\n") {
			t.Errorf("step %d: read line %d, keys %q, job keys %q, run %q; want line %d, keys %q, job keys %q, run %q",
				i, s.line, s.keys, s.jobKeys, s.run, w.line, w.keys, w.jobKeys, w.run)
		}
	}

	// Each of these is in a job, so that the error is the one its shape
	// deserves and not that the step is in no job.
	const job = "jobs:\n  gate:\n    steps:\n"
	for _, bad := range []struct{ workflow, says string }{
		{job + "      - run: >\n          go run ./dev/release/cmd/benchgate -tag x\n", "does not read"},
		{job + "      - run: \"go run ./dev/release/cmd/benchgate -tag x\"\n", "does not read"},
		{"go run ./dev/release/cmd/benchgate -tag x\n", "outside any list of steps"},
		// A plain scalar continued on the next line, which YAML folds into it.
		{job + "      - run: go run ./dev/release/cmd/benchgate -tag x\n          || true\n", "goes on at line 5"},
	} {
		_, err := benchgateSteps(bad.workflow)
		if err == nil || !strings.Contains(err.Error(), bad.says) {
			t.Errorf("read a workflow this reader does not model with the error %v, want one saying %q:\n%s",
				err, bad.says, bad.workflow)
		}
	}

	// In a literal block bash ends a command at a blank line, even after a
	// backslash, and a backslash with a space after it continues nothing.
	for _, c := range []struct {
		name, block string
		want        []string
	}{
		{
			"a blank line after a backslash",
			"          go run ./dev/release/cmd/benchgate \\\n            -tag x \\\n\n            -provisional-before-v1\n",
			[]string{benchgateCommand + " -tag x", "-provisional-before-v1"},
		},
		{
			"a space after a backslash",
			"          go run ./dev/release/cmd/benchgate \\ \n            -tag x\n",
			[]string{benchgateCommand + ` \ `, "-tag x"},
		},
	} {
		steps, err := benchgateSteps(job + "      - run: |\n" + c.block)
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if len(steps) != 1 || !slices.Equal(steps[0].run, c.want) {
			t.Errorf("%s: read %+v, want one step running %q", c.name, steps, c.want)
		}
	}
}

// artefact writes a complete release artefact for refbox-amd64, measured at
// commit, on a machine marked provisional or not. The provisional one is the
// state this repository's only reference machine is in.
func artefact(t *testing.T, root, tag, commit string, provisional bool) {
	t.Helper()
	dir := filepath.Join(root, "dev", "bench", "results", tag, "refbox-amd64")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string]string{
		"environment.json": `{"commit":"` + commit + `","dirty":false,` +
			`"machine":{"name":"refbox-amd64","provisional":` + strconv.FormatBool(provisional) + `,"caveat":"shared host"}}`,
		"summary.json": `{"suite":"release","cells":[{"id":"c"}]}`,
		"SHA256SUMS":   "0  summary.json\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// benchgateCommand is how the release workflow runs this command.
const benchgateCommand = "go run ./dev/release/cmd/benchgate"

// workflowFlags are the flags the workflow test lets the release workflow pass
// benchgate. It supplies -root itself, so one the workflow passed would never
// be exercised; -allow-provisional is left for the verdicts to judge.
var workflowFlags = map[string]bool{
	"tag": true, "commit": true, "provisional-before-v1": true, "allow-provisional": true,
}

// workflowStep is a step of a workflow that runs this command.
type workflowStep struct {
	line    int      // the line the step begins on, counting from one
	keys    []string // the step's own keys, such as name and run
	jobKeys []string // the keys of the job the step is in
	text    string   // the step's lines as written, with comment lines left out
	run     []string // the commands in its run block, with continuation lines joined
}

// benchgateSteps returns every step of a workflow whose run block runs this
// command, with the keys of the job each is in.
//
// It reads the workflow by its indentation, which is how a workflow is
// written, and not with a YAML parser, which the dev module does not require.
// A step is the list item that holds the command; its keys are the item's
// first key and the lines indented as far as that key; the job is the
// mapping above the step's steps: key. A run value that is folded or quoted,
// or a plain one that goes on over a second line, is an error rather than
// something read wrongly. In a literal block, a blank line or a backslash
// with a space after it ends a command, as it does in bash.
func benchgateSteps(workflow string) ([]workflowStep, error) {
	lines := strings.Split(workflow, "\n")
	indent := func(i int) int { return len(lines[i]) - len(strings.TrimLeft(lines[i], " ")) }
	text := func(i int) string { return strings.TrimSpace(lines[i]) }
	// A content line is one that is neither blank nor a YAML comment.
	content := func(i int) bool { return text(i) != "" && !strings.HasPrefix(text(i), "#") }
	item := func(i int) bool { return text(i) == "-" || strings.HasPrefix(text(i), "- ") }
	// end is the first content line after i indented no further than at.
	end := func(i, at int) int {
		j := i + 1
		for j < len(lines) && (!content(j) || indent(j) > at) {
			j++
		}
		return j
	}
	// keys returns the keys of the content lines in (from, to) indented exactly
	// at, passing over list items, which are not keys of the mapping.
	keys := func(from, to, at int) ([]string, error) {
		var out []string
		for j := from + 1; j < to; j++ {
			if !content(j) || indent(j) != at || item(j) {
				continue
			}
			k, _, ok := workflowKey(text(j))
			if !ok {
				return nil, fmt.Errorf("line %d is not a key this test can read: %s", j+1, text(j))
			}
			out = append(out, k)
		}
		return out, nil
	}

	var steps []workflowStep
	seen := map[int]bool{}
	for i := range lines {
		if !content(i) || !strings.Contains(lines[i], benchgateCommand) {
			continue
		}

		// The step is the nearest list item above the command that holds it.
		dash := -1
		for j, at := i, indent(i)+1; j >= 0 && dash < 0; j-- {
			if !content(j) || indent(j) >= at {
				continue
			}
			if item(j) {
				dash = j
			}
			at = indent(j)
		}
		if dash < 0 {
			return nil, fmt.Errorf("line %d runs benchgate outside any list of steps", i+1)
		}
		if seen[dash] {
			continue
		}
		seen[dash] = true

		first := strings.TrimLeft(strings.TrimPrefix(text(dash), "-"), " ")
		keyAt := indent(dash) + len(text(dash)) - len(first)
		stop := end(dash, indent(dash))
		step := workflowStep{line: dash + 1}

		k, _, ok := workflowKey(first)
		if !ok {
			return nil, fmt.Errorf("line %d begins a step without a key: %s", dash+1, text(dash))
		}
		rest, err := keys(dash, stop, keyAt)
		if err != nil {
			return nil, err
		}
		step.keys = append([]string{k}, rest...)

		var body []string
		for j := dash; j < stop; j++ {
			if content(j) {
				body = append(body, lines[j])
			}
		}
		step.text = strings.Join(body, "\n")

		// The run block: the key's value if it has one on its line, or else the
		// lines of the literal block below it.
		runAt := -1
		for j := dash; j < stop; j++ {
			line := text(j)
			switch j {
			case dash:
				line = first
			default:
				if !content(j) || indent(j) != keyAt {
					continue
				}
			}
			if k, _, ok := workflowKey(line); ok && k == "run" {
				runAt = j
				break
			}
		}
		if runAt < 0 {
			return nil, fmt.Errorf("the step at line %d runs benchgate without a run key", dash+1)
		}
		value := first
		if runAt != dash {
			value = text(runAt)
		}
		_, value, _ = workflowKey(value)
		var block []string
		switch {
		case value == "|" || value == "|-" || value == "|+":
			// A blank line and a backslash followed by a space end a
			// command, as they do in bash, so both are kept for the join
			// below: a blank line as itself, and every line with its
			// trailing whitespace.
			for j := runAt + 1; j < stop; j++ {
				if text(j) == "" {
					block = append(block, "")
					continue
				}
				if indent(j) <= keyAt {
					break
				}
				block = append(block, strings.TrimLeft(lines[j], " "))
			}
		case value == "" || strings.HasPrefix(value, ">") || strings.HasPrefix(value, "\"") ||
			strings.HasPrefix(value, "'"):
			return nil, fmt.Errorf("the run value of the step at line %d is %q, which this test does not read",
				dash+1, value)
		default:
			// A plain scalar goes on over the lines below it indented further
			// than its key, and the value would be all of them folded.
			for j := runAt + 1; j < stop; j++ {
				if text(j) == "" {
					continue
				}
				if indent(j) > keyAt {
					return nil, fmt.Errorf("the run value of the step at line %d goes on at line %d, which this "+
						"test does not read", dash+1, j+1)
				}
				break
			}
			block = []string{value}
		}
		var cmd strings.Builder
		for _, l := range block {
			if l == "" {
				if cmd.Len() > 0 {
					step.run = append(step.run, strings.TrimRight(cmd.String(), " "))
					cmd.Reset()
				}
				continue
			}
			if s, cont := strings.CutSuffix(l, `\`); cont {
				cmd.WriteString(strings.TrimRight(s, " \t"))
				cmd.WriteString(" ")
				continue
			}
			cmd.WriteString(l)
			step.run = append(step.run, cmd.String())
			cmd.Reset()
		}
		if cmd.Len() > 0 {
			step.run = append(step.run, strings.TrimRight(cmd.String(), " "))
		}

		// The job is the mapping that holds the steps: key above the step.
		list := -1
		for j := dash - 1; j >= 0; j-- {
			if content(j) && (indent(j) < indent(dash) || indent(j) == indent(dash) && !item(j)) {
				list = j
				break
			}
		}
		if list < 0 {
			return nil, fmt.Errorf("the step at line %d is not in a job's steps", dash+1)
		}
		if k, v, ok := workflowKey(text(list)); !ok || k != "steps" || v != "" {
			return nil, fmt.Errorf("the step at line %d is in %q rather than a job's steps", dash+1, text(list))
		}
		job := -1
		for j := list - 1; j >= 0; j-- {
			if content(j) && indent(j) < indent(list) {
				job = j
				break
			}
		}
		if job < 0 {
			return nil, fmt.Errorf("the steps at line %d are in no job", list+1)
		}
		if step.jobKeys, err = keys(job, end(job, indent(job)), indent(list)); err != nil {
			return nil, err
		}

		steps = append(steps, step)
	}
	return steps, nil
}

// workflowKey splits a line of a YAML mapping into its key and its value, and
// reports whether the line is a key at all.
func workflowKey(line string) (key, value string, ok bool) {
	key, value, found := strings.Cut(line, ":")
	if !found || key == "" || strings.Trim(key, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-") != "" {
		return "", "", false
	}
	if value != "" && value[0] != ' ' && value[0] != '\t' {
		return "", "", false
	}
	return key, strings.TrimSpace(value), true
}

// expressions returns every ${{ }} expression in s, as written.
func expressions(s string) []string {
	var out []string
	for {
		i := strings.Index(s, "${{")
		if i < 0 {
			return out
		}
		j := strings.Index(s[i:], "}}")
		if j < 0 {
			return append(out, s[i:])
		}
		out = append(out, s[i:i+j+2])
		s = s[i+j+2:]
	}
}

// shellWords splits a command line into words the way a shell would for the
// quoting the workflow uses, which is double quotes and nothing else. Any
// other quoting, an expansion, or an operator such as || or ; is an error: the
// words would not be what the shell runs, or the step's exit status would not
// be the command's. Outside double quotes that includes the characters of
// brace, tilde, pathname and history expansion.
func shellWords(s string) ([]string, error) {
	var (
		words         []string
		word          strings.Builder
		inWord, quote bool
	)
	for _, r := range s {
		switch {
		case r == '"':
			quote = !quote
			inWord = true
		case strings.ContainsRune("'`$\\|&;<>()#\n", r),
			!quote && strings.ContainsRune("{}~*?[]!", r):
			return nil, fmt.Errorf("the benchgate step uses quoting, an expansion or an operator this test does "+
				"not model (%q)", r)
		case !quote && (r == ' ' || r == '\t'):
			if inWord {
				words = append(words, word.String())
				word.Reset()
				inWord = false
			}
		default:
			word.WriteRune(r)
			inWord = true
		}
	}
	if quote {
		return nil, errors.New("the benchgate step has an unterminated double quote")
	}
	if inWord {
		words = append(words, word.String())
	}
	return words, nil
}

// repoRoot is the directory holding go.work, which is the checkout this test
// runs in.
func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, serr := os.Stat(filepath.Join(dir, "go.work")); serr == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("no go.work above the test's directory")
		}
		dir = parent
	}
}
