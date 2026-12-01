package main

// The rule in this file is about what a job leaves on its runner.
//
// The self-hosted runners keep their docker daemon from one job to the next,
// so a container a job starts and does not stop goes on holding the fixed
// host ports, disk and processors after cancellation. Checks require
// explicit ownership labels and teardown for each started container.

import (
	"fmt"
	"os"
	"regexp"
	"strings"
)

var (
	// A command that starts a container, a compose stack's or its own.
	dockerStartRe = regexp.MustCompile(
		`\bdocker\s+(run|create|start)\b|\bdocker[\s-]compose\b.*\s(up|run|create|start)\b|\bCOMPOSE_PROJECT_NAME=`)
	// A command that stops or removes one.
	dockerStopRe = regexp.MustCompile(
		`\bdocker\s+(rm|stop|kill)\b|\bdocker[\s-]compose\b.*\s(down|rm|stop|kill)\b`)
	// The job's name, as every start and stop has to use it.
	stackRefRe = regexp.MustCompile(`\$\{?STACK\b`)
	// The definition the reclaim script relies on.
	stackDefRe = regexp.MustCompile(
		`^\s+STACK:\s*iqkvs-\$\{\{\s*github\.run_id\s*\}\}-\$\{\{\s*github\.run_attempt\s*\}\}-\$\{\{\s*github\.job\s*\}\}\s*(#.*)?$`)
	stepsKeyRe = regexp.MustCompile(`^(\s*)steps:\s*(#.*)?$`)
	alwaysRe   = regexp.MustCompile(`\balways\(\)`)
	reclaimRe  = regexp.MustCompile(`\./\.github/actions/setup-go\b|reclaim-runner\.sh\b`)
)

// step is what this check reads of one step: where it is, its if:, and the
// text of its run: and uses:.
type step struct {
	line int
	cond string
	run  string
	uses string
}

// dockerTeardown returns a problem for each job that starts a container and
// does not name it after the job, stop it whatever happens, and reclaim what
// an earlier job left.
func dockerTeardown(path, rel string) ([]string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(string(b), "\n")
	js := jobs(lines)
	workflowStack := false
	for _, line := range lines[:firstJobLine(lines, js)] {
		if stackDefRe.MatchString(line) {
			workflowStack = true
		}
	}

	var problems []string
	for n, j := range js {
		end := len(lines)
		if n+1 < len(js) {
			end = js[n+1].line - 1
		}
		body := lines[j.line:end]
		named := workflowStack
		for _, line := range body {
			if stackDefRe.MatchString(line) {
				named = true
			}
		}
		steps := jobSteps(body, j.line)

		started := -1
		reclaimed := false
		for _, s := range steps {
			if reclaimRe.MatchString(s.uses) || reclaimRe.MatchString(s.run) {
				reclaimed = true
			}
			for _, cmd := range commands(s.run) {
				if !dockerStartRe.MatchString(cmd) {
					continue
				}
				if started < 0 {
					started = s.line
				}
				if !stackRefRe.MatchString(cmd) {
					problems = append(problems, fmt.Sprintf(
						"%s:%d: job %s starts a container without naming it after the job: give it -p \"$STACK\", "+
							"COMPOSE_PROJECT_NAME=\"$STACK-...\" or --name \"$STACK\", so that a later job can tell it was left behind",
						rel, s.line, j.id))
				}
			}
		}
		if started < 0 {
			continue
		}
		if !named {
			problems = append(problems, fmt.Sprintf(
				"%s:%d: job %s starts a container, and neither it nor the workflow sets "+
					"STACK: iqkvs-${{ github.run_id }}-${{ github.run_attempt }}-${{ github.job }} in its env:, "+
					"the name reclaim-runner.sh removes when the job leaves it behind",
				rel, j.line, j.id))
		}
		if !reclaimed {
			problems = append(problems, fmt.Sprintf(
				"%s:%d: job %s starts a container and never runs reclaim-runner.sh (the setup-go action runs it): "+
					"a job whose runner died never reached its own teardown, and nothing else removes what it left",
				rel, j.line, j.id))
		}
		stopped := false
		for _, s := range steps {
			if s.line <= started || !alwaysRe.MatchString(s.cond) {
				continue
			}
			for _, cmd := range commands(s.run) {
				if dockerStopRe.MatchString(cmd) && stackRefRe.MatchString(cmd) {
					stopped = true
				}
			}
		}
		if !stopped {
			problems = append(problems, fmt.Sprintf(
				"%s:%d: job %s starts a container and has no later step with if: always() that stops it by "+
					"$STACK (docker compose -p \"$STACK\" down -v --remove-orphans, or docker rm -f \"$STACK\"): "+
					"a failed or cancelled job would leave it running on the runner",
				rel, started, j.id))
		}
	}
	return problems, nil
}

// firstJobLine is the index of the line that holds the first job, or the
// end of the file when there is none, so that what comes before it is the
// workflow's own keys.
func firstJobLine(lines []string, js []job) int {
	if len(js) == 0 {
		return len(lines)
	}
	return js[0].line - 1
}

// jobSteps returns the steps of one job, whose lines are body and whose first
// line is the file's line first+1.
func jobSteps(body []string, first int) []step {
	var out []step
	start, stepsIndent := -1, -1
	for i, line := range body {
		if m := stepsKeyRe.FindStringSubmatch(line); m != nil {
			start, stepsIndent = i+1, len(m[1])
			break
		}
	}
	if start < 0 {
		return nil
	}
	itemIndent := -1
	var cur *step
	for i := start; i < len(body); i++ {
		line := body[i]
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		indent := len(line) - len(strings.TrimLeft(line, " "))
		if indent <= stepsIndent {
			break
		}
		keyLine := line
		if e := listEntryRe.FindStringSubmatch(line); e != nil && (itemIndent < 0 || len(e[1]) == itemIndent) {
			itemIndent = len(e[1])
			out = append(out, step{line: first + i + 1})
			cur = &out[len(out)-1]
			keyLine = strings.Repeat(" ", itemIndent+2) + e[2]
		}
		if cur == nil {
			continue
		}
		m := mapKeyRe.FindStringSubmatch(keyLine)
		if m == nil || len(m[1]) != itemIndent+2 {
			continue
		}
		value := strings.TrimSpace(keyLine[strings.Index(keyLine, ":")+1:])
		if value == "" || blockScalarRe.MatchString(value) {
			var block []string
			for i+1 < len(body) {
				next := body[i+1]
				nt := strings.TrimSpace(next)
				ni := len(next) - len(strings.TrimLeft(next, " "))
				if nt != "" && ni <= itemIndent+2 {
					break
				}
				i++
				block = append(block, nt)
			}
			value = strings.Join(block, "\n")
		} else {
			value = plainScalar(value)
		}
		switch m[2] {
		case "if":
			cur.cond = value
		case "run":
			cur.run = value
		case "uses":
			cur.uses = value
		}
	}
	return out
}

// commands splits a run: script into its commands, a line each, with a line
// that ends in a backslash joined to the next and a comment dropped.
func commands(script string) []string {
	var out []string
	cur := ""
	for line := range strings.SplitSeq(script, "\n") {
		t := strings.TrimSpace(line)
		if strings.HasPrefix(t, "#") {
			continue
		}
		if c, ok := strings.CutSuffix(t, `\`); ok {
			cur += c + " "
			continue
		}
		out = append(out, cur+t)
		cur = ""
	}
	if cur != "" {
		out = append(out, cur)
	}
	return out
}
