package main

import (
	"strings"
	"testing"
)

const stackEnv = "    env:\n      STACK: iqkvs-${{ github.run_id }}-${{ github.run_attempt }}-${{ github.job }}\n"

// dockerWorkflow is a workflow with one job whose job-level keys and steps are
// given.
func dockerWorkflow(jobKeys, steps string) string {
	return "name: x\non:\n  push:\n    branches: [main]\npermissions:\n  contents: read\njobs:\n  a:\n    runs-on: x\n" +
		jobKeys + "    steps:\n      - uses: actions/checkout@0000000000000000000000000000000000000000\n" + steps
}

func dockerProblems(t *testing.T, content string) []string {
	t.Helper()
	_, path := writeWorkflow(t, content)
	problems, err := dockerTeardown(path, "x.yml")
	if err != nil {
		t.Fatal(err)
	}
	return problems
}

const (
	setupGo   = "      - uses: ./.github/actions/setup-go\n"
	composeUp = "      - name: Start\n        run: docker compose -p \"$STACK\" -f c.yml up --wait\n"
	composeDn = "      - name: Stop\n        if: always()\n        run: docker compose -p \"$STACK\" -f c.yml down -v --remove-orphans\n"
)

func TestAJobThatStartsAContainerMustStopItWhateverHappens(t *testing.T) {
	for _, c := range []struct {
		name, keys, steps string
		want              string // a fragment of the one problem, or "" for none
	}{
		{"a compose stack, named, stopped always, reclaimed", stackEnv, setupGo + composeUp + composeDn, ""},
		{"the stack set for the whole workflow", "", setupGo + composeUp + composeDn, "neither it nor the workflow"},
		{"no start at all", "", "      - run: go test ./...\n", ""},
		{
			"stopped only on success", stackEnv,
			setupGo + composeUp + "      - name: Stop\n        run: docker compose -p \"$STACK\" -f c.yml down\n",
			"no later step with if: always()",
		},
		{"stopped always, before it starts", stackEnv, setupGo + composeDn + composeUp, "no later step with if: always()"},
		{
			"stopped always, but not by its name", stackEnv,
			setupGo + composeUp + "      - if: always()\n        run: docker compose -f c.yml down\n",
			"no later step with if: always()",
		},
		{
			"started without its name", stackEnv,
			setupGo + "      - run: docker compose -f c.yml up -d\n" + composeDn, "without naming it after the job",
		},
		{"never reclaims", stackEnv, composeUp + composeDn, "never runs reclaim-runner.sh"},
		{
			"reclaims by running the script", stackEnv,
			"      - run: bash .github/actions/setup-go/reclaim-runner.sh\n" + composeUp + composeDn, "",
		},
		{
			"docker run --rm and nothing else", stackEnv,
			setupGo + "      - run: |\n          docker run --rm --name \"$STACK\" \\\n            golang go test ./...\n",
			"no later step with if: always()",
		},
		{
			"docker run, continued, named on a later line, removed always", stackEnv,
			setupGo + "      - run: |\n          # the tests\n          docker run --rm \\\n            --name \"$STACK\" golang go test ./...\n" +
				"      - name: Stop\n        if: ${{ always() }}\n        run: docker rm -f \"$STACK\" || true\n", "",
		},
		{
			"a compose project named in the environment", stackEnv,
			setupGo + "      - run: COMPOSE_PROJECT_NAME=\"$STACK-x\" ./up.sh\n" +
				"      - if: always()\n        run: docker compose -p \"$STACK-x\" down -v\n", "",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			wf := dockerWorkflow(c.keys, c.steps)
			if c.name == "the stack set for the whole workflow" {
				// The same definition, moved from the job to the workflow,
				// passes; here it is left out of both.
				ok := strings.Replace(wf, "permissions:", "env:\n  STACK: iqkvs-${{ github.run_id }}-${{ github.run_attempt }}-${{ github.job }}\npermissions:", 1)
				if got := dockerProblems(t, ok); len(got) != 0 {
					t.Fatalf("with the workflow's STACK: %q", got)
				}
			}
			got := dockerProblems(t, wf)
			switch {
			case c.want == "" && len(got) != 0:
				t.Fatalf("got %q, want none", got)
			case c.want != "" && (len(got) != 1 || !strings.Contains(got[0], c.want)):
				t.Fatalf("got %q, want one problem containing %q", got, c.want)
			}
		})
	}
}

// TestTheTeardownRuleReadsTheRepositorysWorkflows holds the rule to the
// workflows it was written for: every job here that starts a container passes,
// and the check sees each of them start one.
func TestTheTeardownRuleReadsTheRepositorysWorkflows(t *testing.T) {
	for _, f := range []string{"ci.yml", "integration.yml", "integration-sql.yml", "fuzz-campaign.yml", "release.yml", "big-endian.yml"} {
		path := "../../../../.github/workflows/" + f
		problems, err := dockerTeardown(path, f)
		if err != nil {
			t.Fatal(err)
		}
		if len(problems) != 0 {
			t.Errorf("%s: %q", f, problems)
		}
		lines := readLines(t, path)
		starts := 0
		for n, j := range jobs(lines) {
			end := len(lines)
			if js := jobs(lines); n+1 < len(js) {
				end = js[n+1].line - 1
			}
			for _, s := range jobSteps(lines[j.line:end], j.line) {
				for _, cmd := range commands(s.run) {
					if dockerStartRe.MatchString(cmd) {
						starts++
					}
				}
			}
		}
		if starts == 0 {
			t.Errorf("%s: the check found no step that starts a container", f)
		}
	}
}
