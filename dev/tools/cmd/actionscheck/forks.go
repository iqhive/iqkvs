package main

// The rules in this file are about who can start a workflow and with what
// token, rather than about what the workflow runs.
//
// A pull request from a fork runs the workflow files of its own head commit,
// so nothing written here stops a fork that edits a workflow from asking for a
// self-hosted runner. Two settings do that: the approval GitHub asks for before
// it runs a fork's workflows, and the runner group that decides which
// repositories and workflows may use a runner. What this check stops is the
// mistake that needs no attacker: a
// job added or changed here that a fork's pull request would run, unedited, on
// a runner that outlives the job.

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"regexp"
	"strconv"
	"strings"
)

var (
	jobsKeyRe       = regexp.MustCompile(`^jobs:\s*(#.*)?$`)
	permissionsRe   = regexp.MustCompile(`^permissions:\s*(.*?)\s*(#.*)?$`)
	hostedLabelRe   = regexp.MustCompile(`^(ubuntu|windows|macos)-[A-Za-z0-9.-]+$`)
	wholeExprRe     = regexp.MustCompile(`^\$\{\{(.*)\}\}$`)
	blockScalarRe   = regexp.MustCompile(`^[>|][+-]?$`)
	flowListRe      = regexp.MustCompile(`^\[(.*)\]$`)
	permissionKeyRe = regexp.MustCompile(`^\s+([a-z-]+):\s*([a-z-]+)\s*(#.*)?$`)
)

// anyoneTriggers are the events anybody with an account can cause on a public
// repository, other than pull_request, which forkSafety models, and
// pull_request_target, which check refuses. A workflow they start runs the
// default branch's files with a token that can write and with the secrets, so
// a job that then reads the issue, the comment or another run's artefacts is
// running text somebody outside the project wrote. None is used here, and one
// that is wanted is a decision for this check, made where it is read.
var anyoneTriggers = map[string]bool{
	"issue_comment":               true,
	"issues":                      true,
	"discussion":                  true,
	"discussion_comment":          true,
	"fork":                        true,
	"watch":                       true,
	"pull_request_review":         true,
	"pull_request_review_comment": true,
	"workflow_run":                true,
}

// triggers returns the events a workflow file names under its top-level on:
// key, whether as a block, a flow list or a single name.
func triggers(lines []string) map[string]int {
	out := map[string]int{}
	inOn := false
	for i, line := range lines {
		if m := onBlockRe.FindStringSubmatch(line); m != nil {
			inOn = true
			inline := strings.TrimSpace(m[1])
			if c := strings.Index(inline, "#"); c >= 0 {
				inline = strings.TrimSpace(inline[:c])
			}
			if inline != "" {
				inOn = false
				inline = strings.TrimSuffix(strings.TrimPrefix(inline, "["), "]")
				for name := range strings.SplitSeq(inline, ",") {
					out[strings.Trim(strings.TrimSpace(name), `"'`)] = i + 1
				}
			}
			continue
		}
		if inOn && topLevelRe.MatchString(line) {
			inOn = false
		}
		if !inOn {
			continue
		}
		// Only the keys directly under on:, which are indented two spaces in
		// every workflow here; a deeper key is a trigger's own setting.
		if m := triggerRe.FindStringSubmatch(line); m != nil && len(line)-len(strings.TrimLeft(line, " ")) == 2 {
			out[m[1]] = i + 1
		}
	}
	return out
}

// job is what this check reads of one job: where it is, and the text of its
// if: and runs-on: values, with a folded or literal block joined into one line.
type job struct {
	id       string
	line     int
	cond     string // empty when the job has no if:
	hasCond  bool
	runsOn   string
	hasRuns  bool
	runsList []string // runs-on written as a block list
}

// jobs returns the jobs under the top-level jobs: key.
func jobs(lines []string) []job {
	var out []job
	start := -1
	for i, line := range lines {
		if jobsKeyRe.MatchString(line) {
			start = i + 1
			break
		}
	}
	if start < 0 {
		return nil
	}
	jobIndent := -1
	var cur *job
	keyIndent := -1
	for i := start; i < len(lines); i++ {
		line := lines[i]
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		if topLevelRe.MatchString(line) {
			break
		}
		indent := len(line) - len(strings.TrimLeft(line, " "))
		if jobIndent < 0 {
			jobIndent = indent
		}
		if indent == jobIndent {
			m := mapKeyRe.FindStringSubmatch(line)
			if m == nil {
				continue
			}
			out = append(out, job{id: m[2], line: i + 1})
			cur = &out[len(out)-1]
			keyIndent = -1
			continue
		}
		if cur == nil || indent < jobIndent {
			continue
		}
		if keyIndent < 0 {
			keyIndent = indent
		}
		if indent != keyIndent {
			continue
		}
		m := mapKeyRe.FindStringSubmatch(line)
		if m == nil || (m[2] != "if" && m[2] != "runs-on") {
			continue
		}
		value := strings.TrimSpace(line[strings.Index(line, ":")+1:])
		var block []string
		var list []string
		switch {
		case value == "" || blockScalarRe.MatchString(value):
			// A block scalar's lines are its text, a # among them included; a
			// block list's comments are comments.
			scalar := value != ""
			for i+1 < len(lines) {
				next := lines[i+1]
				nt := strings.TrimSpace(next)
				ni := len(next) - len(strings.TrimLeft(next, " "))
				if nt != "" && ni <= keyIndent {
					break
				}
				i++
				if nt == "" || (!scalar && strings.HasPrefix(nt, "#")) {
					continue
				}
				if !scalar {
					if e := listEntryRe.FindStringSubmatch(next); e != nil {
						list = append(list, unquote(e[2]))
						continue
					}
				}
				block = append(block, nt)
			}
			value = strings.Join(block, " ")
		default:
			value = plainScalar(value)
		}
		switch m[2] {
		case "if":
			cur.cond, cur.hasCond = value, true
		case "runs-on":
			cur.runsOn, cur.hasRuns, cur.runsList = value, true, list
		}
	}
	return out
}

// plainScalar reads a value written on its key's line: a quoted string
// without its quotes, or a plain one up to a comment.
func plainScalar(s string) string {
	switch {
	case len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"':
		return s[1 : len(s)-1]
	case len(s) >= 2 && s[0] == '\'' && s[len(s)-1] == '\'':
		return strings.ReplaceAll(s[1:len(s)-1], "''", "'")
	}
	if c := strings.Index(s, " #"); c >= 0 {
		s = s[:c]
	}
	return strings.TrimSpace(s)
}

// forkSafety returns a problem for each job that a pull request from a fork
// could run on a runner other than a GitHub-hosted one, and for each trigger
// anybody can cause that is not pull_request.
//
// A job passes when its if: is false for every pull request from a fork, or
// when its runs-on is a GitHub-hosted label for every one. Both are worked out
// by evaluating the expression with what a fork's pull request fixes (the
// event's name, and a head repository that is not this one) and everything
// else unknown: a label added later, a repository variable, the repository's
// visibility. An expression that depends on one of those is taken as able to
// go either way.
func forkSafety(path, rel string) ([]string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(string(b), "\n")
	trig := triggers(lines)

	var problems []string
	for name, line := range trig {
		if anyoneTriggers[name] {
			problems = append(problems, fmt.Sprintf(
				"%s:%d: %s is an event anybody can cause on a public repository, and its workflow runs with this "+
					"repository's secrets and a token that can write; actionscheck refuses it until a decision here allows it",
				rel, line, name))
		}
	}
	if _, ok := trig["pull_request"]; !ok {
		return problems, nil
	}

	for _, j := range jobs(lines) {
		if j.hasCond {
			cond, perr := evalExpr(j.cond, true)
			if perr != nil {
				problems = append(problems, fmt.Sprintf(
					"%s:%d: job %s: its if: could not be read (%v), so it cannot be shown to skip a pull request from a fork",
					rel, j.line, j.id, perr))
				continue
			}
			if cond.falsy() {
				continue
			}
		}
		hosted, why := runsHosted(j)
		if hosted {
			continue
		}
		problems = append(problems, fmt.Sprintf(
			"%s:%d: job %s can run for a pull request from a fork, and its runs-on %s, so the fork's code could run on a "+
				"self-hosted runner. Skip it for a fork (github.event.pull_request.head.repo.full_name == github.repository "+
				"in its if:) or send a fork to a GitHub-hosted runner, as ci.yml's lint job does",
			rel, j.line, j.id, why))
	}
	return problems, nil
}

// runsHosted says whether a job's runs-on is a GitHub-hosted label for every
// pull request from a fork, and if not, why not.
func runsHosted(j job) (bool, string) {
	if !j.hasRuns {
		return false, "is not given (a job that calls a reusable workflow runs where that workflow says)"
	}
	if len(j.runsList) > 0 {
		return labelsHosted(j.runsList)
	}
	value := j.runsOn
	if m := wholeExprRe.FindStringSubmatch(value); m != nil {
		v, err := evalExpr(m[1], false)
		if err != nil {
			return false, fmt.Sprintf("could not be read (%v)", err)
		}
		if !v.known {
			return false, "depends on something a pull request does not fix"
		}
		switch x := v.v.(type) {
		case string:
			return labelsHosted([]string{x})
		case []any:
			var labels []string
			for _, e := range x {
				s, ok := e.(string)
				if !ok {
					return false, "is a list holding something other than a label"
				}
				labels = append(labels, s)
			}
			return labelsHosted(labels)
		}
		return false, "is not a label"
	}
	if strings.Contains(value, "${{") {
		return false, "holds an expression this check does not evaluate"
	}
	if m := flowListRe.FindStringSubmatch(value); m != nil {
		var labels []string
		for e := range strings.SplitSeq(m[1], ",") {
			labels = append(labels, unquote(e))
		}
		return labelsHosted(labels)
	}
	return labelsHosted([]string{unquote(value)})
}

func labelsHosted(labels []string) (bool, string) {
	if len(labels) == 1 && hostedLabelRe.MatchString(labels[0]) {
		return true, ""
	}
	return false, fmt.Sprintf("is %q, which is not a GitHub-hosted label", strings.Join(labels, ", "))
}

// Repository-level token defaults can change independently of a workflow.
// Require an explicit read-only baseline before individual jobs request more.
func defaultPermissions(path, rel string) ([]string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(string(b), "\n")
	for i, line := range lines {
		m := permissionsRe.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		switch m[1] {
		case "read-all", "{}":
			return nil, nil
		case "":
		default:
			return []string{fmt.Sprintf("%s:%d: the default permissions are %q; give the workflow read-all, {} or "+
				"read and none alone, and grant a write to the job that needs it", rel, i+1, m[1])}, nil
		}
		var problems []string
		n := 0
		for k := i + 1; k < len(lines); k++ {
			next := lines[k]
			if strings.TrimSpace(next) == "" || strings.HasPrefix(strings.TrimSpace(next), "#") {
				continue
			}
			if topLevelRe.MatchString(next) {
				break
			}
			p := permissionKeyRe.FindStringSubmatch(next)
			if p == nil {
				problems = append(problems, fmt.Sprintf("%s:%d: the default permissions could not be read here", rel, k+1))
				continue
			}
			n++
			if p[2] != "read" && p[2] != "none" {
				problems = append(problems, fmt.Sprintf("%s:%d: the default permissions grant %s: %s; grant a write to "+
					"the job that needs it, not to every job in the workflow", rel, k+1, p[1], p[2]))
			}
		}
		if n == 0 && len(problems) == 0 {
			problems = append(problems, fmt.Sprintf("%s:%d: permissions: names no permission", rel, i+1))
		}
		return problems, nil
	}
	return []string{fmt.Sprintf("%s: the workflow does not set its default permissions, so its token gets the "+
		"repository's default; add a top-level permissions: of contents: read", rel)}, nil
}

// ---------------------------------------------------------------------------
// Expressions, as GitHub Actions evaluates them, over a pull request from a
// fork with everything it does not fix left unknown.

// val is an expression's value. When known is false the value is unknown and
// truth says what is known about its truthiness: -1 falsy, 1 truthy, 0 either.
type val struct {
	known bool
	v     any
	truth int
}

func knownVal(v any) val { return val{known: true, v: v} }

var unknown = val{}

func (x val) truthiness() int {
	if !x.known {
		return x.truth
	}
	switch v := x.v.(type) {
	case nil:
		return -1
	case bool:
		if v {
			return 1
		}
		return -1
	case float64:
		if v == 0 || math.IsNaN(v) {
			return -1
		}
		return 1
	case string:
		if v == "" {
			return -1
		}
		return 1
	}
	return 1
}

func (x val) falsy() bool { return x.truthiness() < 0 }

// forkContext is what a pull request from a fork fixes. The two repositories
// are names of this check's own: all that matters is that they differ.
var forkContext = map[string]any{
	"github.event_name":                             "pull_request",
	"github.repository":                             "this/repository",
	"github.event.pull_request.head.repo.full_name": "someone/fork",
	"github.event.pull_request.head.repo.fork":      true,
}

type tok struct {
	kind string // "op", "str", "num", "id", "end"
	s    string
}

func lex(src string) ([]tok, error) {
	var out []tok
	for i := 0; i < len(src); {
		c := src[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		case c == '\'':
			var sb strings.Builder
			j := i + 1
			for ; j < len(src); j++ {
				if src[j] == '\'' {
					if j+1 < len(src) && src[j+1] == '\'' {
						sb.WriteByte('\'')
						j++
						continue
					}
					break
				}
				sb.WriteByte(src[j])
			}
			if j >= len(src) {
				return nil, errors.New("unterminated string")
			}
			out = append(out, tok{"str", sb.String()})
			i = j + 1
		case strings.HasPrefix(src[i:], "&&"), strings.HasPrefix(src[i:], "||"),
			strings.HasPrefix(src[i:], "=="), strings.HasPrefix(src[i:], "!="),
			strings.HasPrefix(src[i:], "<="), strings.HasPrefix(src[i:], ">="):
			out = append(out, tok{"op", src[i : i+2]})
			i += 2
		case strings.ContainsRune("()[],.!<>*", rune(c)):
			out = append(out, tok{"op", string(c)})
			i++
		case c >= '0' && c <= '9' || c == '-':
			j := i + 1
			for j < len(src) && (src[j] >= '0' && src[j] <= '9' || src[j] == '.' || src[j] == 'x' || src[j] == 'e') {
				j++
			}
			out = append(out, tok{"num", src[i:j]})
			i = j
		case c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z':
			j := i + 1
			for j < len(src) && (src[j] == '_' || src[j] == '-' || src[j] >= 'a' && src[j] <= 'z' ||
				src[j] >= 'A' && src[j] <= 'Z' || src[j] >= '0' && src[j] <= '9') {
				j++
			}
			out = append(out, tok{"id", src[i:j]})
			i = j
		default:
			return nil, fmt.Errorf("unexpected %q", c)
		}
	}
	return append(out, tok{"end", ""}), nil
}

type parser struct {
	toks []tok
	pos  int
}

func (p *parser) peek() tok { return p.toks[p.pos] }
func (p *parser) next() tok { t := p.toks[p.pos]; p.pos++; return t }
func (p *parser) accept(op string) bool {
	if t := p.peek(); t.kind == "op" && t.s == op {
		p.pos++
		return true
	}
	return false
}

// evalExpr evaluates src. stripWrapper allows the whole of it to be wrapped
// in ${{ }}, as an if: may be.
func evalExpr(src string, stripWrapper bool) (val, error) {
	src = strings.TrimSpace(src)
	if m := wholeExprRe.FindStringSubmatch(src); m != nil && stripWrapper {
		src = m[1]
	}
	toks, err := lex(src)
	if err != nil {
		return unknown, err
	}
	p := &parser{toks: toks}
	v, err := p.or()
	if err != nil {
		return unknown, err
	}
	if p.peek().kind != "end" {
		return unknown, fmt.Errorf("unexpected %q", p.peek().s)
	}
	return v, nil
}

func (p *parser) or() (val, error) {
	l, err := p.and()
	if err != nil {
		return l, err
	}
	for p.accept("||") {
		r, err := p.and()
		if err != nil {
			return r, err
		}
		switch t := l.truthiness(); {
		case t > 0:
		case t < 0:
			l = r
		default:
			// Either l, which may be truthy, or r.
			l = unknown
			if r.truthiness() > 0 {
				l = val{truth: 1}
			}
		}
	}
	return l, nil
}

func (p *parser) and() (val, error) {
	l, err := p.equality()
	if err != nil {
		return l, err
	}
	for p.accept("&&") {
		r, err := p.equality()
		if err != nil {
			return r, err
		}
		switch t := l.truthiness(); {
		case t < 0:
		case t > 0:
			l = r
		default:
			// Either l, which may be falsy, or r.
			l = unknown
			if r.truthiness() < 0 {
				l = val{truth: -1}
			}
		}
	}
	return l, nil
}

func (p *parser) equality() (val, error) {
	l, err := p.comparison()
	if err != nil {
		return l, err
	}
	for {
		var op string
		switch {
		case p.accept("=="):
			op = "=="
		case p.accept("!="):
			op = "!="
		default:
			return l, nil
		}
		r, err := p.comparison()
		if err != nil {
			return r, err
		}
		if !l.known || !r.known {
			l = unknown
			continue
		}
		eq := looseEqual(l.v, r.v)
		l = knownVal(eq == (op == "=="))
	}
}

func (p *parser) comparison() (val, error) {
	l, err := p.unary()
	if err != nil {
		return l, err
	}
	for {
		t := p.peek()
		if t.kind != "op" || (t.s != "<" && t.s != ">" && t.s != "<=" && t.s != ">=") {
			return l, nil
		}
		p.next()
		if _, err := p.unary(); err != nil {
			return unknown, err
		}
		l = unknown
	}
}

func (p *parser) unary() (val, error) {
	if p.accept("!") {
		v, err := p.unary()
		if err != nil {
			return v, err
		}
		if v.known {
			return knownVal(v.falsy()), nil
		}
		return val{truth: -v.truth}, nil
	}
	return p.primary()
}

func (p *parser) primary() (val, error) {
	t := p.next()
	switch t.kind {
	case "str":
		return knownVal(t.s), nil
	case "num":
		f, err := strconv.ParseFloat(t.s, 64)
		if err != nil {
			return unknown, nil
		}
		return knownVal(f), nil
	case "op":
		if t.s == "(" {
			v, err := p.or()
			if err != nil {
				return v, err
			}
			if !p.accept(")") {
				return unknown, errors.New("missing )")
			}
			return p.postfix(v, "")
		}
		return unknown, fmt.Errorf("unexpected %q", t.s)
	case "id":
		switch t.s {
		case "true":
			return knownVal(true), nil
		case "false":
			return knownVal(false), nil
		case "null":
			return knownVal(nil), nil
		}
		if p.accept("(") {
			var args []val
			if !p.accept(")") {
				for {
					a, err := p.or()
					if err != nil {
						return a, err
					}
					args = append(args, a)
					if p.accept(")") {
						break
					}
					if !p.accept(",") {
						return unknown, fmt.Errorf("missing , or ) in %s()", t.s)
					}
				}
			}
			return p.postfix(call(t.s, args), "")
		}
		return p.postfix(unknown, t.s)
	}
	return unknown, errors.New("unexpected end")
}

// postfix reads the property accesses after a primary. path is the dotted
// context path so far, or "" once it is no longer one this check knows.
func (p *parser) postfix(v val, path string) (val, error) {
	for {
		switch {
		case p.accept("."):
			t := p.next()
			if t.kind == "op" && t.s == "*" {
				path, v = "", unknown
				continue
			}
			if t.kind != "id" {
				return unknown, fmt.Errorf("unexpected %q after a dot", t.s)
			}
			if path != "" {
				path += "." + t.s
			}
		case p.accept("["):
			if _, err := p.or(); err != nil {
				return unknown, err
			}
			if !p.accept("]") {
				return unknown, errors.New("missing ]")
			}
			path = ""
		default:
			if path != "" {
				if x, ok := forkContext[strings.ToLower(path)]; ok {
					return knownVal(x), nil
				}
				return unknown, nil
			}
			return v, nil
		}
		v = unknown
	}
}

func call(name string, args []val) val {
	allKnown := true
	for _, a := range args {
		allKnown = allKnown && a.known
	}
	switch strings.ToLower(name) {
	case "fromjson":
		if len(args) == 1 && allKnown {
			if s, ok := args[0].v.(string); ok {
				var x any
				if json.Unmarshal([]byte(s), &x) == nil {
					return knownVal(x)
				}
			}
		}
	case "contains", "startswith", "endswith":
		if len(args) == 2 && allKnown {
			a, aok := args[0].v.(string)
			b, bok := args[1].v.(string)
			if aok && bok {
				a, b = strings.ToLower(a), strings.ToLower(b)
				switch strings.ToLower(name) {
				case "contains":
					return knownVal(strings.Contains(a, b))
				case "startswith":
					return knownVal(strings.HasPrefix(a, b))
				default:
					return knownVal(strings.HasSuffix(a, b))
				}
			}
		}
	}
	return unknown
}

// looseEqual is Actions' ==: strings compare without regard to case, and
// values of different types are compared as numbers.
func looseEqual(a, b any) bool {
	if as, ok := a.(string); ok {
		if bs, ok := b.(string); ok {
			return strings.EqualFold(as, bs)
		}
	}
	if ab, ok := a.(bool); ok {
		if bb, ok := b.(bool); ok {
			return ab == bb
		}
	}
	if a == nil && b == nil {
		return true
	}
	return toNumber(a) == toNumber(b)
}

func toNumber(x any) float64 {
	switch v := x.(type) {
	case nil:
		return 0
	case bool:
		if v {
			return 1
		}
		return 0
	case float64:
		return v
	case string:
		if strings.TrimSpace(v) == "" {
			return 0
		}
		if f, err := strconv.ParseFloat(strings.TrimSpace(v), 64); err == nil {
			return f
		}
	}
	return math.NaN()
}
