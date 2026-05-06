package etcd

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strconv"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/kvtest"
)

// productionExample is the file holding the runnable example the driver report's
// ninth item asks for.
const productionExample = "example_production_test.go"

// TestTheExampleImportsNothingACallerCannotImport decides that the runnable
// example is one a reader can actually run.
//
// The example is compiled as an outside caller's program would be, except for
// one thing the compiler cannot tell it: this package sits under
// github.com/iqhive/iqkvs, so an import of that path's internal packages
// compiles here and fails for everybody else with "use of internal package not
// allowed". It is a live question for this driver in particular, because the
// type of Config.TLS is declared in one of those packages, which is why the
// example sets that field's fields rather than writing it as a literal.
func TestTheExampleImportsNothingACallerCannotImport(t *testing.T) {
	for _, problem := range exampleImportProblems(productionExample) {
		t.Error(problem)
	}
}

// TestTheExampleShowsWhatASecureConfigurationNeeds decides the clauses of
// the driver report's ninth item that a source checker can decide.
//
// The item asks for a runnable example of a secure production configuration
// with transport security, timeouts, Require and bounded scans. Each is
// something a program either contains or does not. What is still nobody's
// check is whether the example is one worth copying, which is a judgement: a
// file naming all of them in dead code would satisfy this. What it stops is the
// ordinary failure, which is a clause quietly leaving the example while the
// report goes on claiming it.
func TestTheExampleShowsWhatASecureConfigurationNeeds(t *testing.T) {
	for _, problem := range secureExampleProblems(productionExample) {
		t.Error(problem)
	}
}

// exampleEvidence is item 9 as the two checks above decide it, for the report.
//
// Each verdict is the check's own result rather than a literal, so a report
// written while the example had lost a clause prints the item as failed.
func exampleEvidence() []kvtest.Evidence {
	return []kvtest.Evidence{{
		Item:   9,
		By:     "TestTheExampleImportsNothingACallerCannotImport",
		Passed: len(exampleImportProblems(productionExample)) == 0,
		Note: "it decides that every import in the package's production example is one a program outside this repository " +
			"may write, which the compiler cannot decide here because this package sits under the import path whose " +
			"internals it would reach, and the type of Config.TLS is declared in one of them",
	}, {
		Item:   9,
		By:     "TestTheExampleShowsWhatASecureConfigurationNeeds",
		Passed: len(secureExampleProblems(productionExample)) == 0,
		Note: "it reads the example's source and decides that transport security is on, that the field which turns " +
			"verification off is not in it and no endpoint is plaintext, that the dial, keepalive and health bounds " +
			"and a bound on every operation are set, that the three limits the client API cannot read are stated, " +
			"that a strict Require is called, that the enumeration carries a limit and that the password is not a " +
			"literal; the example is compiled and not run, because running it needs a cluster, and whether it is one " +
			"a person should copy is still a judgement nobody mechanises",
	}}
}

// secureExampleProblems returns every clause of item 9 the example does not
// show.
func secureExampleProblems(file string) []string {
	src, err := readExample(file)
	if err != nil {
		return []string{err.Error()}
	}
	var problems []string
	if !src.hasExample {
		problems = append(problems, file+" declares no Example function, so go test neither compiles it as one nor shows it in the documentation")
	}
	if !src.isTrue("Enabled") {
		problems = append(problems, "the example does not turn transport security on, and item 9 asks for an example of a configuration with it on")
	}
	if src.set("InsecureSkipVerify") {
		problems = append(problems, "the example names InsecureSkipVerify; the one field that turns verification off has no place in the configuration a reader is invited to copy")
	}
	if src.mentions("http://") {
		problems = append(problems, "the example names an http:// endpoint, which the client library dials in plaintext whatever the transport security says")
	}
	for _, bound := range []string{"DialTimeout", "KeepAliveTimeout", "HealthTimeout"} {
		if !src.set(bound) {
			problems = append(problems, "the example sets no "+bound+", so it shows a caller nothing about bounding a wait whose context carries no deadline")
		}
	}
	if !src.calls["iqkvs.WithTimeout"] {
		problems = append(problems, "the example bounds no operation, and the configuration's bounds end at Open")
	}
	for _, fact := range []string{"MaxTxnOps", "MaxRequestBytes", "MinLeaseTTL"} {
		if !src.set(fact) {
			problems = append(problems, "the example does not state "+fact+", so its store publishes a guess and its own strict requirement refuses it")
		}
	}
	if !src.calls["iqkvs.Require"] {
		problems = append(problems, "the example never calls iqkvs.Require, so it shows a program assuming a capability rather than stating it")
	}
	if !src.isTrue("Strict") {
		problems = append(problems, "the example's requirement is not strict, and a requirement that admits a store whose server-dependent fields nobody verified is not the one item 9 asks an example to show")
	}
	if !src.set("Limit") {
		problems = append(problems, "the example's enumeration names no Limit, so it shows a reader an unbounded walk of a keyspace")
	}
	if src.set("Unbounded") {
		problems = append(problems, "the example's enumeration asks to be unbounded, which is the opposite of what item 9 asks an example to show")
	}
	if src.literal("Password") {
		problems = append(problems, "the example writes the password as a literal rather than reading it from somewhere a source tree does not carry")
	}
	return problems
}

// exampleImportProblems returns every import in the example that no program
// outside this repository may write.
func exampleImportProblems(file string) []string {
	src, err := readExample(file)
	if err != nil {
		return []string{err.Error()}
	}
	var problems []string
	for _, path := range src.imports {
		if path == "internal" || strings.HasPrefix(path, "internal/") ||
			strings.HasSuffix(path, "/internal") || strings.Contains(path, "/internal/") {
			problems = append(problems, file+" imports "+strconv.Quote(path)+
				", which only a program under github.com/iqhive/iqkvs may do; an example a reader copies has to compile in their module")
		}
	}
	return problems
}

// exampleSource is what the checks read out of the example's syntax.
type exampleSource struct {
	// hasExample says whether the file declares a function go test treats as
	// an example.
	hasExample bool
	// imports are the file's import paths.
	imports []string
	// fields holds every value a field is given, whether in a composite
	// literal or by assignment through a selector, by the field's name.
	fields map[string][]ast.Expr
	// calls holds every call of the form x.F, as "x.F".
	calls map[string]bool
	// literals holds every string literal.
	literals []string
}

// readExample parses the example.
func readExample(file string) (exampleSource, error) {
	parsed, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.ParseComments)
	if err != nil {
		return exampleSource{}, err
	}
	src := exampleSource{fields: map[string][]ast.Expr{}, calls: map[string]bool{}}
	for _, spec := range parsed.Imports {
		path, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			return exampleSource{}, err
		}
		src.imports = append(src.imports, path)
	}
	ast.Inspect(parsed, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.FuncDecl:
			if node.Recv == nil && strings.HasPrefix(node.Name.Name, "Example") {
				src.hasExample = true
			}
		case *ast.KeyValueExpr:
			if key, ok := node.Key.(*ast.Ident); ok {
				src.fields[key.Name] = append(src.fields[key.Name], node.Value)
			}
		case *ast.AssignStmt:
			if len(node.Lhs) == len(node.Rhs) {
				for i, lhs := range node.Lhs {
					if sel, ok := lhs.(*ast.SelectorExpr); ok {
						src.fields[sel.Sel.Name] = append(src.fields[sel.Sel.Name], node.Rhs[i])
					}
				}
			}
		case *ast.CallExpr:
			if fn, ok := node.Fun.(*ast.SelectorExpr); ok {
				if x, ok := fn.X.(*ast.Ident); ok {
					src.calls[x.Name+"."+fn.Sel.Name] = true
				}
			}
		case *ast.BasicLit:
			if node.Kind == token.STRING {
				if s, err := strconv.Unquote(node.Value); err == nil {
					src.literals = append(src.literals, s)
				}
			}
		}
		return true
	})
	return src, nil
}

// set reports whether the example gives the field a value anywhere.
func (s exampleSource) set(field string) bool { return len(s.fields[field]) > 0 }

// isTrue reports whether the example gives the field the literal true and
// never anything else.
//
// A field set from a variable is treated as not set, deliberately: what this
// decides is what a reader sees, and a reader who has to follow a variable to
// find out whether verification is on is reading a different example.
func (s exampleSource) isTrue(field string) bool {
	if !s.set(field) {
		return false
	}
	for _, value := range s.fields[field] {
		if ident, ok := value.(*ast.Ident); !ok || ident.Name != "true" {
			return false
		}
	}
	return true
}

// literal reports whether the example gives the field a literal anywhere.
func (s exampleSource) literal(field string) bool {
	for _, value := range s.fields[field] {
		if _, ok := value.(*ast.BasicLit); ok {
			return true
		}
	}
	return false
}

// mentions reports whether any string literal in the example contains text.
func (s exampleSource) mentions(text string) bool {
	for _, str := range s.literals {
		if strings.Contains(str, text) {
			return true
		}
	}
	return false
}
