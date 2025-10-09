package bbolt_test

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
// allowed".
func TestTheExampleImportsNothingACallerCannotImport(t *testing.T) {
	for _, problem := range exampleImportProblems(productionExample) {
		t.Error(problem)
	}
}

// TestTheExampleShowsWhatASecureConfigurationNeeds decides the clauses of
// the driver report's ninth item that a source checker can decide.
//
// The item asks for a runnable example of a secure production configuration
// with transport security, timeouts, Require and bounded scans. bbolt is a
// library in this process, with no connection to secure, so the first two
// become what a secure configuration of a local store is: a file nobody else
// can read, writes that reach the disk before they return, and a bound on the
// one wait it has, which is for another process holding the file. Each is
// something a program either contains or does not. What is still nobody's
// check is whether the example is one worth copying, which is a judgement.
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
			"internals it would reach",
	}, {
		Item:   9,
		By:     "TestTheExampleShowsWhatASecureConfigurationNeeds",
		Passed: len(secureExampleProblems(productionExample)) == 0,
		Note: "it reads the example's source and decides that it runs, that the directory and the file holding the data " +
			"are created for their owner alone, that NoSync is not turned on, that the wait for another process holding " +
			"the file is bounded, that a strict Require is called with a durability floor and that the enumeration " +
			"carries a limit; this backend is a library in this process, so the item's transport security and timeouts " +
			"become file permissions, durability and the lock's bound, go test runs the example and compares what it " +
			"prints, and whether it is one a person should copy is still a judgement nobody mechanises",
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
	if !src.runs {
		problems = append(problems, file+" has no output comment, so go test compiles the example and never runs it, and a store in this process needs nothing started to run one")
	}
	if !src.createsPrivateDirectory() {
		problems = append(problems, "the example does not create the directory holding the data with a permission for its owner alone")
	}
	if !src.ownerOnlyField("FileMode") {
		problems = append(problems, "the example does not give the file a permission for its owner alone, and the default is a line a reviewer cannot see")
	}
	if !src.set("LockTimeout") {
		problems = append(problems, "the example sets no LockTimeout, so it shows a caller nothing about the wait for another process holding the file")
	}
	if !src.isFalseIfSet("NoSync") {
		problems = append(problems, "the example turns NoSync on, which lets a power loss take writes that were reported as done, and bbolt says a crash with it on can corrupt the file")
	}
	if !src.calls["iqkvs.Require"] {
		problems = append(problems, "the example never calls iqkvs.Require, so it shows a program assuming a capability rather than stating it")
	}
	if !src.isTrue("Strict") {
		problems = append(problems, "the example's requirement is not strict, which is not the requirement item 9 asks an example to show")
	}
	if !src.set("MinDurability") {
		problems = append(problems, "the example's requirement states no durability, so a store opened with NoSync would meet it")
	}
	if !src.set("Limit") {
		problems = append(problems, "the example's enumeration names no Limit, so it shows a reader an unbounded walk of the store")
	}
	if src.set("Unbounded") {
		problems = append(problems, "the example's enumeration asks to be unbounded, which is the opposite of what item 9 asks an example to show")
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
	// runs says whether the file carries an output comment, which is what
	// makes go test run an example rather than only compile it.
	runs bool
	// imports are the file's import paths.
	imports []string
	// fields holds every value a field is given, whether in a composite
	// literal or by assignment through a selector, by the field's name.
	fields map[string][]ast.Expr
	// calls holds every call of the form x.F, as "x.F".
	calls map[string]bool
	// arguments holds the arguments of every such call, by the same name.
	arguments map[string][]ast.Expr
}

// readExample parses the example.
func readExample(file string) (exampleSource, error) {
	parsed, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.ParseComments)
	if err != nil {
		return exampleSource{}, err
	}
	src := exampleSource{fields: map[string][]ast.Expr{}, calls: map[string]bool{}, arguments: map[string][]ast.Expr{}}
	for _, group := range parsed.Comments {
		if strings.HasPrefix(group.Text(), "Output:") {
			src.runs = true
		}
	}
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
					src.arguments[x.Name+"."+fn.Sel.Name] = append(src.arguments[x.Name+"."+fn.Sel.Name], node.Args...)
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

// isFalseIfSet reports whether the example leaves the field unset or gives it
// the literal false and nothing else.
func (s exampleSource) isFalseIfSet(field string) bool {
	for _, value := range s.fields[field] {
		if ident, ok := value.(*ast.Ident); !ok || ident.Name != "false" {
			return false
		}
	}
	return true
}

// ownerOnly reports whether value is an integer literal naming a permission
// that grants nothing to the file's group or to anybody else.
func ownerOnly(value ast.Expr) bool {
	lit, ok := value.(*ast.BasicLit)
	if !ok || lit.Kind != token.INT {
		return false
	}
	mode, err := strconv.ParseUint(lit.Value, 0, 32)
	return err == nil && mode != 0 && mode&0o077 == 0
}

// ownerOnlyField reports whether the example gives the field a permission for
// its owner alone, and never anything else.
func (s exampleSource) ownerOnlyField(field string) bool {
	if !s.set(field) {
		return false
	}
	for _, value := range s.fields[field] {
		if !ownerOnly(value) {
			return false
		}
	}
	return true
}

// createsPrivateDirectory reports whether the example creates a directory
// with a permission only its owner can use.
func (s exampleSource) createsPrivateDirectory() bool {
	for _, call := range []string{"os.MkdirAll", "os.Mkdir"} {
		args := s.arguments[call]
		for i := 1; i < len(args); i += 2 {
			if ownerOnly(args[i]) {
				return true
			}
		}
	}
	return false
}
