package firestore_test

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
const productionExample = "example_test.go"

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
// with transport security, timeouts, Require and bounded scans. Each is
// something a program either contains or does not. What is still nobody's
// check is whether the example is one worth copying, which is a judgement: a
// file naming all of them in dead code would satisfy this. What it stops is the
// ordinary failure, which is a clause quietly leaving the example while the
// report goes on claiming it.
//
// Transport security here is the absence of something rather than a switch:
// the client library speaks TLS to Firestore's endpoint unless it is told it is
// talking to an emulator, by Config.Emulator, or is handed a connection
// somebody else dialled. The environment variable the library's other client
// reads never configures this driver, which is its own hazard: a program that
// sets it believes it is talking to an emulator. Open refuses in that case, so
// the example's part is to leave the variable alone, neither reading it, which
// invites passing it to Emulator, nor changing it.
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
		Note: "it decides that every import in the package's runnable example is one a program outside this repository " +
			"may write, which the compiler cannot decide here because this package sits under the import path whose " +
			"internals it would reach",
	}, {
		Item:   9,
		By:     "TestTheExampleShowsWhatASecureConfigurationNeeds",
		Passed: len(secureExampleProblems(productionExample)) == 0,
		Note: "it reads the example's source and decides that nothing in it takes the client off TLS, neither an emulator, " +
			"a connection dialled elsewhere nor unauthenticated options, that it neither reads nor changes the emulator " +
			"variable, which Open itself refuses when it is set with no Emulator, that Open and every operation are " +
			"bounded, that a strict Require is called and that the " +
			"enumeration carries a limit; the example is compiled and not run, because running it needs a database, " +
			"and whether it is one a person should copy is still a judgement nobody mechanises",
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
	if src.set("Emulator") {
		problems = append(problems, "the example names an emulator, which turns transport security and authentication off")
	}
	for _, call := range []string{"option.WithGRPCConn", "option.WithoutAuthentication", "insecure.NewCredentials", "grpc.WithInsecure"} {
		if src.calls[call] {
			problems = append(problems, "the example calls "+call+", which takes the client off the TLS connection the library would otherwise dial")
		}
	}
	if src.readsVariable("FIRESTORE_EMULATOR_HOST") {
		problems = append(problems, "the example reads FIRESTORE_EMULATOR_HOST, which Open already refuses when it is set with no Emulator; "+
			"a reader who copies a read of it is one step from passing it to Emulator, which lets the environment turn transport security off")
	}
	for _, call := range []string{"os.Setenv", "os.Unsetenv", "os.Clearenv"} {
		if src.calls[call] {
			problems = append(problems, "the example calls "+call+", which can take away the variable Open refuses on, and with it the refusal")
		}
	}
	if !src.set("OpenTimeout") {
		problems = append(problems, "the example sets no OpenTimeout, so it shows a caller nothing about bounding the checks Open makes")
	}
	if !src.calls["iqkvs.WithTimeout"] {
		problems = append(problems, "the example bounds no operation, so it shows a caller nothing about a call whose context carries no deadline")
	}
	if !src.calls["iqkvs.Require"] {
		problems = append(problems, "the example never calls iqkvs.Require, so it shows a program assuming a capability rather than stating it")
	}
	if !src.isTrue("Strict") {
		problems = append(problems, "the example's requirement is not strict, and a requirement that admits a store whose backend-dependent fields nobody verified is not the one item 9 asks an example to show")
	}
	if !src.set("Limit") {
		problems = append(problems, "the example's enumeration names no Limit, so it shows a reader an unbounded walk of a table")
	}
	if src.set("Unbounded") {
		problems = append(problems, "the example's enumeration asks to be unbounded, which is the opposite of what item 9 asks an example to show")
	}
	if logged := src.loggedEnumerated(); len(logged) > 0 {
		problems = append(problems, "the example prints what its enumeration yields ("+strings.Join(logged, ", ")+
			"), and keys never appear in logs: a reader who copies it writes every key to the log")
	}
	if src.calls["bounded.Create"] && !src.calls["iqkvs.IsAmbiguous"] {
		problems = append(problems, "the example's conditional write never asks iqkvs.IsAmbiguous, so it shows a reader treating a "+
			"write whose answer was lost as one that did not happen, when it may have taken the lock")
	}
	return problems
}

// loggedEnumerated returns the enumeration variables the example passes to a
// printing call: log, fmt or slog.
func (s exampleSource) loggedEnumerated() []string {
	var out []string
	for call, args := range s.arguments {
		pkg, _, _ := strings.Cut(call, ".")
		if pkg != "log" && pkg != "fmt" && pkg != "slog" {
			continue
		}
		for _, arg := range args {
			ast.Inspect(arg, func(n ast.Node) bool {
				if id, ok := n.(*ast.Ident); ok && s.enumerated[id.Name] {
					out = append(out, call+"("+id.Name+")")
				}
				return true
			})
		}
	}
	return out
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
	// arguments holds the arguments of every such call, by the same name.
	arguments map[string][]ast.Expr
	// enumerated holds the names a range over a Keys or Scan call binds its
	// key or entry to.
	enumerated map[string]bool
}

// readExample parses the example.
func readExample(file string) (exampleSource, error) {
	parsed, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.ParseComments)
	if err != nil {
		return exampleSource{}, err
	}
	src := exampleSource{
		fields: map[string][]ast.Expr{}, calls: map[string]bool{}, arguments: map[string][]ast.Expr{},
		enumerated: map[string]bool{},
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
		case *ast.RangeStmt:
			if call, ok := node.X.(*ast.CallExpr); ok {
				if fn, ok := call.Fun.(*ast.SelectorExpr); ok && (fn.Sel.Name == "Keys" || fn.Sel.Name == "Scan") {
					if id, ok := node.Key.(*ast.Ident); ok && id.Name != "_" {
						src.enumerated[id.Name] = true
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

// readsVariable reports whether the example reads the named environment
// variable.
func (s exampleSource) readsVariable(name string) bool {
	for _, call := range []string{"os.Getenv", "os.LookupEnv"} {
		for _, arg := range s.arguments[call] {
			if lit, ok := arg.(*ast.BasicLit); ok && lit.Kind == token.STRING && lit.Value == strconv.Quote(name) {
				return true
			}
		}
	}
	return false
}
