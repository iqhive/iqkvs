package memcached_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"strconv"
	"strings"
	"testing"
)

// TestTheExampleImportsNothingACallerCannotImport decides that the runnable
// example is one a reader can actually run.
//
// the driver report's ninth item asks for an example of a secure production
// configuration, and an example is worth what copying it is worth. Everything
// in this file is compiled as an outside caller's program would be, except for
// one thing the compiler cannot tell it: this package sits under
// github.com/iqhive/iqkvs, so an import of that path's internal packages
// compiles here and fails for everybody else with "use of internal package not
// allowed". That is not a hypothetical error either. It is what the example
// used to do, and it was found by building a program outside this repository
// rather than by running the tests, which is exactly the gap this closes.
func TestTheExampleImportsNothingACallerCannotImport(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("reading the package directory: %v", err)
	}

	fset := token.NewFileSet()
	checked := 0
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parsing %s: %v", name, err)
		}
		if file.Name.Name != "memcached_test" {
			// The package's own tests are inside the package and are held to
			// nothing here: they are this repository's code and may import
			// this repository's internals. What must stand on its own is the
			// half a reader reads as a program of theirs.
			continue
		}
		checked++
		for _, spec := range file.Imports {
			assertImportable(t, name, spec)
		}
	}
	if checked == 0 {
		t.Fatal("no file in this package is compiled as an outside caller's program, so the example this checks has gone")
	}
}

// assertImportable fails for an import path no program outside this repository
// may write.
func assertImportable(t *testing.T, file string, spec *ast.ImportSpec) {
	t.Helper()
	path, err := strconv.Unquote(spec.Path.Value)
	if err != nil {
		t.Fatalf("%s imports %s, which is not a quoted path", file, spec.Path.Value)
	}
	if path == "internal" || strings.HasPrefix(path, "internal/") ||
		strings.HasSuffix(path, "/internal") || strings.Contains(path, "/internal/") {
		t.Errorf("%s imports %q, which only a program under github.com/iqhive/iqkvs may do; an example a reader copies has to compile in their module", file, path)
	}
}

// TestTheExampleShowsWhatASecureConfigurationNeeds decides the clauses of
// the driver report's ninth item that a source checker can decide.
//
// The item asks for a runnable example of a secure production configuration
// with transport security, timeouts, Require and bounded scans. Three of those
// four are things a program either contains or does not, and until this existed
// the report said so and named nobody: the example was read by the compiler,
// which has no opinion about any of them, and by a person. The fourth, the
// bounded scan, is not here and cannot be: this backend has no enumeration at
// all, so an example of one would be an example of a call this store does not
// have, and the report states that as the reason rather than as a pass.
//
// What is still nobody's check is whether the example is one worth copying,
// which is a judgement, and this does not pretend otherwise: a file that named
// the four things in dead code would satisfy it. What it stops is the ordinary
// failure, which is a clause quietly leaving the example while the item goes on
// claiming it.
func TestTheExampleShowsWhatASecureConfigurationNeeds(t *testing.T) {
	const file = "example_test.go"

	parsed, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
	if err != nil {
		t.Fatalf("parsing %s: %v", file, err)
	}

	fields := map[string]ast.Expr{}
	calls := map[string]bool{}
	ast.Inspect(parsed, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.KeyValueExpr:
			if key, ok := node.Key.(*ast.Ident); ok {
				fields[key.Name] = node.Value
			}
		case *ast.CallExpr:
			if fn, ok := node.Fun.(*ast.SelectorExpr); ok {
				if pkg, ok := fn.X.(*ast.Ident); ok {
					calls[pkg.Name+"."+fn.Sel.Name] = true
				}
			}
		}
		return true
	})

	if !isTrue(fields["Enabled"]) {
		t.Error("the example does not turn transport security on, and item 9 asks for an example of a configuration with it on")
	}
	if _, off := fields["InsecureSkipVerify"]; off {
		t.Error("the example names InsecureSkipVerify; the one field that turns verification off has no place in the configuration a reader is invited to copy")
	}
	for _, bound := range []string{"Timeout", "HealthTimeout"} {
		if _, ok := fields[bound]; !ok {
			t.Errorf("the example sets no %s, so it shows a caller nothing about bounding an operation whose context carries no deadline", bound)
		}
	}
	if !calls["iqkvs.Require"] {
		t.Error("the example never calls iqkvs.Require, so it shows a program assuming a capability rather than stating it")
	}
	if !isTrue(fields["Strict"]) {
		t.Error("the example's requirement is not strict, and a requirement that admits a store whose limits nobody probed is not the one item 9 asks an example to show")
	}
}

// isTrue reports whether a field's value is the literal true.
//
// A field set from a variable is treated as not set, deliberately: what this
// decides is what a reader sees in the example, and a reader who has to follow a
// variable to find out whether verification is on is reading a different example
// from the one the item asks for.
func isTrue(value ast.Expr) bool {
	ident, ok := value.(*ast.Ident)
	return ok && ident.Name == "true"
}
