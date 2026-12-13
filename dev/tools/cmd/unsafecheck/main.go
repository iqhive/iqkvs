// Command unsafecheck enforces the repository's unsafe-code confinement rules.
//
// criterion 1 permits `unsafe` only inside internal/unsafeutil (and in
// test files). Related prohibitions travel with it: no //go:linkname, no
// reflect.SliceHeader or reflect.StringHeader, and no assembly in the root
// module.
//
// This walks every Go file in the repository rather than running as a vet tool,
// because build-tagged files are exactly where a violation would hide from a
// tag-filtered analysis.
//
// Usage:
//
//	go run ./dev/tools/cmd/unsafecheck [root]
package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// allowedUnsafe lists the directories, relative to a module root and using
// forward slashes, whose non-test files may import "unsafe".
var allowedUnsafe = []string{
	"internal/unsafeutil",
}

type finding struct {
	pos  string
	rule string
	msg  string
}

func main() {
	root := "."
	if len(os.Args) > 1 && !strings.HasPrefix(os.Args[1], "-") {
		root = os.Args[1]
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		fatal(err)
	}

	var findings []finding
	fset := token.NewFileSet()

	err = filepath.WalkDir(abs, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch d.Name() {
			case ".git", "node_modules", "site":
				return fs.SkipDir
			}
			// Match the go command's "./..." walk so hidden checkouts
			// and caches cannot add files from another tree.
			if path != abs && strings.HasPrefix(d.Name(), ".") {
				return fs.SkipDir
			}
			return nil
		}
		rel, rerr := filepath.Rel(abs, path)
		if rerr != nil {
			return rerr
		}
		rel = filepath.ToSlash(rel)

		switch {
		case strings.HasSuffix(path, ".s"):
			if inRootModule(abs, path) {
				findings = append(findings, finding{
					rel, "no-assembly",
					"assembly is not permitted in the root module; vector code arrives through the standard library behind a build tag with a portable fallback",
				})
			}
			return nil
		case !strings.HasSuffix(path, ".go"):
			return nil
		}

		f, perr := parser.ParseFile(fset, path, nil, parser.ParseComments)
		if perr != nil {
			// A file that does not parse is a compile error the build reports;
			// do not duplicate it here.
			return nil
		}
		findings = append(findings, checkFile(fset, f, rel)...)
		return nil
	})
	if err != nil {
		fatal(err)
	}

	if len(findings) == 0 {
		return
	}
	for _, f := range findings {
		fmt.Fprintf(os.Stderr, "%s: [%s] %s\n", f.pos, f.rule, f.msg)
	}
	fmt.Fprintf(os.Stderr, "\nunsafecheck: %d violation(s)\n", len(findings))
	os.Exit(1)
}

// inRootModule reports whether path belongs to the module rooted at root,
// rather than to a nested module.
func inRootModule(root, path string) bool {
	dir := filepath.Dir(path)
	for {
		if dir == root {
			return true
		}
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return false
		}
		parent := filepath.Dir(dir)
		if parent == dir || len(parent) < len(root) {
			return false
		}
		dir = parent
	}
}

func checkFile(fset *token.FileSet, f *ast.File, rel string) []finding {
	var out []finding
	isTest := strings.HasSuffix(rel, "_test.go")
	dir := dirOf(rel)

	for _, imp := range f.Imports {
		p, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			continue
		}
		if p == "unsafe" && !isTest && !unsafeAllowed(dir) {
			out = append(out, finding{
				pos:  fset.Position(imp.Pos()).String(),
				rule: "unsafe-confinement",
				msg:  `import "unsafe" is permitted only in internal/unsafeutil (criterion 1) or in _test.go files`,
			})
		}
	}

	for _, group := range f.Comments {
		for _, c := range group.List {
			if strings.HasPrefix(c.Text, "//go:linkname") {
				out = append(out, finding{
					pos:  fset.Position(c.Pos()).String(),
					rule: "no-linkname",
					msg:  "//go:linkname is forbidden; copy the source instead, and never link into the runtime",
				})
			}
		}
	}

	ast.Inspect(f, func(n ast.Node) bool {
		sel, ok := n.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		ident, ok := sel.X.(*ast.Ident)
		if !ok || ident.Name != "reflect" {
			return true
		}
		switch sel.Sel.Name {
		case "SliceHeader", "StringHeader":
			out = append(out, finding{
				pos:  fset.Position(sel.Pos()).String(),
				rule: "no-reflect-headers",
				msg: "reflect." + sel.Sel.Name +
					" is not a supported way to reinterpret memory; use unsafe.String, unsafe.Slice or unsafe.SliceData inside internal/unsafeutil",
			})
		}
		return true
	})

	return out
}

// dirOf returns the directory portion of a slash-separated relative path.
func dirOf(rel string) string {
	before, _, ok := strings.CutLast(rel, "/")
	if !ok {
		return "."
	}
	return before
}

func unsafeAllowed(dir string) bool {
	for _, a := range allowedUnsafe {
		if dir == a || strings.HasPrefix(dir, a+"/") {
			return true
		}
		// Nested modules may have their own internal/unsafeutil.
		if strings.HasSuffix(dir, "/"+a) || strings.Contains(dir, "/"+a+"/") {
			return true
		}
	}
	return false
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "unsafecheck:", err)
	os.Exit(2)
}
