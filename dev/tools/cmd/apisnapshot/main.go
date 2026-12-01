// Command apisnapshot records the exported API of a package as a sorted list of
// declarations, so that an unintended change shows up as a diff rather than as
// a downstream compile failure.
//
// This is not a substitute for semantic versioning judgement; it is the thing
// that makes the judgement possible, by putting the change in front of the
// reviewer. Adding a method to an interface, renaming a field, changing a
// parameter type: all are invisible in a normal diff of a large change, and all
// break somebody.
//
// The snapshot deliberately excludes documentation. A comment change is not an
// API change, and including comments would bury the signature changes that
// matter under the ones that do not.
//
// Usage:
//
//	go run ./dev/tools/cmd/apisnapshot --update            # rewrite the snapshot
//	go run ./dev/tools/cmd/apisnapshot --check             # fail on any difference
//	go run ./dev/tools/cmd/apisnapshot --pkg ./codec ...   # snapshot another package
package main

import (
	"bytes"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

func main() {
	var (
		check  bool
		update bool
		pkgDir string
		out    string
	)
	flag.BoolVar(&check, "check", false, "fail if the snapshot is out of date")
	flag.BoolVar(&update, "update", false, "rewrite the snapshot")
	flag.StringVar(&pkgDir, "pkg", ".", "package directory to snapshot")
	flag.StringVar(&out, "out", filepath.Join("dev", "gates", "api.txt"), "snapshot file")
	flag.Parse()

	decls, err := snapshot(pkgDir)
	if err != nil {
		fatal(err)
	}

	var b strings.Builder
	b.WriteString("# Exported API of ")
	b.WriteString(pkgDir)
	b.WriteString(", recorded by dev/tools/cmd/apisnapshot.\n")
	b.WriteString("#\n")
	b.WriteString("# A diff here is an API change. Before v1 that is allowed and expected; the\n")
	b.WriteString("# point is that it is visible in review rather than discovered downstream.\n")
	b.WriteString("# Documentation is excluded on purpose: a comment change is not an API change.\n")
	b.WriteString("#\n")
	// Every snapshot file is one invocation with its own flags, so the line
	// names the target that runs all of them rather than one of the commands.
	b.WriteString("# Regenerate with: make api-update\n")
	for _, d := range decls {
		b.WriteString(d)
		b.WriteString("\n")
	}
	want := []byte(b.String())

	switch {
	case update:
		if werr := os.MkdirAll(filepath.Dir(out), 0o755); werr != nil {
			fatal(werr)
		}
		if werr := os.WriteFile(out, want, 0o644); werr != nil {
			fatal(werr)
		}
		fmt.Printf("apisnapshot: wrote %s (%d declarations)\n", out, len(decls))
	case check:
		got, rerr := os.ReadFile(out)
		if rerr != nil {
			fatal(fmt.Errorf("%s is missing; run 'go run ./dev/tools/cmd/apisnapshot --update'", out))
		}
		if !bytes.Equal(got, want) {
			fatal(fmt.Errorf("the exported API of %s has changed; review the difference, then run 'go run ./dev/tools/cmd/apisnapshot --update'", pkgDir))
		}
	default:
		os.Stdout.Write(want)
	}
}

// snapshot returns one line per exported declaration, sorted so that the file
// depends on what the package exports rather than on where it happens to be
// written.
func snapshot(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}

	fset := token.NewFileSet()
	var out []string
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, 0)
		if err != nil {
			return nil, err
		}
		for _, decl := range file.Decls {
			out = append(out, describe(fset, decl)...)
		}
	}
	sort.Strings(out)
	return dedupe(out), nil
}

func describe(fset *token.FileSet, decl ast.Decl) []string {
	switch d := decl.(type) {
	case *ast.FuncDecl:
		if !exported(d) {
			return nil
		}
		return []string{funcSignature(fset, d)}

	case *ast.GenDecl:
		var out []string
		for _, spec := range d.Specs {
			switch s := spec.(type) {
			case *ast.TypeSpec:
				if !s.Name.IsExported() {
					continue
				}
				// An alias is recorded as one. Printed like a defined type it
				// would hide a change between the two, and the change matters:
				// a defined type can carry methods and converts to its
				// underlying type only explicitly, and an alias is the type it
				// names in every respect.
				if s.Assign.IsValid() {
					out = append(out, "type "+s.Name.Name+typeParams(fset, s)+" = "+typeString(fset, s.Type))
					continue
				}
				// A struct or interface is described by its exported members
				// on their own lines. Printing the whole type here would put
				// unexported fields into the snapshot, which are not API and
				// whose churn would bury the changes that are.
				switch t := s.Type.(type) {
				case *ast.StructType:
					out = append(out, "type "+s.Name.Name+" struct"+typeParams(fset, s))
					out = append(out, structFields(fset, s.Name.Name, t)...)
				case *ast.InterfaceType:
					out = append(out, "type "+s.Name.Name+" interface"+typeParams(fset, s))
					out = append(out, interfaceMethods(fset, s.Name.Name, t)...)
				default:
					out = append(out, "type "+s.Name.Name+typeParams(fset, s)+" "+typeString(fset, s.Type))
				}
			case *ast.ValueSpec:
				for i, n := range s.Names {
					if !n.IsExported() {
						continue
					}
					kind := "var"
					if d.Tok == token.CONST {
						kind = "const"
					}
					line := kind + " " + n.Name
					switch {
					case s.Type != nil:
						line += " " + typeString(fset, s.Type)
					default:
						if d.Tok == token.CONST && i < len(s.Values) {
							line += " = " + typeString(fset, s.Values[i])
						}
					}
					out = append(out, line)
				}
			}
		}
		return out
	}
	return nil
}

// exported reports whether a declaration is reachable from outside the package.
//
// For a method that means both the method name and its receiver type must be
// exported: an exported method on an unexported type is not part of the API,
// however public its name looks, and including such methods would fill the
// snapshot with internal detail that nobody can depend on.
func exported(d *ast.FuncDecl) bool {
	if !d.Name.IsExported() {
		return false
	}
	if d.Recv == nil || len(d.Recv.List) == 0 {
		return true
	}
	return exportedTypeName(d.Recv.List[0].Type)
}

func exportedTypeName(expr ast.Expr) bool {
	switch t := expr.(type) {
	case *ast.StarExpr:
		return exportedTypeName(t.X)
	case *ast.Ident:
		return t.IsExported()
	case *ast.IndexExpr:
		return exportedTypeName(t.X)
	case *ast.IndexListExpr:
		return exportedTypeName(t.X)
	default:
		return false
	}
}

func funcSignature(fset *token.FileSet, d *ast.FuncDecl) string {
	var b strings.Builder
	b.WriteString("func ")
	if d.Recv != nil && len(d.Recv.List) > 0 {
		b.WriteString("(")
		b.WriteString(typeString(fset, d.Recv.List[0].Type))
		b.WriteString(") ")
	}
	b.WriteString(d.Name.Name)
	if d.Type.TypeParams != nil {
		b.WriteString(fieldList(fset, d.Type.TypeParams, "[", "]"))
	}
	b.WriteString(fieldList(fset, d.Type.Params, "(", ")"))
	if d.Type.Results != nil && len(d.Type.Results.List) > 0 {
		b.WriteString(" ")
		b.WriteString(fieldList(fset, d.Type.Results, "(", ")"))
	}
	return b.String()
}

// typeParams renders a type's parameter list, which is part of its API.
func typeParams(fset *token.FileSet, s *ast.TypeSpec) string {
	if s.TypeParams == nil {
		return ""
	}
	return fieldList(fset, s.TypeParams, "[", "]")
}

func structFields(fset *token.FileSet, typeName string, st *ast.StructType) []string {
	var out []string
	for _, f := range st.Fields.List {
		if len(f.Names) == 0 {
			out = append(out, "field "+typeName+"."+typeString(fset, f.Type)+" (embedded)")
			continue
		}
		for _, n := range f.Names {
			if n.IsExported() {
				out = append(out, "field "+typeName+"."+n.Name+" "+typeString(fset, f.Type))
			}
		}
	}
	return out
}

func interfaceMethods(fset *token.FileSet, typeName string, it *ast.InterfaceType) []string {
	var out []string
	for _, m := range it.Methods.List {
		if len(m.Names) == 0 {
			out = append(out, "method "+typeName+"."+typeString(fset, m.Type)+" (embedded)")
			continue
		}
		for _, n := range m.Names {
			if !n.IsExported() {
				continue
			}
			sig := typeString(fset, m.Type)
			out = append(out, "method "+typeName+"."+n.Name+strings.TrimPrefix(sig, "func"))
		}
	}
	return out
}

func fieldList(fset *token.FileSet, fl *ast.FieldList, open, close string) string {
	if fl == nil {
		return open + close
	}
	var parts []string
	for _, f := range fl.List {
		t := typeString(fset, f.Type)
		switch len(f.Names) {
		case 0:
			parts = append(parts, t)
		default:
			// Parameter names are not part of the API contract, but keeping
			// them makes the snapshot readable, and a rename is worth seeing.
			names := make([]string, len(f.Names))
			for i, n := range f.Names {
				names[i] = n.Name
			}
			parts = append(parts, strings.Join(names, ", ")+" "+t)
		}
	}
	return open + strings.Join(parts, ", ") + close
}

func typeString(fset *token.FileSet, expr ast.Expr) string {
	var buf bytes.Buffer
	if err := printer.Fprint(&buf, fset, expr); err != nil {
		return "?"
	}
	return strings.Join(strings.Fields(buf.String()), " ")
}

func dedupe(in []string) []string {
	out := in[:0]
	var prev string
	for i, s := range in {
		if i == 0 || s != prev {
			out = append(out, s)
		}
		prev = s
	}
	return out
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "apisnapshot:", err)
	os.Exit(1)
}
