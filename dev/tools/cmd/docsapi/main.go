// Command docsapi checks that the Go examples in the documentation name
// identifiers this repository actually exports.
//
// readmecheck already holds a fenced block to a file that compiles, but only
// when the block carries a snippet marker, and most of the prose examples do
// not: a driver page shows a call with the fields that matter and leaves out
// the error handling around it, which is right for a reader and is not a
// program. Nothing then checked them, and docs/drivers/etcd.md published
// iqkvs.Open for a while, which is a function the root package has never had.
// The reader who copies it is the person that costs.
//
// The check is deliberately narrow. For each fenced Go block it reads the
// import lines the page itself shows, maps each alias to an import path, and
// for every qualified identifier whose package is one of this repository's own
// asks whether that package exports the name. A qualifier it cannot resolve to
// a package here, which is every standard library and third-party one, is left
// alone: this is a check on what this repository promises, not a type-checker.
//
// Usage:
//
//	go run ./dev/tools/cmd/docsapi [root]
package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

const modulePath = "github.com/iqhive/iqkvs"

var scanned = []string{"README.md", "CONTRIBUTING.md", "docs"}

// seeded aliases are the packages a page may use without showing the import,
// because a reader knows them and no third-party import in this documentation
// is spelt the same. A page that does show an import for one of these names
// overrides the seed, so a page is never held to a package it did not mean.
var seeded = map[string]string{
	"iqkvs":     modulePath,
	"dsn":       modulePath + "/dsn",
	"kvtest":    modulePath + "/kvtest",
	"memory":    modulePath + "/memory",
	"namespace": modulePath + "/namespace",
	"codec":     modulePath + "/codec",
	"emulate":   modulePath + "/emulate",
}

var (
	fenceRe = regexp.MustCompile("^\\s*```\\s*(\\w*)\\s*$")
	// An import line in either form: a lone path, or an alias and a path.
	importRe = regexp.MustCompile(`^\s*(?:import\s+)?([A-Za-z_][A-Za-z0-9_]*\s+|_\s+|\.\s+)?"([^"]+)"\s*$`)
	// A package-qualified exported identifier. The qualifier is lower case
	// because that is what a package name is; requiring it keeps method
	// calls on an exported receiver out.
	qualRe = regexp.MustCompile(`\b([a-z][a-z0-9_]*)\.([A-Z][A-Za-z0-9_]*)\b`)
	// Text that is not code even inside a Go block: a comment, a string.
	commentRe = regexp.MustCompile(`//.*$`)
)

type problem struct {
	file string
	line int
	text string
}

func main() {
	root := "."
	if len(os.Args) > 1 && !strings.HasPrefix(os.Args[1], "-") {
		root = os.Args[1]
	}

	files, err := collect(root)
	if err != nil {
		fatal(err)
	}

	exports := newIndex(root)

	var found []problem
	for _, f := range files {
		ps, cerr := check(f, root, exports)
		if cerr != nil {
			fatal(cerr)
		}
		found = append(found, ps...)
	}

	if len(found) == 0 {
		return
	}
	for _, p := range found {
		fmt.Fprintf(os.Stderr, "%s:%d: %s\n", p.file, p.line, p.text)
	}
	fmt.Fprintf(os.Stderr, `
docsapi: %d example(s) name something this repository does not export.

A fenced Go block in the documentation is what a reader copies. Every
qualified identifier in one whose package is in this repository must be a
name that package exports.
`, len(found))
	os.Exit(1)
}

func collect(root string) ([]string, error) {
	var out []string
	for _, entry := range scanned {
		p := filepath.Join(root, entry)
		info, err := os.Stat(p)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, err
		}
		if !info.IsDir() {
			out = append(out, p)
			continue
		}
		werr := filepath.WalkDir(p, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !d.IsDir() && strings.HasSuffix(path, ".md") {
				out = append(out, path)
			}
			return nil
		})
		if werr != nil {
			return nil, werr
		}
	}
	return out, nil
}

// index answers, for an import path inside this repository, whether a package
// exports a name. A path it cannot find on disk is reported as such, because a
// page citing an import path that does not exist is the same defect as one
// citing a function that does not.
type index struct {
	root  string
	cache map[string]map[string]bool
}

func newIndex(root string) *index {
	return &index{root: root, cache: map[string]map[string]bool{}}
}

// exported returns the package's exported top-level names, and false if the
// import path names no directory in this repository.
func (ix *index) exported(path string) (map[string]bool, bool) {
	if names, ok := ix.cache[path]; ok {
		return names, names != nil
	}
	rel := strings.TrimPrefix(strings.TrimPrefix(path, modulePath), "/")
	dir := filepath.Join(ix.root, filepath.FromSlash(rel))
	entries, err := os.ReadDir(dir)
	if err != nil {
		ix.cache[path] = nil
		return nil, false
	}

	names := map[string]bool{}
	isPackage := false
	fset := token.NewFileSet()
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		// Every file is read whatever its build tags say, because the
		// question is whether the name exists at all and a name behind
		// a tag still does.
		f, perr := parser.ParseFile(fset, filepath.Join(dir, name), nil, parser.SkipObjectResolution)
		if perr != nil {
			continue
		}
		isPackage = true
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if d.Recv == nil && d.Name.IsExported() {
					names[d.Name.Name] = true
				}
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					switch s := spec.(type) {
					case *ast.TypeSpec:
						if s.Name.IsExported() {
							names[s.Name.Name] = true
						}
					case *ast.ValueSpec:
						for _, n := range s.Names {
							if n.IsExported() {
								names[n.Name] = true
							}
						}
					}
				}
			}
		}
	}
	if !isPackage {
		// A directory with no Go file of its own is not a package,
		// and treating it as an empty one would report every name in
		// it as missing. A package that exports nothing is a package
		// all the same: dev/bench/drivers/etcd holds only benchmarks
		// and exports no name at all, and it is a real import path.
		ix.cache[path] = nil
		return nil, false
	}
	ix.cache[path] = names
	return names, true
}

func check(file, root string, ix *index) ([]problem, error) {
	b, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	rel, rerr := filepath.Rel(root, file)
	if rerr != nil {
		rel = file
	}

	// aliases carry across the blocks of one page, because a page that
	// shows its import once and then three examples is read that way.
	aliases := map[string]string{}
	maps.Copy(aliases, seeded)

	var found []problem
	inGo, inFence := false, false
	for i, line := range strings.Split(string(b), "\n") {
		if m := fenceRe.FindStringSubmatch(line); m != nil {
			switch {
			case inFence:
				inFence, inGo = false, false
			default:
				inFence = true
				inGo = m[1] == "go"
			}
			continue
		}
		if !inGo {
			continue
		}

		if m := importRe.FindStringSubmatch(line); m != nil {
			alias, path := strings.TrimSpace(m[1]), m[2]
			if alias == "" {
				alias = path[strings.LastIndex(path, "/")+1:]
			}
			if alias != "_" && alias != "." {
				aliases[alias] = path
			}
			if strings.HasPrefix(path, modulePath) {
				if _, ok := ix.exported(path); !ok {
					found = append(found, problem{
						rel, i + 1,
						fmt.Sprintf("import %q names no package in this repository", path),
					})
				}
			}
			continue
		}

		code := commentRe.ReplaceAllString(line, "")
		for _, m := range qualRe.FindAllStringSubmatch(code, -1) {
			pkg, name := m[1], m[2]
			path, known := aliases[pkg]
			if !known || !strings.HasPrefix(path, modulePath) {
				continue
			}
			names, ok := ix.exported(path)
			if !ok {
				continue
			}
			if !names[name] {
				found = append(found, problem{
					rel, i + 1,
					fmt.Sprintf("%s.%s: package %s exports no %s", pkg, name, path, name),
				})
			}
		}
	}
	return found, nil
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "docsapi:", err)
	os.Exit(1)
}
