package kvtest

import (
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"

	"github.com/iqhive/iqkvs/internal/sequtil"
	"github.com/iqhive/iqkvs/internal/stringutil"
)

// DocumentationHeading is one of the four things the driver report's fourteenth item
// requires a driver to document.
//
// The item is a sentence and a sentence cannot be checked, so each requirement
// is expressed as a heading the documentation carries. Accepting several
// spellings keeps the rule about the content rather than about one wording, and
// naming the accepted spellings means a driver author is told what to write
// rather than left to guess what the checker wants.
type DocumentationHeading struct {
	// What names the requirement, for the failure message.
	What string
	// Accepts are the lowercase phrases a heading may contain to satisfy it.
	Accepts []string
}

// DocumentationHeadings returns the four headings item 14 requires.
func DocumentationHeadings() []DocumentationHeading {
	return []DocumentationHeading{
		{
			What:    "the backend version window this driver is tested against",
			Accepts: []string{"version window", "backend versions", "supported versions"},
		},
		{
			What:    "the capabilities this driver does not support",
			Accepts: []string{"unsupported", "not supported", "what this driver refuses", "refusals"},
		},
		{
			What:    "the backend configuration the descriptor depends on",
			Accepts: []string{"backend configuration", "server configuration", "configuration the descriptor depends on"},
		},
		{
			What:    "the native escape hatch",
			Accepts: []string{"escape hatch", "native client", "reaching the client"},
		},
	}
}

// CheckDocumentation reads a package's documentation and reports what item 14
// asks for and cannot find.
//
// It parses Go source rather than markdown, which is why it is here and not in
// the documentation checker: that tool reads the documentation tree and knows
// nothing about a package comment. The complaints are returned rather than
// printed so that the same rule can fail a test in the driver's own package and
// fail a gate that walks every driver in the tree.
//
// The requirement is a heading and not a phrase anywhere in the comment. An
// earlier version accepted either, and it could not fail: a driver that had
// never heard of item 14 passed the unsupported-capabilities clause on the
// sentence "reverse enumeration is unsupported for the same reason", and
// renaming a section heading left the check satisfied by the words still in the
// paragraph under it. A rule satisfied by a word in passing is not a rule, and
// a heading is also what a reader looking for one of these four facts scans
// for, so it is what is asked for.
func CheckDocumentation(path string) ([]string, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, nil, parser.ParseComments)
	if err != nil {
		return nil, fmt.Errorf("parsing %s: %w", path, err)
	}
	if file.Doc == nil {
		return []string{"the file carries no package documentation at all"}, nil
	}

	headings := documentationHeadings(file.Doc.Text())

	var complaints []string
	for _, want := range DocumentationHeadings() {
		if matchesAny(headings, want.Accepts) {
			continue
		}
		complaints = append(complaints, "the package documentation has no heading stating "+want.What+
			"; a heading containing one of "+strings.Join(want.Accepts, ", ")+" would")
	}
	return complaints, nil
}

// documentationHeadings returns the headings of a package comment, lowercased.
func documentationHeadings(text string) []string {
	var out []string

	advance, finish := sequtil.Pull(stringutil.
		SplitSeq(text, "\n"))
	defer finish()
	for {
		line, available := advance()
		if !available {
			break
		}

		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "#") {
			out = append(out, strings.ToLower(strings.TrimSpace(strings.TrimLeft(trimmed, "# "))))
		}

	}
	finish()

	return out
}

// matchesAny reports whether any candidate contains any of the phrases.
func matchesAny(candidates, phrases []string) bool {
	for _, candidate := range candidates {
		for _, phrase := range phrases {
			if strings.Contains(candidate, phrase) {
				return true
			}
		}
	}
	return false
}

// FuzzTargetsIn returns the names of the fuzz targets a package declares.
//
// Item 12 is about what a driver fuzzes, and what a driver fuzzes is visible in
// its test files and nowhere else: a target is a function, not a registration,
// so nothing at run time can enumerate them.
func FuzzTargetsIn(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("reading %s: %w", dir, err)
	}

	fset := token.NewFileSet()
	var targets []string
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, parser.SkipObjectResolution)
		if err != nil {
			return nil, fmt.Errorf("parsing %s: %w", name, err)
		}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv != nil || !strings.HasPrefix(fn.Name.Name, "Fuzz") {
				continue
			}
			if fuzzTargetSignature(fn) {
				targets = append(targets, fn.Name.Name)
			}
		}
	}
	return targets, nil
}

// fuzzTargetSignature reports whether a function is a fuzz target rather than a
// helper whose name happens to begin with Fuzz.
func fuzzTargetSignature(fn *ast.FuncDecl) bool {
	if fn.Type.Params == nil || len(fn.Type.Params.List) != 1 {
		return false
	}
	star, ok := fn.Type.Params.List[0].Type.(*ast.StarExpr)
	if !ok {
		return false
	}
	selector, ok := star.X.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	pkg, ok := selector.X.(*ast.Ident)
	return ok && pkg.Name == "testing" && selector.Sel.Name == "F"
}

// DeclaresConnectionString reports whether a package publishes a connection
// string grammar, and therefore owes item 12 a target that fuzzes one.
//
// The obligation follows from the fact rather than from a list: a package with
// a generated grammar has a connection string a caller can get wrong, and a
// package without one has nothing of the sort to fuzz. Looking for the
// generated accessor rather than for a file name means a hand-written grammar
// counts too.
func DeclaresConnectionString(dir string) (bool, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false, fmt.Errorf("reading %s: %w", dir, err)
	}
	fset := token.NewFileSet()
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, parser.SkipObjectResolution)
		if err != nil {
			return false, fmt.Errorf("parsing %s: %w", name, err)
		}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if ok && fn.Recv == nil && fn.Name.Name == "DSNGrammar" {
				return true, nil
			}
			if ok && fn.Recv != nil && fn.Name.Name == "ApplyDSN" {
				return true, nil
			}
		}
	}
	return false, nil
}

// InOwnModule reports whether a driver ships in a module of its own rather
// than inside the root module.
//
// A caller has to ask this before running [CheckModule], because everything
// item 13 asks for is about a separate module: a workspace entry, a manifest
// entry and an allowlist beside it. A driver inside the root module owes none
// of the three, so CheckModule returns no complaints about it however the tree
// is arranged, and a caller that could not tell that apart from a driver that
// paid all three would report a pass for a check that decided nothing.
func InOwnModule(dir string) (bool, error) {
	m, err := moduleLayout(dir)
	if err != nil {
		return false, err
	}
	return m.dir != m.rootDir, nil
}

// module is where a directory sits in the workspace.
type module struct {
	// dir is the directory holding the go.mod above the directory asked about.
	dir string
	// path is the module path that go.mod declares.
	path string
	// requires is whether that module requires anything, which is what makes
	// an allowlist owed.
	requires bool
	// rootDir is the directory holding go.work, which is the root module's.
	rootDir string
}

// moduleLayout finds the module a directory belongs to and the workspace above
// it. Both questions are answered together because every caller of either
// needs both, and two walks could disagree.
func moduleLayout(dir string) (module, error) {
	absolute, err := filepath.Abs(dir)
	if err != nil {
		return module{}, err
	}
	moduleDir, modulePath, requires, err := enclosingModule(absolute)
	if err != nil {
		return module{}, err
	}
	rootDir, err := workspaceRoot(moduleDir)
	if err != nil {
		return module{}, err
	}
	return module{dir: moduleDir, path: modulePath, requires: requires, rootDir: rootDir}, nil
}

// CheckModule reports what a driver's module owes the workspace and has not
// paid.
//
// A driver that ships inside the root module owes nothing here: the root module
// is in the workspace by definition and has no allowlist because it has no
// dependencies. A driver in a module of its own owes an entry in the workspace,
// an entry in the compatibility manifest so that a consumer knows which root
// version it was tested against, and an allowlist beside it if it requires
// anything at all. The empty result in the first case is not a pass, and
// [InOwnModule] is how a caller tells the two apart.
func CheckModule(dir string) ([]string, error) {
	m, err := moduleLayout(dir)
	if err != nil {
		return nil, err
	}
	moduleDir, modulePath, requires, rootDir := m.dir, m.path, m.requires, m.rootDir
	if moduleDir == rootDir {
		return nil, nil
	}

	relative, err := filepath.Rel(rootDir, moduleDir)
	if err != nil {
		return nil, err
	}
	relative = filepath.ToSlash(relative)

	var complaints []string
	//nolint:gosec // the path is the workspace file this walk just found
	work, err := os.ReadFile(filepath.Join(rootDir, "go.work"))
	if err != nil {
		return nil, fmt.Errorf("reading the workspace: %w", err)
	}
	if !workspaceUses(string(work), relative) {
		complaints = append(complaints, "the module "+modulePath+" is not in go.work, so a workspace build does not see it")
	}

	//nolint:gosec // the path is the manifest beside the workspace file
	manifest, err := os.ReadFile(filepath.Join(rootDir, "compatibility.json"))
	if err != nil {
		return nil, fmt.Errorf("reading the compatibility manifest: %w", err)
	}
	var compatibility struct {
		Modules map[string]struct {
			Path string `json:"path"`
		} `json:"modules"`
	}
	if err := json.Unmarshal(manifest, &compatibility); err != nil {
		return nil, fmt.Errorf("reading the compatibility manifest: %w", err)
	}
	found := false
	for _, entry := range compatibility.Modules {
		if entry.Path == modulePath {
			found = true
			break
		}
	}
	if !found {
		complaints = append(complaints,
			"the module "+modulePath+" is not in compatibility.json, so nothing says which root version it was tested against")
	}

	if requires {
		if _, err := os.Stat(filepath.Join(moduleDir, "deps.allow")); err != nil {
			complaints = append(complaints,
				"the module "+modulePath+" requires other modules and has no deps.allow beside it")
		}
	}
	return complaints, nil
}

// enclosingModule finds the module a directory belongs to, and whether that
// module requires anything.
func enclosingModule(dir string) (moduleDir, modulePath string, requires bool, err error) {
	for current := dir; ; current = filepath.Dir(current) {
		//nolint:gosec // the path is a go.mod above the directory the caller named
		data, readErr := os.ReadFile(filepath.Join(current, "go.mod"))
		if readErr == nil {
			path, requires := readModule(string(data))
			return current, path, requires, nil
		}
		parent := filepath.Dir(current)
		if parent == current {
			return "", "", false, fmt.Errorf("no go.mod above %s", dir)
		}
	}
}

// readModule returns a module's path and whether it requires anything.
func readModule(text string) (path string, requires bool) {

	advance2, finish2 := sequtil.Pull(stringutil.
		SplitSeq(text, "\n"))
	defer finish2()
	for {
		line, available2 := advance2()
		if !available2 {
			break
		}

		trimmed := strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(trimmed, "module "):
			path = strings.TrimSpace(strings.TrimPrefix(trimmed, "module "))
		case strings.HasPrefix(trimmed, "require "):
			requires = true
		}

	}
	finish2()

	return path, requires
}

// workspaceRoot walks up from a module until it finds the workspace file.
func workspaceRoot(dir string) (string, error) {
	for current := dir; ; current = filepath.Dir(current) {
		if _, err := os.Stat(filepath.Join(current, "go.work")); err == nil {
			return current, nil
		}
		parent := filepath.Dir(current)
		if parent == current {
			return "", fmt.Errorf("no go.work above %s", dir)
		}
	}
}

// workspaceUses reports whether a workspace file uses a directory.
func workspaceUses(work, relative string) bool {

	advance3, finish3 := sequtil.Pull(stringutil.
		SplitSeq(work, "\n"))
	defer finish3()
	for {
		line, available3 := advance3()
		if !available3 {
			break
		}

		trimmed := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(line), "use"))
		trimmed = strings.Trim(trimmed, "()\t ")
		if trimmed == "./"+relative || trimmed == relative {
			return true
		}

	}
	finish3()

	return false
}
