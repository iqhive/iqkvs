package kvtest

import (
	"cmp"
	"errors"
	"fmt"
	"go/ast"
	"go/build/constraint"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"github.com/iqhive/iqkvs"
)

// WrapperConstructor is an exported function that builds a store over a store
// its caller hands it, found by reading the repository rather than by being
// listed.
type WrapperConstructor struct {
	// Name is the declaring package's import path and the function's name,
	// joined by a dot. It is the spelling the runtime gives the function, so a
	// table that holds the function itself can compare the two without anybody
	// typing a name that could be misspelt.
	Name string

	// Position is the declaration's file and line, relative to the repository
	// root, so that a failure says where to look.
	Position string

	// Why says which of the two shapes of first result made the function a
	// wrapper, because the second is a decision this rule takes and a reader
	// of a failure should be able to see which rule fired.
	Why string
}

// String returns the constructor's name and where it is declared.
func (c WrapperConstructor) String() string { return c.Name + " (" + c.Position + ")" }

// WrapperConstructors returns every wrapper constructor in the repository that
// holds dir, sorted by name.
//
// A wrapper that forwards a descriptor claiming a capability it has no method
// for is the defect this exists to catch, and the check that finds it,
// [iqkvs.CheckDescriptorConsistency], only finds it in a store somebody runs
// it over. A table of wrappers does not notice the wrapper nobody added to it,
// so this reads the source instead and reports every function that looks like
// one, for a table to be compared against.
//
// A wrapper constructor here is an exported function, not a method, whose first
// parameter is the store it wraps, an [iqkvs.Store] or [iqkvs.ManagedStore], or
// the list of stores a composite wraps, as a slice or a variadic parameter of
// either; and whose first result has a Descriptor method. The first parameter
// is what narrows the rule to wrappers: every driver constructor in the tree
// takes a context first and none takes a store, so a rule resting on the
// result alone would report every driver. The first result rather than the
// only one, because [iqkvs.DefaultTTL] returns a store and an error and a rule
// written over a single result would not see it. A managed store counts as a
// store because it is one, and a wrapper that asks for the narrower interface
// is still a wrapper.
//
// Whether the first result has a Descriptor method is decided by reading the
// methods declared on its named type in the package that declares it,
// following an import path to its directory inside this repository, along with
// the methods an interface declares or embeds and the methods a struct's
// embedded fields promote. A type declared outside the repository cannot be
// read and is never reported.
//
// A function whose first result is the store interface itself is reported too,
// which the rule as first stated would not do, because the interface has no
// Descriptor method. [TypedBytes] is one. Inspect asks the value a store
// interface holds for its descriptor, so the static type saying nothing about
// one is not evidence that the store has none; and a constructor could
// otherwise leave this rule by changing its result from a concrete type to
// the interface, which is an ordinary refactoring nobody would think of as
// leaving a gate. The same holds for an interface declared elsewhere that
// embeds the store interface. Whatever a function that takes a store and
// returns a store is, running the table over it costs one row.
//
// Test files are skipped, since nothing outside a package can call what they
// declare, and so are testdata directories and the directories the go tool
// ignores. A command's package is skipped because nothing can import it, so no
// table could hold a row for a function declared there. Nested modules and the
// development module are read like any other directory, and that is the reason
// this reads files rather than importing packages: a wrapper in a module
// nothing requires yet is still found, which is the case that matters, because
// that is the module whose author has not yet thought about the gate.
//
// The findings are returned rather than printed, so that a test can fail on
// them and say which table is missing which row.
func WrapperConstructors(dir string) ([]WrapperConstructor, error) {
	absolute, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	root, err := workspaceRoot(absolute)
	if err != nil {
		return nil, err
	}

	s := &wrapperScan{
		root:      root,
		fset:      token.NewFileSet(),
		modules:   map[string]string{},
		packages:  map[string]*sourcePackage{},
		storePath: reflect.TypeFor[iqkvs.Store]().PkgPath(),
	}
	dirs, err := s.survey()
	if err != nil {
		return nil, err
	}

	var found []WrapperConstructor
	for _, d := range dirs {
		pkg, err := s.load(d)
		if err != nil {
			return nil, err
		}
		if pkg == nil || pkg.name == "main" {
			continue
		}
		for _, fn := range pkg.funcs {
			why, ok := s.wrapperShape(fn)
			if !ok {
				continue
			}
			found = append(found, WrapperConstructor{
				Name:     pkg.path + "." + fn.decl.Name.Name,
				Position: fn.position,
				Why:      why,
			})
		}
	}
	slices.SortFunc(found, func(a, b WrapperConstructor) int {
		return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.Position, b.Position))
	})
	return found, nil
}

// wrapperScan is one reading of a repository.
type wrapperScan struct {
	root string
	fset *token.FileSet
	// modules maps a module's directory to the path its go.mod declares, so
	// that an import path can be followed to a directory and a directory can
	// be given its import path.
	modules map[string]string
	// packages caches every directory read so far, by absolute path, with a
	// nil entry for one that holds no Go source.
	packages map[string]*sourcePackage
	// storePath is the import path of the package that declares the portable
	// store interface, taken from the type rather than written out so that the
	// rule follows the interface wherever it is.
	storePath string
}

// sourcePackage is what the rule needs to know about one directory's package.
type sourcePackage struct {
	name string
	path string
	// types holds every type the package declares, by name.
	types map[string]sourceType
	// methods holds the names of the methods declared on each type, by the
	// type's name, whatever the receiver's pointer-ness.
	methods map[string]map[string]bool
	funcs   []sourceFunc
}

// sourceType is a type declaration and the file whose imports its names are
// resolved against.
type sourceType struct {
	spec *ast.TypeSpec
	file *sourceFile
}

// sourceFunc is an exported function declaration outside a test file.
type sourceFunc struct {
	decl     *ast.FuncDecl
	file     *sourceFile
	position string
}

// sourceFile is one parsed file, whose imports the names in it are resolved
// against, and the package it belongs to.
type sourceFile struct {
	pkg *sourcePackage
	ast *ast.File
}

// typeRef names a type by the package that declares it. pkg is nil for a
// package outside the repository, which cannot be read.
type typeRef struct {
	pkg  *sourcePackage
	path string
	name string
}

// survey walks the repository once, recording every module and returning every
// directory that might hold a package. Modules are recorded before anything is
// resolved, because an import can name a module the walk has not reached yet.
func (s *wrapperScan) survey() ([]string, error) {
	var dirs []string
	err := filepath.WalkDir(s.root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			name := entry.Name()
			if path != s.root && (name == "testdata" || name == "vendor" ||
				strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_")) {
				return filepath.SkipDir
			}
			dirs = append(dirs, path)
			return nil
		}
		if entry.Name() == "go.mod" {
			//nolint:gosec // the path is a go.mod this walk of the repository found
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			modulePath, _ := readModule(string(data))
			if modulePath != "" {
				s.modules[filepath.Dir(path)] = modulePath
			}
		}
		return nil
	})
	return dirs, err
}

// importPathOf returns the import path of a directory, from the nearest module
// above it inside the repository.
func (s *wrapperScan) importPathOf(dir string) (string, bool) {
	for current := dir; ; current = filepath.Dir(current) {
		if modulePath, ok := s.modules[current]; ok {
			rel, err := filepath.Rel(current, dir)
			if err != nil {
				return "", false
			}
			if rel == "." {
				return modulePath, true
			}
			return modulePath + "/" + filepath.ToSlash(rel), true
		}
		if current == s.root || filepath.Dir(current) == current {
			return "", false
		}
	}
}

// dirOf follows an import path to its directory, through the module whose path
// is the longest prefix of it, so that a nested module is found in its own
// directory rather than as a subdirectory of the module around it.
func (s *wrapperScan) dirOf(importPath string) (string, bool) {
	best, bestDir := "", ""
	for dir, modulePath := range s.modules {
		if importPath != modulePath && !strings.HasPrefix(importPath, modulePath+"/") {
			continue
		}
		if len(modulePath) > len(best) {
			best, bestDir = modulePath, dir
		}
	}
	if best == "" {
		return "", false
	}
	return filepath.Join(bestDir, filepath.FromSlash(strings.TrimPrefix(importPath, best))), true
}

// load reads the package in a directory, once.
func (s *wrapperScan) load(dir string) (*sourcePackage, error) {
	if pkg, ok := s.packages[dir]; ok {
		return pkg, nil
	}
	pkg, err := s.read(dir)
	if err != nil {
		return nil, err
	}
	s.packages[dir] = pkg
	return pkg, nil
}

// read parses the package in a directory. It returns nil for a directory that
// holds no Go source outside its tests, or that is not inside a module.
func (s *wrapperScan) read(dir string) (*sourcePackage, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("reading %s: %w", dir, err)
	}
	importPath, ok := s.importPathOf(dir)
	if !ok {
		return nil, nil
	}

	var files []*ast.File
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		path := filepath.Join(dir, name)
		parsed, err := parser.ParseFile(s.fset, path, nil, parser.SkipObjectResolution|parser.ParseComments)
		if err != nil {
			return nil, fmt.Errorf("parsing %s: %w", path, err)
		}
		if excludedFromEveryBuild(parsed) {
			// A file the build never compiles cannot hold a constructor a table
			// can call, and reporting one would leave the gate red with the only
			// remedy being to delete the file. The generator convention, a file
			// carrying the ignore constraint, is the case this is about.
			continue
		}
		files = append(files, parsed)
	}

	// A directory may hold a generator excluded from the build, which is a
	// command beside the package rather than part of it, so the package is
	// the one clause that is not main when there is one. Reading the last
	// file's clause instead would skip the whole package whenever a generator
	// sorted after it.
	pkg := &sourcePackage{
		path:    importPath,
		types:   map[string]sourceType{},
		methods: map[string]map[string]bool{},
	}
	for _, f := range files {
		if pkg.name == "" || pkg.name == "main" {
			pkg.name = f.Name.Name
		}
	}
	if pkg.name == "" {
		return nil, nil
	}
	for _, f := range files {
		if f.Name.Name == pkg.name {
			s.index(pkg, &sourceFile{pkg: pkg, ast: f})
		}
	}
	return pkg, nil
}

// index records a file's types, methods and exported functions.
func (s *wrapperScan) index(pkg *sourcePackage, file *sourceFile) {
	for _, decl := range file.ast.Decls {
		switch d := decl.(type) {
		case *ast.GenDecl:
			if d.Tok != token.TYPE {
				continue
			}
			for _, spec := range d.Specs {
				if ts, ok := spec.(*ast.TypeSpec); ok {
					pkg.types[ts.Name.Name] = sourceType{spec: ts, file: file}
				}
			}
		case *ast.FuncDecl:
			if d.Recv != nil {
				if receiver := receiverName(d.Recv); receiver != "" {
					if pkg.methods[receiver] == nil {
						pkg.methods[receiver] = map[string]bool{}
					}
					pkg.methods[receiver][d.Name.Name] = true
				}
				continue
			}
			if !d.Name.IsExported() {
				continue
			}
			position := s.fset.Position(d.Pos())
			rel, err := filepath.Rel(s.root, position.Filename)
			if err != nil {
				rel = position.Filename
			}
			pkg.funcs = append(pkg.funcs, sourceFunc{
				decl:     d,
				file:     file,
				position: filepath.ToSlash(rel) + ":" + strconv.Itoa(position.Line),
			})
		}
	}
}

// receiverName returns the name of the type a method is declared on, whether
// the receiver is a pointer and whether the type is generic.
func receiverName(recv *ast.FieldList) string {
	if len(recv.List) == 0 {
		return ""
	}
	expr := recv.List[0].Type
	for {
		switch t := expr.(type) {
		case *ast.StarExpr:
			expr = t.X
		case *ast.ParenExpr:
			expr = t.X
		case *ast.IndexExpr:
			expr = t.X
		case *ast.IndexListExpr:
			expr = t.X
		case *ast.Ident:
			return t.Name
		default:
			return ""
		}
	}
}

// wrapperShape reports whether a function is a wrapper constructor, and which
// shape of first result made it one.
func (s *wrapperScan) wrapperShape(fn sourceFunc) (string, bool) {
	typ := fn.decl.Type
	if typ.Params == nil || len(typ.Params.List) == 0 || typ.Results == nil || len(typ.Results.List) == 0 {
		return "", false
	}
	typeParams := map[string]ast.Expr{}
	if typ.TypeParams != nil {
		for _, field := range typ.TypeParams.List {
			for _, name := range field.Names {
				typeParams[name.Name] = field.Type
			}
		}
	}

	if !s.isStoreParameter(typ.Params.List[0].Type, fn.file, typeParams) {
		return "", false
	}
	result, ok := s.resolve(typ.Results.List[0].Type, fn.file, typeParams)
	if !ok {
		return "", false
	}
	if s.hasMethod(result, "Descriptor", map[string]bool{}) {
		return "its first result has a Descriptor method", true
	}
	if s.embedsStore(result, map[string]bool{}) {
		return "its first result is the store interface, and Inspect asks the value it holds for a descriptor", true
	}
	return "", false
}

// isStoreParameter reports whether a parameter's type is the portable store,
// or a list of them.
func (s *wrapperScan) isStoreParameter(expr ast.Expr, file *sourceFile, typeParams map[string]ast.Expr) bool {
	// A composite takes its members as a list, so a slice, an array of a fixed
	// size and a map's value are all "the stores this wraps". A variadic is the
	// same list spelled another way.
	switch t := expr.(type) {
	case *ast.Ellipsis:
		expr = t.Elt
	case *ast.ArrayType:
		expr = t.Elt
	case *ast.MapType:
		expr = t.Value
	}

	// A type parameter stands for its constraint, and the constraint may be
	// written in place rather than named.
	if ident, ok := expr.(*ast.Ident); ok {
		if constraint, isParam := typeParams[ident.Name]; isParam {
			expr = constraint
		}
	}
	if literal, ok := expr.(*ast.InterfaceType); ok {
		return s.interfaceEmbedsStore(literal, file)
	}

	ref, ok := s.resolve(expr, file, typeParams)
	if !ok {
		return false
	}
	// Anything that is the store, or is built out of it: an interface embedding
	// it, which a wrapper needing a Watcher or a Transactor underneath asks
	// for, or a type defined from it. The result side has always read the
	// parameter side this way, and its own argument, that a wrapper asking for
	// the narrower interface is still a wrapper, is the argument for reading
	// the parameter the same way. A constructor could otherwise leave this scan
	// by narrowing what it accepts, which is an ordinary refactoring rather
	// than a decision to escape a gate.
	return s.embedsStore(ref, map[string]bool{})
}

// interfaceEmbedsStore reports whether an interface written in place embeds the
// store, directly or through another interface.
func (s *wrapperScan) interfaceEmbedsStore(literal *ast.InterfaceType, file *sourceFile) bool {
	for _, field := range literal.Methods.List {
		if len(field.Names) > 0 {
			continue
		}
		if ref, ok := s.resolve(field.Type, file, nil); ok && s.embedsStore(ref, map[string]bool{}) {
			return true
		}
	}
	return false
}

// isPortableStore reports whether a type is the store interface, or the
// managed store, which is one.
func (s *wrapperScan) isPortableStore(ref typeRef) bool {
	return ref.path == s.storePath && (ref.name == "Store" || ref.name == "ManagedStore")
}

// excludedFromEveryBuild reports whether a file's build constraint keeps it out
// of every build this repository makes.
//
// Only the ignore convention is decided, and deliberately: a constraint naming
// a platform, a tag or a Go version excludes the file from some builds and not
// from others, and a wrapper compiled on one platform is still a wrapper. The
// ignore tag is the one nothing defines, which is why it is the convention for
// a generator that lives beside the package it writes.
func excludedFromEveryBuild(file *ast.File) bool {
	for _, group := range file.Comments {
		for _, comment := range group.List {
			text, ok := strings.CutPrefix(comment.Text, "//go:build ")
			if !ok {
				continue
			}
			expr, err := constraint.Parse("//go:build " + text)
			if err != nil {
				continue
			}
			if !expr.Eval(func(tag string) bool { return tag != "ignore" }) {
				return true
			}
		}
	}
	return false
}

// resolve names the type an expression refers to, following aliases, reading
// through pointers and instantiations, and taking a type parameter's
// constraint in place of the parameter.
func (s *wrapperScan) resolve(expr ast.Expr, file *sourceFile, typeParams map[string]ast.Expr) (typeRef, bool) {
	// Bounded, because an alias of an alias is legal and a chain long enough
	// to exhaust this is not something any package here would write.
	for range 16 {
		switch t := expr.(type) {
		case *ast.StarExpr:
			expr = t.X
		case *ast.ParenExpr:
			expr = t.X
		case *ast.IndexExpr:
			expr = t.X
		case *ast.IndexListExpr:
			expr = t.X
		case *ast.Ident:
			if constraint, ok := typeParams[t.Name]; ok {
				expr, typeParams = constraint, nil
				continue
			}
			declared, ok := file.pkg.types[t.Name]
			if !ok {
				return typeRef{}, false
			}
			if !declared.spec.Assign.IsValid() {
				return typeRef{pkg: file.pkg, path: file.pkg.path, name: t.Name}, true
			}
			expr, file, typeParams = declared.spec.Type, declared.file, nil
		case *ast.SelectorExpr:
			x, ok := t.X.(*ast.Ident)
			if !ok {
				return typeRef{}, false
			}
			importPath, ok := s.importPath(file, x.Name)
			if !ok {
				return typeRef{}, false
			}
			ref := typeRef{path: importPath, name: t.Sel.Name}
			if dir, ok := s.dirOf(importPath); ok {
				pkg, err := s.load(dir)
				if err != nil || pkg == nil {
					return ref, true
				}
				ref.pkg = pkg
			}
			declared, ok := ref.pkg.lookup(ref.name)
			if !ok || !declared.spec.Assign.IsValid() {
				return ref, true
			}
			expr, file, typeParams = declared.spec.Type, declared.file, nil
		default:
			return typeRef{}, false
		}
	}
	return typeRef{}, false
}

// lookup finds a type a package declares. A package outside the repository
// declares nothing this rule can read.
func (p *sourcePackage) lookup(name string) (sourceType, bool) {
	if p == nil {
		return sourceType{}, false
	}
	declared, ok := p.types[name]
	return declared, ok
}

// importPath returns the path a file imports under a name. An import that
// renames its package says so; one that does not is matched by reading the
// imported package's own clause, which is the only reliable source of its name,
// and an import outside the repository whose name cannot be read is never
// matched, because nothing it declares could be followed anyway.
func (s *wrapperScan) importPath(file *sourceFile, name string) (string, bool) {
	for _, spec := range file.ast.Imports {
		importPath, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			continue
		}
		if spec.Name != nil {
			if spec.Name.Name == name {
				return importPath, true
			}
			continue
		}
		dir, ok := s.dirOf(importPath)
		if !ok {
			continue
		}
		pkg, err := s.load(dir)
		if err == nil && pkg != nil && pkg.name == name {
			return importPath, true
		}
	}
	return "", false
}

// hasMethod reports whether a type's method set includes a method: declared on
// it, declared or embedded by it as an interface, or promoted from a field it
// embeds as a struct.
func (s *wrapperScan) hasMethod(ref typeRef, method string, seen map[string]bool) bool {
	key := ref.path + "." + ref.name
	if ref.pkg == nil || seen[key] {
		return false
	}
	seen[key] = true
	if ref.pkg.methods[ref.name][method] {
		return true
	}
	declared, ok := ref.pkg.lookup(ref.name)
	if !ok {
		return false
	}
	return s.underlyingHasMethod(declared.spec.Type, declared.file, method, seen)
}

// underlyingHasMethod reports whether a type literal carries a method without
// any being declared on the named type that uses it. A type defined from
// another named type gets that type's structure and not its declared methods,
// which is why this follows the definition and does not call hasMethod on it.
func (s *wrapperScan) underlyingHasMethod(expr ast.Expr, file *sourceFile, method string, seen map[string]bool) bool {
	switch t := expr.(type) {
	case *ast.InterfaceType:
		for _, field := range t.Methods.List {
			if len(field.Names) > 0 {
				for _, name := range field.Names {
					if name.Name == method {
						return true
					}
				}
				continue
			}
			if ref, ok := s.resolve(field.Type, file, nil); ok && s.hasMethod(ref, method, seen) {
				return true
			}
		}
	case *ast.StructType:
		for _, field := range t.Fields.List {
			if len(field.Names) > 0 {
				continue
			}
			if ref, ok := s.resolve(field.Type, file, nil); ok && s.hasMethod(ref, method, seen) {
				return true
			}
		}
	case *ast.Ident, *ast.SelectorExpr, *ast.IndexExpr, *ast.IndexListExpr, *ast.ParenExpr:
		ref, ok := s.resolve(t, file, nil)
		key := ref.path + "." + ref.name
		if !ok || seen[key] {
			return false
		}
		seen[key] = true
		if declared, ok := ref.pkg.lookup(ref.name); ok {
			return s.underlyingHasMethod(declared.spec.Type, declared.file, method, seen)
		}
	}
	return false
}

// embedsStore reports whether a type is the store interface, or an interface
// that embeds it.
func (s *wrapperScan) embedsStore(ref typeRef, seen map[string]bool) bool {
	if s.isPortableStore(ref) {
		return true
	}
	key := ref.path + "." + ref.name
	if ref.pkg == nil || seen[key] {
		return false
	}
	seen[key] = true
	declared, ok := ref.pkg.lookup(ref.name)
	if !ok {
		return false
	}
	switch t := declared.spec.Type.(type) {
	case *ast.InterfaceType:
		for _, field := range t.Methods.List {
			if len(field.Names) > 0 {
				continue
			}
			if inner, ok := s.resolve(field.Type, declared.file, nil); ok && s.embedsStore(inner, seen) {
				return true
			}
		}
	case *ast.Ident, *ast.SelectorExpr:
		if inner, ok := s.resolve(t, declared.file, nil); ok {
			return s.embedsStore(inner, seen)
		}
	}
	return false
}
