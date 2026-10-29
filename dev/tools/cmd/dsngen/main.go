// Command dsngen derives a driver's connection-string parser from its
// configuration struct.
//
// A driver has two ways to be configured: a Config value and a connection
// string. The design requires that every parameter map one-to-one onto
// a documented field, and the only way to keep that true is to stop writing
// the mapping twice. This tool reads the struct tags and writes the parser,
// the machine-readable grammar, and the grammar block in the package's doc
// comment. A parameter that is added, renamed or removed changes all three at
// once, and a mismatch is a failing check rather than a support question.
//
// It is also what makes an unknown parameter a hard error. The generated
// parser asks the Params for every field the driver has, so whatever is left
// unread afterwards is genuinely unrecognised, and CheckUnused can say so by
// name (the design).
//
// A struct opts in with a directive in its doc comment:
//
//	//dsn:generate scheme=redis,rediss
//	type Config struct {
//		Addrs    []string      `dsn:"@host"`
//		Username string        `dsn:"@user"`
//		Password string        `dsn:"@password,secret"`
//		DB       string        `dsn:"@path"`
//		Pool     int           `dsn:"pool"`
//		Timeout  time.Duration `dsn:"timeout"`
//		Protocol Protocol      `dsn:"protocol,enum=meta|text|binary"`
//		MaxValue int64         `dsn:"maxvalue,size"`
//		Logger   *slog.Logger  `dsn:"-"`
//	}
//
// Usage:
//
//	go run ./dev/tools/cmd/dsngen ./driver/...
//	go run ./dev/tools/cmd/dsngen --check ./driver/...
package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
)

func main() {
	check := flag.Bool("check", false, "report drift instead of writing")
	flag.Parse()

	targets := flag.Args()
	if len(targets) == 0 {
		targets = []string{"./..."}
	}

	dirs, err := expand(targets)
	if err != nil {
		fail(err)
	}

	var drifted []string
	generated := 0
	for _, dir := range dirs {
		results, err := generateDir(dir, *check)
		if err != nil {
			fail(err)
		}
		for _, r := range results {
			generated++
			if r.drift {
				drifted = append(drifted, r.path)
			}
		}
	}

	if len(drifted) > 0 {
		fmt.Fprintf(os.Stderr, "dsngen: %d file(s) are out of date:\n", len(drifted))
		for _, p := range drifted {
			fmt.Fprintf(os.Stderr, "  %s\n", p)
		}
		fmt.Fprintln(os.Stderr, "run: go run ./dev/tools/cmd/dsngen")
		os.Exit(1)
	}
	if !*check && generated > 0 {
		fmt.Printf("dsngen: wrote %d file(s)\n", generated)
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "dsngen:", err)
	os.Exit(1)
}

// expand turns the command line into a list of directories, understanding the
// "..." suffix so the tool can be pointed at a whole tree.
func expand(targets []string) ([]string, error) {
	seen := map[string]bool{}
	var out []string
	add := func(d string) {
		if !seen[d] {
			seen[d] = true
			out = append(out, d)
		}
	}

	for _, t := range targets {
		root := strings.TrimSuffix(strings.TrimSuffix(t, "..."), "/")
		if root == "" {
			root = "."
		}
		if !strings.HasSuffix(t, "...") {
			add(filepath.Clean(root))
			continue
		}
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !d.IsDir() {
				return nil
			}
			switch d.Name() {
			case ".git", "node_modules", "testdata":
				if path != root {
					return fs.SkipDir
				}
			}
			// A directory whose name begins with a dot is not this
			// repository's, which is the go command's rule for "./...":
			// a tool's checkout of another revision under .cache/checkouts
			// is another tree, generated and checked by its own run.
			if path != root && strings.HasPrefix(d.Name(), ".") {
				return fs.SkipDir
			}
			add(filepath.Clean(path))
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	sort.Strings(out)
	return out, nil
}

type result struct {
	path  string
	drift bool
}

// binding is one field's connection-string mapping.
type binding struct {
	field  string
	name   string // query parameter name, or the URL part for a bound field
	goType string
	kind   string
	values []string
	secret bool
	doc    string
	// pointer marks a field whose type is a pointer, so that "unset" and
	// "false" are different states. A driver whose default is true needs
	// exactly that distinction.
	pointer bool
	bound   string // "host", "user", "password", "path", "scheme", or ""
}

// spec is one struct's whole mapping.
type spec struct {
	pkg      string
	typeName string
	schemes  []string
	out      string
	docFile  string
	fields   []binding
	dir      string
}

func generateDir(dir string, check bool) ([]result, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}

	fset := token.NewFileSet()
	pkgName := ""
	var files []*ast.File
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasPrefix(name, "zz_") {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, parser.ParseComments)
		if err != nil {
			// A directory that does not parse has nothing to generate; the
			// build reports the syntax error itself.
			return nil, nil
		}
		if strings.HasSuffix(file.Name.Name, "_test") {
			continue
		}
		if pkgName != "" && file.Name.Name != pkgName {
			// Two packages in one directory: not something to generate from.
			return nil, nil
		}
		pkgName = file.Name.Name
		files = append(files, file)
	}
	if pkgName == "" {
		return nil, nil
	}

	specs, err := specsIn(files, pkgName, dir, fset)
	if err != nil {
		return nil, err
	}

	var out []result
	for _, s := range specs {
		r, err := s.emit(check)
		if err != nil {
			return nil, err
		}
		out = append(out, r...)
	}
	return out, nil
}

func specsIn(files []*ast.File, pkgName, dir string, fset *token.FileSet) ([]*spec, error) {
	var specs []*spec
	for _, file := range files {
		for _, decl := range file.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok || gen.Tok != token.TYPE {
				continue
			}
			for _, raw := range gen.Specs {
				ts, ok := raw.(*ast.TypeSpec)
				if !ok {
					continue
				}
				st, ok := ts.Type.(*ast.StructType)
				if !ok {
					continue
				}
				// The directive may sit on the type or, for a single-type
				// declaration, on the declaration itself.
				doc := ts.Doc
				if doc == nil {
					doc = gen.Doc
				}
				directive, ok := findDirective(doc)
				if !ok {
					continue
				}
				s, err := parseSpec(directive, ts.Name.Name, pkgName, dir, st, fset)
				if err != nil {
					return nil, fmt.Errorf("%s: %w", fset.Position(ts.Pos()), err)
				}
				specs = append(specs, s)
			}
		}
	}
	return specs, nil
}

func findDirective(doc *ast.CommentGroup) (string, bool) {
	if doc == nil {
		return "", false
	}
	for _, c := range doc.List {
		text := strings.TrimPrefix(c.Text, "//")
		if rest, ok := strings.CutPrefix(text, "dsn:generate"); ok {
			return strings.TrimSpace(rest), true
		}
	}
	return "", false
}

func parseSpec(directive, typeName, pkgName, dir string, st *ast.StructType, fset *token.FileSet) (*spec, error) {
	s := &spec{
		pkg:      pkgName,
		typeName: typeName,
		dir:      dir,
		out:      "zz_dsn.go",
		docFile:  "doc.go",
	}
	for part := range strings.FieldsSeq(directive) {
		key, value, ok := strings.Cut(part, "=")
		if !ok {
			return nil, fmt.Errorf("directive option %q is not key=value", part)
		}
		switch key {
		case "scheme":
			s.schemes = strings.Split(value, ",")
		case "out":
			s.out = value
		case "doc":
			s.docFile = value
		default:
			return nil, fmt.Errorf("unknown directive option %q", key)
		}
	}
	if len(s.schemes) == 0 {
		return nil, errors.New("//dsn:generate needs scheme=...; a grammar with no scheme cannot be opened")
	}

	seen := map[string]string{}
	for _, f := range st.Fields.List {
		if f.Tag == nil {
			continue
		}
		tag, err := strconv.Unquote(f.Tag.Value)
		if err != nil {
			continue
		}
		raw, ok := reflect.StructTag(tag).Lookup("dsn")
		if !ok || raw == "-" {
			continue
		}
		if len(f.Names) != 1 {
			return nil, errors.New("a dsn tag needs one field per declaration")
		}
		b, err := parseBinding(raw, f.Names[0].Name, typeExpr(f.Type, fset), fieldDoc(f))
		if err != nil {
			return nil, fmt.Errorf("field %s: %w", f.Names[0].Name, err)
		}
		if prior, dup := seen[b.name]; dup {
			return nil, fmt.Errorf("%s and %s both map to %q", prior, b.field, b.name)
		}
		seen[b.name] = b.field
		s.fields = append(s.fields, b)
	}
	return s, nil
}

func parseBinding(tag, field, goType, doc string) (binding, error) {
	b := binding{field: field, goType: goType, doc: doc}

	parts := strings.Split(tag, ",")
	b.name = strings.TrimSpace(parts[0])
	if b.name == "" {
		return b, errors.New("empty dsn tag")
	}

	for _, opt := range parts[1:] {
		key, value, _ := strings.Cut(strings.TrimSpace(opt), "=")
		switch key {
		case "secret":
			b.secret = true
		case "size":
			b.kind = "size"
		case "enum":
			b.kind = "enum"
			b.values = strings.Split(value, "|")
		case "":
		default:
			return b, fmt.Errorf("unknown tag option %q", key)
		}
	}

	if part, ok := strings.CutPrefix(b.name, "@"); ok {
		switch part {
		case "host", "user", "password", "path", "scheme":
			b.bound = part
		default:
			return b, fmt.Errorf("%q is not a part of a connection string; use @host, @user, @password, @path or @scheme", b.name)
		}
		return b, nil
	}
	if strings.ToLower(b.name) != b.name {
		return b, fmt.Errorf("parameter %q must be lower case, because parameter names are matched that way", b.name)
	}
	// The registry reads these two before the driver sees them, and applies
	// them the same way for every backend. A driver that also claimed one
	// would have it read twice and applied twice, so the collision is refused
	// here rather than discovered as a store wrapped in two timeouts.
	switch b.name {
	case "ns":
		return b, fmt.Errorf("%q is reserved: Registry.Open uses it to namespace any store", b.name)
	case "timeout":
		return b, fmt.Errorf("%q is reserved: Registry.Open uses it to bound every operation; name this one dialtimeout, readtimeout or writetimeout", b.name)
	}

	// A pointer field distinguishes an unset parameter from one set to the
	// zero value, which is the only way a default of true can be overridden.
	base := goType
	if inner, ok := strings.CutPrefix(goType, "*"); ok {
		b.pointer = true
		base = inner
	}

	if b.kind == "" {
		switch base {
		case "string":
			b.kind = "string"
		case "bool":
			b.kind = "bool"
		case "int":
			b.kind = "int"
		case "int64":
			b.kind = "int64"
		case "time.Duration":
			b.kind = "duration"
		case "[]string":
			b.kind = "list"
		default:
			return b, fmt.Errorf("type %s has no connection-string syntax; give it enum=..., or size=, or exclude it with dsn:\"-\"", goType)
		}
	}
	if b.kind == "size" && base != "int64" {
		return b, fmt.Errorf("a size must be an int64, not %s; on a 32-bit build an int cannot hold the limits people write", goType)
	}
	if b.kind == "enum" && len(b.values) == 0 {
		return b, errors.New("enum= needs its values, as in enum=meta|text|binary")
	}
	return b, nil
}

func typeExpr(e ast.Expr, fset *token.FileSet) string {
	var b bytes.Buffer
	if err := format.Node(&b, fset, e); err != nil {
		return ""
	}
	return b.String()
}

// fieldDoc returns the field's first sentence, which is what the grammar shows
// beside the parameter.
func fieldDoc(f *ast.Field) string {
	group := f.Doc
	if group == nil {
		group = f.Comment
	}
	if group == nil {
		return ""
	}
	var lines []string
	for _, c := range group.List {
		line := strings.TrimSpace(strings.TrimPrefix(strings.TrimPrefix(c.Text, "//"), "/*"))
		line = strings.TrimSuffix(line, "*/")
		if line == "" || strings.HasPrefix(line, "dsn:") {
			continue
		}
		lines = append(lines, strings.TrimSpace(line))
	}
	text := strings.Join(lines, " ")
	if i := strings.Index(text, ". "); i >= 0 {
		text = text[:i]
	}
	return strings.TrimSuffix(text, ".")
}

func (s *spec) bindingFor(part string) *binding {
	for i := range s.fields {
		if s.fields[i].bound == part {
			return &s.fields[i]
		}
	}
	return nil
}

func (s *spec) params() []binding {
	var out []binding
	for _, b := range s.fields {
		if b.bound == "" {
			out = append(out, b)
		}
	}
	return out
}

func (s *spec) emit(check bool) ([]result, error) {
	code, err := s.code()
	if err != nil {
		return nil, err
	}

	var out []result
	codePath := filepath.Join(s.dir, s.out)
	drift, err := writeOrCheck(codePath, code, check)
	if err != nil {
		return nil, err
	}
	out = append(out, result{path: codePath, drift: drift})

	docPath := filepath.Join(s.dir, s.docFile)
	updated, ok, err := s.rewriteDoc(docPath)
	if err != nil {
		return nil, err
	}
	if ok {
		drift, err := writeOrCheck(docPath, updated, check)
		if err != nil {
			return nil, err
		}
		out = append(out, result{path: docPath, drift: drift})
	}
	return out, nil
}

func writeOrCheck(path string, want []byte, check bool) (bool, error) {
	got, err := os.ReadFile(path)
	if err == nil && bytes.Equal(got, want) {
		return false, nil
	}
	if check {
		return true, nil
	}
	return false, os.WriteFile(path, want, 0o644)
}

// The markers are lower case and carry a colon on purpose. gofmt rewrites doc
// comments, and an upper-case line surrounded by blank comment lines is
// promoted to a heading: "// END DSN GRAMMAR" becomes "// # END DSN GRAMMAR"
// the first time anyone formats the file, and the generator then cannot find
// the end of its own block.
const (
	docBegin = "// dsngen:grammar begin"
	docEnd   = "// dsngen:grammar end"
)

// rewriteDoc replaces the grammar block in the package's doc comment. A
// package without the markers keeps its doc comment untouched, so a driver
// opts in to the generated block the same way it opts in to the parser.
func (s *spec) rewriteDoc(path string) ([]byte, bool, error) {
	src, err := os.ReadFile(path)
	if err != nil {
		return nil, false, nil
	}
	text := string(src)
	begin := strings.Index(text, docBegin)
	end := strings.Index(text, docEnd)
	if begin < 0 || end < 0 || end < begin {
		return nil, false, nil
	}
	// The begin marker may carry a trailing note, so the block starts after
	// its whole line.
	afterBegin := begin + len(docBegin)
	if nl := strings.IndexByte(text[afterBegin:], '\n'); nl >= 0 {
		afterBegin += nl
	}

	var b strings.Builder
	b.WriteString(text[:afterBegin])
	b.WriteString("\n//\n")
	for line := range strings.SplitSeq(s.grammarText(), "\n") {
		if line == "" {
			b.WriteString("//\n")
			continue
		}
		b.WriteString("//\t" + line + "\n")
	}
	b.WriteString("//\n")
	b.WriteString(text[end:])

	// Format it, so that what is written is what gofmt would leave behind and
	// the check does not fail the first time someone formats the package.
	formatted, err := format.Source([]byte(b.String()))
	if err != nil {
		return nil, false, fmt.Errorf("%s: the rewritten doc comment does not parse: %w", path, err)
	}
	if !bytes.Contains(formatted, []byte(docBegin)) || !bytes.Contains(formatted, []byte(docEnd)) {
		return nil, false, fmt.Errorf("%s: formatting removed the grammar markers", path)
	}
	return formatted, true, nil
}

// grammarText renders the same grammar the generated Grammar function returns,
// so the doc comment and the value a program can inspect cannot disagree.
func (s *spec) grammarText() string {
	var b strings.Builder
	b.WriteString(strings.Join(s.schemes, "|"))
	b.WriteString("://")
	user, password := s.bindingFor("user"), s.bindingFor("password")
	switch {
	case user != nil && password != nil:
		b.WriteString("[user[:password]@]")
	case user != nil:
		b.WriteString("[user@]")
	case password != nil:
		b.WriteString("[:password@]")
	}
	if s.bindingFor("host") != nil {
		b.WriteString("host[,host...]")
	}
	if s.bindingFor("path") != nil {
		b.WriteString("/path")
	}

	params := s.params()
	if len(params) > 0 {
		names := make([]string, 0, len(params))
		for _, p := range params {
			names = append(names, p.name+"=")
		}
		sort.Strings(names)
		b.WriteString("[?" + strings.Join(names, "&") + "]")
	}
	if len(params) == 0 {
		return b.String()
	}

	nameWidth, acceptsWidth := 0, 0
	accepted := make([]string, len(params))
	for i, p := range params {
		accepts := kindSyntax(p.kind)
		if p.kind == "enum" {
			accepts = strings.Join(p.values, "|")
		}
		accepted[i] = accepts
		if len(p.name) > nameWidth {
			nameWidth = len(p.name)
		}
		if len(accepts) > acceptsWidth {
			acceptsWidth = len(accepts)
		}
	}
	b.WriteString("\n\n")
	lines := make([]string, 0, len(params))
	for i, p := range params {
		line := fmt.Sprintf("%-*s  %-*s", nameWidth, p.name, acceptsWidth, accepted[i])
		if p.doc != "" {
			line += "  — " + p.doc
		}
		if p.secret {
			line += " (never printed)"
		}
		lines = append(lines, strings.TrimRight(line, " "))
	}
	sort.Strings(lines)
	b.WriteString(strings.Join(lines, "\n"))
	return b.String()
}

func kindSyntax(kind string) string {
	switch kind {
	case "bool":
		return "true|false"
	case "int", "int64":
		return "integer"
	case "size":
		return "size, such as 64KiB or 2MB"
	case "duration":
		return "duration, such as 100ms or 5s"
	case "list":
		return "comma-separated list"
	default:
		return "string"
	}
}

func (s *spec) code() ([]byte, error) {
	var b bytes.Buffer

	fmt.Fprintf(&b, "// Code generated by dev/tools/cmd/dsngen. DO NOT EDIT.\n\n")
	fmt.Fprintf(&b, "package %s\n\n", s.pkg)
	fmt.Fprintf(&b, "import (\n\t%q\n)\n\n", "github.com/iqhive/iqkvs/dsn")

	s.writeApply(&b)
	s.writeGrammar(&b)

	formatted, err := format.Source(b.Bytes())
	if err != nil {
		return nil, fmt.Errorf("generated code for %s does not parse: %w\n%s", s.typeName, err, b.String())
	}
	return formatted, nil
}

func (s *spec) writeApply(b *bytes.Buffer) {
	recv := strings.ToLower(s.typeName[:1])

	fmt.Fprintf(b, `// ApplyDSN sets the fields a connection string names, and leaves the rest as
// they are.
//
// It is applied to a %s that already carries the driver's defaults, so a
// connection string that mentions nothing changes nothing. Every field is
// asked for, whether or not it appears, which is what lets CheckUnused tell a
// misspelled parameter from one meant for a different driver.
func (%s *%s) ApplyDSN(u dsn.URL) error {
`, s.typeName, recv, s.typeName)

	for _, f := range s.fields {
		switch f.bound {
		case "scheme":
			fmt.Fprintf(b, "\t%s.%s = u.Scheme\n\n", recv, f.field)
		case "host":
			switch f.goType {
			case "[]string":
				fmt.Fprintf(b, "\tif len(u.Hosts) > 0 {\n\t\t%s.%s = u.Hosts\n\t}\n\n", recv, f.field)
			default:
				fmt.Fprintf(b, "\tif len(u.Hosts) > 0 {\n\t\t%s.%s = u.Hosts[0]\n\t}\n\n", recv, f.field)
			}
		case "user":
			fmt.Fprintf(b, "\tif u.User != \"\" {\n\t\t%s.%s = u.User\n\t}\n\n", recv, f.field)
		case "password":
			fmt.Fprintf(b, "\tif u.Password != \"\" {\n\t\t%s.%s = u.Password\n\t}\n\n", recv, f.field)
		case "path":
			switch f.goType {
			case "[]string":
				fmt.Fprintf(b, "\tif segments := u.PathSegments(); len(segments) > 0 {\n\t\t%s.%s = segments\n\t}\n\n", recv, f.field)
			default:
				fmt.Fprintf(b, "\tif u.Path != \"\" {\n\t\t%s.%s = u.Path\n\t}\n\n", recv, f.field)
			}
		default:
			s.writeParam(b, recv, f)
		}
	}

	fmt.Fprintf(b, "\t// Whatever nothing read is a mistake in the connection string, and\n")
	fmt.Fprintf(b, "\t// saying so by name is the whole point of reading it this way.\n")
	fmt.Fprintf(b, "\treturn u.Query.CheckUnused()\n}\n\n")
}

func (s *spec) writeParam(b *bytes.Buffer, recv string, f binding) {
	var call, valueType string
	switch f.kind {
	case "string":
		call = fmt.Sprintf("u.Query.String(%q)", f.name)
		valueType = "string"
	case "bool":
		call = fmt.Sprintf("u.Query.Bool(%q)", f.name)
	case "int":
		call = fmt.Sprintf("u.Query.Int(%q)", f.name)
	case "int64":
		call = fmt.Sprintf("u.Query.Int64(%q)", f.name)
	case "size":
		call = fmt.Sprintf("u.Query.Size(%q)", f.name)
	case "duration":
		call = fmt.Sprintf("u.Query.Duration(%q)", f.name)
	case "list":
		call = fmt.Sprintf("u.Query.List(%q)", f.name)
		valueType = "list"
	case "enum":
		quoted := make([]string, len(f.values))
		for i, v := range f.values {
			quoted[i] = strconv.Quote(v)
		}
		call = fmt.Sprintf("u.Query.Enum(%q, %s)", f.name, strings.Join(quoted, ", "))
	}

	assign := fmt.Sprintf("%s.%s = v", recv, f.field)
	switch {
	case f.pointer && needsConversion(f):
		assign = fmt.Sprintf("converted := %s(v)\n\t\t\t%s.%s = &converted",
			strings.TrimPrefix(f.goType, "*"), recv, f.field)
	case f.pointer:
		assign = fmt.Sprintf("%s.%s = &v", recv, f.field)
	case needsConversion(f):
		assign = fmt.Sprintf("%s.%s = %s(v)", recv, f.field, f.goType)
	}

	switch valueType {
	case "string", "list":
		// These accessors cannot fail: any string is a string, and any string
		// is a list.
		fmt.Fprintf(b, "\tif v, ok := %s; ok {\n\t\t%s\n\t}\n\n", call, assign)
	default:
		b.WriteString("\t{\n")
		fmt.Fprintf(b, "\t\tv, ok, err := %s\n", call)
		b.WriteString("\t\tif err != nil {\n\t\t\treturn err\n\t\t}\n")
		fmt.Fprintf(b, "\t\tif ok {\n\t\t\t%s\n\t\t}\n", assign)
		b.WriteString("\t}\n\n")
	}
}

// needsConversion reports whether the accessor's type differs from the field's,
// which happens for a named string type used as an enum and for an int field
// holding a duration or a count of a different width.
func needsConversion(f binding) bool {
	base := strings.TrimPrefix(f.goType, "*")
	switch f.kind {
	case "string", "enum":
		return base != "string"
	case "bool":
		return base != "bool"
	case "int":
		return base != "int"
	case "int64", "size":
		return base != "int64"
	case "duration":
		return base != "time.Duration"
	case "list":
		return base != "[]string"
	}
	return false
}

func (s *spec) writeGrammar(b *bytes.Buffer) {
	fmt.Fprintf(b, `// DSNGrammar describes the connection string this driver accepts.
//
// It is generated from the same tags as ApplyDSN, so a tool that prints the
// grammar and the code that parses it describe the same thing.
func DSNGrammar() dsn.Grammar {
	return dsn.Grammar{
`)
	fmt.Fprintf(b, "\t\tSchemes: []string{%s},\n", quoteList(s.schemes))
	for _, part := range []string{"host", "user", "password", "path"} {
		if bd := s.bindingFor(part); bd != nil {
			fmt.Fprintf(b, "\t\t%s: %q,\n", strings.ToUpper(part[:1])+part[1:], bd.field)
		}
	}

	params := s.params()
	if len(params) == 0 {
		b.WriteString("\t}\n}\n")
		return
	}
	b.WriteString("\t\tParams: []dsn.Param{\n")
	for _, p := range params {
		fmt.Fprintf(b, "\t\t\t{Name: %q, Field: %q, Kind: dsn.Kind%s",
			p.name, p.field, strings.ToUpper(p.kind[:1])+p.kind[1:])
		if len(p.values) > 0 {
			fmt.Fprintf(b, ", Values: []string{%s}", quoteList(p.values))
		}
		if p.secret {
			b.WriteString(", Secret: true")
		}
		if p.doc != "" {
			fmt.Fprintf(b, ", Doc: %q", p.doc)
		}
		b.WriteString("},\n")
	}
	b.WriteString("\t\t},\n\t}\n}\n")
}

func quoteList(values []string) string {
	quoted := make([]string, len(values))
	for i, v := range values {
		quoted[i] = strconv.Quote(v)
	}
	return strings.Join(quoted, ", ")
}
