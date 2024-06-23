package kvtest

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// CheckPrintedSecrets reads a package's Go source and reports every failure
// message that prints the text it has just found to hold a credential.
//
// The construction it looks for is the one this repository writes by hand in
// package after package, and three packages broke the credential rule with it,
// each by a different person:
//
//	if strings.Contains(rendered, password) {
//		t.Errorf("the rendering carries the password: %s", rendered)
//	}
//
// The message fires exactly when the text under suspicion carries the
// credential, so quoting the text is quoting a credential by construction, and
// a test log is read by more people than a production log. The rule is the
// oldest one here and it has been broken by people who knew it, which is why
// the useful answer is a check rather than another reading. A message that
// says what was rendered, under what, and how long the result was leaves a
// reader able to reproduce it without being handed the credential.
//
// It reads the source rather than watching a run because the failure is in the
// message and not in the value: a run that never fails never prints it, so a
// test that only fired when a credential reached a log would pass for years
// and then disclose one on the day something broke.
//
// What it cannot see is worth stating, because a check trusted for more than
// it decides is worse than none. It knows a credential by the words in a name
// or a literal, so a needle called neither a secret nor anything like one is
// invisible to it, and it reads containment rather than equality, so a message
// under a comparison with a redaction marker, which fires in the same case, is
// invisible too. Both of those have been found by hand in this tree and closed
// by hand. It is a net under the construction a person reaches for, and not a
// proof that a package prints no credential.
//
// One sound answer is invisible to it as well, and a package that writes one
// is owed an explanation rather than a complaint: a helper that searches the
// text for the credential and quotes it only when it carries none decides at
// run time what no reader of the source can decide, so it reads here as a
// message printing what it found. Naming such a helper for what it does, or
// excusing the site in the gate that calls this, is how that is settled.
func CheckPrintedSecrets(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("reading %s: %w", dir, err)
	}

	fset := token.NewFileSet()
	var complaints []string
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") {
			continue
		}
		path := filepath.Join(dir, name)
		//nolint:gosec // the path is a Go file in the directory the caller named
		src, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("reading %s: %w", name, err)
		}
		file, err := parser.ParseFile(fset, path, src, parser.SkipObjectResolution)
		if err != nil {
			return nil, fmt.Errorf("parsing %s: %w", name, err)
		}
		scan := &secretScan{fset: fset, src: src, name: name, imports: importedNames(file)}
		scan.file(file)
		complaints = append(complaints, scan.complaints...)
	}
	return complaints, nil
}

// credentialWords are the words that make a name or a literal read as a
// credential.
//
// They are the words this repository's own fixtures and configurations use.
// Bare "auth" is deliberately not among them: it is the opening of "authority"
// and "author", and a word that matches an address would send the check after
// messages about addresses.
func credentialWords() []string {
	return []string{
		"secret", "password", "passwd", "passphrase", "credential",
		"apikey", "api_key", "authtoken", "auth_token", "sasl",
		"privatekey", "private key", "keymaterial", "key material", "bearer",
	}
}

// looksLikeACredential reports whether text names or holds one.
func looksLikeACredential(text string) bool {
	lower := strings.ToLower(text)
	for _, word := range credentialWords() {
		if strings.Contains(lower, word) {
			return true
		}
	}
	return false
}

// printingMethods are the methods that put a message where a person reads it.
//
// The testing methods are the ones that matter, and the two slog levels a test
// helper reaches for are here beside them because a credential written through
// a logger is in the same log as one written through a failure.
func printingMethods() []string {
	return []string{"Error", "Errorf", "Fatal", "Fatalf", "Log", "Logf", "Skip", "Skipf", "Warn", "Info"}
}

// secretScan accumulates the complaints about one file.
type secretScan struct {
	fset *token.FileSet
	// src is the file's own bytes, so that a complaint can quote the argument
	// it is about as the author wrote it.
	src []byte
	// name is the file's name, which is what a complaint leads with.
	name string
	// imports are the package names in scope, which are never carriers of a
	// rendering however often they appear in one.
	imports    map[string]bool
	complaints []string
}

// file walks every function of a file.
func (s *secretScan) file(file *ast.File) {
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		s.function(fn.Body)
	}
}

// function walks one function body, knowing which of its names hold a
// credential.
func (s *secretScan) function(body *ast.BlockStmt) {
	credentials := credentialNamesIn(body)
	ast.Inspect(body, func(n ast.Node) bool {
		branch, ok := n.(*ast.IfStmt)
		if !ok {
			return true
		}
		for _, found := range positiveContainments(branch.Cond) {
			if !s.isCredential(found.needle, credentials) {
				continue
			}
			// Only the branch taken when the text does hold the credential
			// is walked. The else of such a condition is the case where it
			// does not, and there a message may quote what it found.
			s.branch(branch.Body, s.carriersOf(found.haystack))
		}
		return true
	})
}

// containment is one search of a text for a credential.
type containment struct {
	// haystack is the text that was searched, which is the text a message must
	// not print.
	haystack ast.Expr
	// needle is what it was searched for.
	needle ast.Expr
}

// positiveContainments returns the searches a condition makes whose true
// branch is the branch where the text holds what was looked for.
//
// A negated search is left out, and that is the whole of the distinction: the
// branch under "it does not contain the credential" is the one branch where
// quoting the text discloses nothing, and a check that flagged it would be
// telling an author to hide the one thing they can safely show.
func positiveContainments(cond ast.Expr) []containment {
	var out []containment
	var walk func(expr ast.Expr, negated bool)
	walk = func(expr ast.Expr, negated bool) {
		switch e := expr.(type) {
		case *ast.ParenExpr:
			walk(e.X, negated)
		case *ast.UnaryExpr:
			if e.Op == token.NOT {
				walk(e.X, !negated)
				return
			}
		case *ast.BinaryExpr:
			if e.Op == token.LAND || e.Op == token.LOR {
				walk(e.X, negated)
				walk(e.Y, negated)
			}
		case *ast.CallExpr:
			if negated || !isContainmentCall(e) || len(e.Args) != 2 {
				return
			}
			out = append(out, containment{haystack: e.Args[0], needle: e.Args[1]})
		}
	}
	walk(cond, false)
	return out
}

// isContainmentCall reports whether a call asks whether one text is inside
// another.
func isContainmentCall(call *ast.CallExpr) bool {
	selector, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	pkg, ok := selector.X.(*ast.Ident)
	if !ok || (pkg.Name != "strings" && pkg.Name != "bytes") {
		return false
	}
	switch selector.Sel.Name {
	case "Contains", "ContainsAny", "HasPrefix", "HasSuffix", "EqualFold":
		return true
	default:
		return false
	}
}

// isCredential reports whether what a text was searched for is a credential.
func (s *secretScan) isCredential(needle ast.Expr, credentials map[string]bool) bool {
	if looksLikeACredential(mentioned(needle)) {
		return true
	}
	for name := range identsIn(needle) {
		if credentials[name] {
			return true
		}
	}
	return false
}

// branch reports every message in a branch that prints one of the carriers.
func (s *secretScan) branch(body *ast.BlockStmt, carriers map[string]bool) {
	if body == nil || len(carriers) == 0 {
		return
	}
	ast.Inspect(body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok || !isPrintingCall(call) {
			return true
		}
		for _, arg := range call.Args {
			if !printsACarrier(arg, carriers) {
				continue
			}
			s.complain(arg)
		}
		return true
	})
}

// complain records one message that prints what it found.
func (s *secretScan) complain(arg ast.Expr) {
	position := s.fset.Position(arg.Pos())
	s.complaints = append(s.complaints, fmt.Sprintf(
		"%s:%d: the failure message prints %s, which the condition it fires under has just found to hold a credential; say what was rendered, under what, and how long the result was, and leave the result out",
		s.name, position.Line, s.text(arg)))
}

// text returns an expression as its author wrote it.
func (s *secretScan) text(expr ast.Expr) string {
	from := s.fset.Position(expr.Pos()).Offset
	to := s.fset.Position(expr.End()).Offset
	if from < 0 || to > len(s.src) || from >= to {
		return "an argument"
	}
	return string(s.src[from:to])
}

// isPrintingCall reports whether a call writes a message somebody reads.
func isPrintingCall(call *ast.CallExpr) bool {
	selector, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	return slices.Contains(printingMethods(), selector.Sel.Name)
}

// printsACarrier reports whether an argument would write out a carrier of the
// text that was searched.
//
// Two shapes are exceptions and they are the point of the whole check. A
// length is one: reporting how long a rendering was is what a message says
// instead of the rendering. A call to a helper whose name begins with
// "describe" is the other, because two packages here arrived independently at
// the same answer, a helper that takes the rendering and returns a sentence
// about it, and a check that flagged the fix would send an author back to
// printing the credential.
//
// The name is the whole of what is trusted about the second, and that is worth
// saying plainly: a helper called describeSomething that returned the text
// would pass. It sits a line or two from its callers where a reviewer reads
// it, and the alternative is a rule no message can satisfy.
func printsACarrier(arg ast.Expr, carriers map[string]bool) bool {
	found := false
	ast.Inspect(arg, func(n ast.Node) bool {
		if found {
			return false
		}
		if call, ok := n.(*ast.CallExpr); ok && describesRatherThanPrints(call) {
			return false
		}
		if ident, ok := n.(*ast.Ident); ok && carriers[ident.Name] {
			found = true
		}
		return true
	})
	return found
}

// describesRatherThanPrints reports whether a call takes a rendering and gives
// back something that is not one.
func describesRatherThanPrints(call *ast.CallExpr) bool {
	name := ""
	switch fn := call.Fun.(type) {
	case *ast.Ident:
		name = fn.Name
	case *ast.SelectorExpr:
		name = fn.Sel.Name
	}
	return name == "len" || strings.HasPrefix(strings.ToLower(name), "describe")
}

// carriersOf returns the names that hold the text that was searched.
//
// The question it answers is which names, printed, would write that text out
// again. A name holds it; the receiver of a method that returned it holds it,
// because err.Error and u.String are the same text under another spelling; and
// an operand of a printer holds it, because the rendering is what the printer
// made of it. A format string does not, which is why the first argument of a
// formatting call is left out: a message is free to name the verb it used, and
// naming the verb is most of what it should say instead.
func (s *secretScan) carriersOf(haystack ast.Expr) map[string]bool {
	out := map[string]bool{}
	var walk func(expr ast.Expr, depth int)
	walk = func(expr ast.Expr, depth int) {
		if depth > 4 {
			return
		}
		switch e := expr.(type) {
		case *ast.Ident:
			if !s.imports[e.Name] && !isPredeclared(e.Name) {
				out[e.Name] = true
			}
		case *ast.ParenExpr:
			walk(e.X, depth+1)
		case *ast.SelectorExpr:
			walk(e.X, depth+1)
		case *ast.IndexExpr:
			walk(e.X, depth+1)
		case *ast.StarExpr:
			walk(e.X, depth+1)
		case *ast.UnaryExpr:
			walk(e.X, depth+1)
		case *ast.CallExpr:
			args := e.Args
			if isFormattingCall(e) && len(args) > 0 {
				args = args[1:]
			}
			for _, arg := range args {
				walk(arg, depth+1)
			}
			if selector, ok := e.Fun.(*ast.SelectorExpr); ok {
				walk(selector.X, depth+1)
				return
			}
			if ident, ok := e.Fun.(*ast.Ident); ok && !isPredeclared(ident.Name) {
				out[ident.Name] = true
			}
		}
	}
	walk(haystack, 0)
	return out
}

// isFormattingCall reports whether a call takes a format string first.
func isFormattingCall(call *ast.CallExpr) bool {
	selector, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	return strings.HasSuffix(selector.Sel.Name, "f") || selector.Sel.Name == "Sprintf"
}

// isPredeclared reports whether a name is one of the language's own.
func isPredeclared(name string) bool {
	switch name {
	case "string", "len", "cap", "byte", "rune", "int", "int64", "uint64", "any",
		"append", "make", "new", "copy", "nil", "true", "false", "error":
		return true
	default:
		return false
	}
}

// credentialNamesIn returns the names a function binds to a credential.
//
// A needle is often not called a secret itself. It is a loop variable over a
// list of fragments of key material, or a field of a fixture, and the word is
// in what it was bound to rather than in its own name. So a binding whose right
// hand side reads as a credential makes the names on its left read as one too,
// and the walk is repeated because a binding may follow the one it depends on.
func credentialNamesIn(body *ast.BlockStmt) map[string]bool {
	out := map[string]bool{}
	for range 3 {
		before := len(out)
		ast.Inspect(body, func(n ast.Node) bool {
			switch stmt := n.(type) {
			case *ast.AssignStmt:
				bind(out, stmt.Lhs, stmt.Rhs)
			case *ast.RangeStmt:
				bind(out, []ast.Expr{stmt.Key, stmt.Value}, []ast.Expr{stmt.X})
			case *ast.ValueSpec:
				names := make([]ast.Expr, 0, len(stmt.Names))
				for _, name := range stmt.Names {
					names = append(names, name)
				}
				bind(out, names, stmt.Values)
			}
			return true
		})
		if len(out) == before {
			return out
		}
	}
	return out
}

// bind marks the names on the left of a binding whose right hand side reads as
// a credential.
func bind(out map[string]bool, lhs, rhs []ast.Expr) {
	var text strings.Builder
	holds := false
	for _, expr := range rhs {
		if expr == nil {
			continue
		}
		text.WriteString(mentioned(expr))
		for name := range identsIn(expr) {
			if out[name] {
				holds = true
			}
		}
	}
	if !holds && !looksLikeACredential(text.String()) {
		return
	}
	for _, expr := range lhs {
		if ident, ok := expr.(*ast.Ident); ok && ident.Name != "_" {
			out[ident.Name] = true
		}
	}
}

// mentioned returns every name and literal an expression carries, which is
// what a word list is matched against.
func mentioned(expr ast.Expr) string {
	var text strings.Builder
	ast.Inspect(expr, func(n ast.Node) bool {
		switch e := n.(type) {
		case *ast.Ident:
			text.WriteString(e.Name)
			text.WriteString(" ")
		case *ast.BasicLit:
			text.WriteString(e.Value)
			text.WriteString(" ")
		}
		return true
	})
	return text.String()
}

// identsIn returns the names an expression mentions.
func identsIn(expr ast.Expr) map[string]bool {
	out := map[string]bool{}
	ast.Inspect(expr, func(n ast.Node) bool {
		if ident, ok := n.(*ast.Ident); ok {
			out[ident.Name] = true
		}
		return true
	})
	return out
}

// importedNames returns the package names a file has in scope.
func importedNames(file *ast.File) map[string]bool {
	out := map[string]bool{}
	for _, spec := range file.Imports {
		if spec.Name != nil {
			out[spec.Name.Name] = true
			continue
		}
		path := strings.Trim(spec.Path.Value, `"`)
		if slash := strings.LastIndex(path, "/"); slash >= 0 {
			path = path[slash+1:]
		}
		out[path] = true
	}
	return out
}
