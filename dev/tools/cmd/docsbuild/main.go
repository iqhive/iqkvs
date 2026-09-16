// Command docsbuild compiles and vets every Go block in the documentation.
//
// The strongest check this repository ever applied to its documentation was
// made by hand: eighteen Go examples, read one at a time and made to compile
// and vet as one program, with no tool, no target and no test behind it. The
// next page written inherited nothing. This is that check turned into something
// a page inherits.
//
// docsapi already asks whether the identifiers a block names are exported by
// this repository, which catches a page publishing a function that does not
// exist. It cannot catch a block that names real identifiers in an order that
// does not compile, passes the wrong number of arguments, or ignores a returned
// error in a way that vet refuses. Only a compiler catches those, so this runs
// one.
//
// # How a block is made into a program
//
// A block is used verbatim when it declares a package. Otherwise it is wrapped:
// a block of declarations becomes the body of a package, and a block of
// statements becomes the body of a function in one. The wrapping is chosen by
// trying them in order and keeping the first that parses, so a page never has
// to say which kind it is.
//
// Imports come from the block when it shows them and are otherwise inferred
// from the package qualifiers it uses, against a table of this repository's own
// packages and the standard library packages the documentation actually
// reaches for. A qualifier the table does not have is an error naming the
// block, because guessing an import path is how a check starts passing for the
// wrong reason.
//
// # Fragments
//
// A block that is deliberately not a program carries a marker on the line
// before it:
//
//	<!-- fragment: shows the shape of the option, not a program -->
//
// The reason is required and is printed in the summary, so that the exemptions
// are a list somebody can read rather than a number that quietly grows.
//
// # Where it builds
//
// The development module supplies the dependency graph for snippets. Using
// its declared requirements avoids inventing a second graph for each block. The
// directory is removed when the run ends, however it ends short of the process
// being killed, and a removal that fails is reported and fails the run. git
// ignores the directory, so that a killed run does not leave the tree dirty,
// but the next go vet or go test in that module compiles what such a run
// left, until the next run of this tool, which removes it before writing any
// block; delete a leftover rather than wait for that.
//
// Usage:
//
//	go run ./dev/tools/cmd/docsbuild [root]
package main

import (
	"fmt"
	"iter"

	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

const modulePath = "github.com/iqhive/iqkvs"

// scanned is the same list docsapi reads, so that a page cannot be checked by
// one and not the other.
var scanned = []string{"README.md", "CONTRIBUTING.md", "docs"}

// workDir is where the generated packages go, relative to the development
// module. It is inside that module so that the module's own requires resolve
// the imports, and the run removes it when it ends, or fails saying it could
// not.
const workDir = "docsbuildwork"

var (
	fenceRe    = regexp.MustCompile("^\\s*```\\s*(\\w*)\\s*$")
	fragmentRe = regexp.MustCompile(`^\s*<!--\s*fragment:\s*(.*?)\s*-->\s*$`)
	snippetRe  = regexp.MustCompile(`^\s*<!--\s*snippet:\s*(\S+)\s*-->\s*$`)
	preambleRe = regexp.MustCompile(`^\s*<!--\s*preamble\s*-->\s*$`)
	qualifyRe  = regexp.MustCompile(`\b([a-z][a-z0-9]*)\.[A-Z][A-Za-z0-9_]*`)
	importLine = regexp.MustCompile(`^\s*(?:import\s+)?(?:([A-Za-z_][A-Za-z0-9_]*|_|\.)\s+)?"([^"]+)"\s*$`)

	// What binds a name inside a block. A qualifier that one of these binds is
	// a value with a method, not a package, and asking for its import path is
	// how this tool used to report `store.Get` as an unresolvable package.
	shortDeclRe = regexp.MustCompile(`(?m)^\s*([A-Za-z_][A-Za-z0-9_, \t]*?)\s*:=`)
	varDeclRe   = regexp.MustCompile(`(?m)^\s*(?:var|const)\s+([A-Za-z_][A-Za-z0-9_, \t]*)`)
	paramsRe    = regexp.MustCompile(`func\s*[A-Za-z0-9_]*\s*\(([^)]*)\)`)
	rangeRe     = regexp.MustCompile(`for\s+([A-Za-z_][A-Za-z0-9_, \t]*?)\s*:?=\s*range`)
)

// block is one fenced Go block.
type block struct {
	doc      string
	line     int
	body     string
	fragment string
	snippet  string
	preamble bool
	// before is what the page established in its preamble blocks, prepended to
	// this block before it is compiled.
	before string
}

// writeBlock writes one generated block. It is a variable so that a test can
// make a write fail once the scratch directory exists, which is the failure
// the deferred clean-up in check has to survive, or leave behind a directory
// that clean-up cannot remove, which it has to report.
var writeBlock = os.WriteFile

// main runs the check and exits with its status. The work is in check so that
// its deferred clean-up of the scratch directory runs before the process exits,
// which an os.Exit inside it skipped whenever a block failed to compile.
func main() { os.Exit(check(os.Args[1:])) }

// check runs the whole check over the root args names, or the current
// directory, and returns the process's exit status. Nothing in it exits: every
// failure returns, so that the clean-up deferred once the scratch directory
// may exist runs however the check ends. A clean-up that cannot remove the
// directory says so and makes the status 1, whatever it was, because the
// package it leaves is compiled by the development module's go vet and go
// test and is ignored by git.
func check(args []string) (status int) {
	root := "."
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		root = args[0]
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		return failed(err)
	}

	blocks, err := collect(abs)
	if err != nil {
		return failed(err)
	}

	work := filepath.Join(abs, "dev", workDir)
	if err := os.RemoveAll(work); err != nil {
		return failed(err)
	}
	defer func() {
		if err := os.RemoveAll(work); err != nil {
			fmt.Fprintf(os.Stderr, "docsbuild: could not remove the scratch package; delete dev/%s "+
				"before the development module's go vet or go test compiles it: %v\n", workDir, err)
			status = 1
		}
	}()

	var problems []string
	var fragments []block
	snippets := 0
	built := 0
	for i, b := range blocks {
		if b.snippet != "" {
			// readmecheck already holds this block to the file it was lifted
			// out of, which compiles as part of the tree. Compiling the lifted
			// lines on their own would be a weaker check of the same thing,
			// and would fail for the reason an extract always fails: the names
			// it uses are declared above the lines that were taken.
			snippets++
			continue
		}
		if b.fragment != "" {
			fragments = append(fragments, b)
			continue
		}
		source, err := program(b)
		if err != nil {
			problems = append(problems, fmt.Sprintf("%s:%d: %v", b.doc, b.line, err))
			continue
		}
		dir := filepath.Join(work, fmt.Sprintf("b%03d", i))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return failed(err)
		}
		// The comment names the block, so that a compiler error carries the
		// page and the line rather than a generated path nobody can place.
		header := fmt.Sprintf("// Generated from %s:%d by dev/tools/cmd/docsbuild. Do not edit.\n", b.doc, b.line)
		if err := writeBlock(filepath.Join(dir, "block.go"), []byte(header+source), 0o600); err != nil {
			return failed(err)
		}
		built++
	}

	if built > 0 {
		switch out, err := run(filepath.Join(abs, "dev"), "go", "build", "./"+workDir+"/..."); {
		case err != nil:
			problems = append(problems, attribute(out, work, blocks)...)
		default:
			if out, err := run(filepath.Join(abs, "dev"), "go", "vet", "./"+workDir+"/..."); err != nil {
				problems = append(problems, attribute(out, work, blocks)...)
			}
		}
	}

	if len(problems) > 0 {
		fmt.Fprintln(os.Stderr, "docsbuild: these documentation blocks do not compile:")
		for _, p := range problems {
			fmt.Fprintln(os.Stderr, "  "+p)
		}
		fmt.Fprintln(os.Stderr, "Fix the block, or mark it a fragment with a reason:")
		fmt.Fprintln(os.Stderr, "  <!-- fragment: why this one is not a program -->")
		return 1
	}

	fmt.Printf("docsbuild: %d block(s) compiled and vetted, %d held by readmecheck, %d marked as fragments\n",
		built, snippets, len(fragments))
	for _, f := range fragments {
		fmt.Printf("  fragment %s:%d: %s\n", f.doc, f.line, f.fragment)
	}
	return 0
}

// collect reads every scanned document and returns its Go blocks.
func collect(root string) ([]block, error) {
	var docs []string
	for _, p := range scanned {
		full := filepath.Join(root, p)
		info, err := os.Stat(full)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, err
		}
		if !info.IsDir() {
			docs = append(docs, full)
			continue
		}
		err = filepath.WalkDir(full, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !d.IsDir() && strings.HasSuffix(path, ".md") {
				docs = append(docs, path)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	sort.Strings(docs)

	var blocks []block
	for _, doc := range docs {
		content, err := os.ReadFile(doc)
		if err != nil {
			return nil, err
		}
		rel, err := filepath.Rel(root, doc)
		if err != nil {
			rel = doc
		}
		lines := strings.Split(string(content), "\n")
		preambles := ""
		for i := 0; i < len(lines); i++ {
			m := fenceRe.FindStringSubmatch(lines[i])
			if m == nil || m[1] != "go" {
				continue
			}
			var body []string
			j := i + 1
			for ; j < len(lines); j++ {
				if fenceRe.MatchString(lines[j]) {
					break
				}
				body = append(body, lines[j])
			}
			fragment, snippet, preamble := markerBefore(lines, i)
			text := strings.Join(body, "\n")
			blocks = append(blocks, block{
				doc:      filepath.ToSlash(rel),
				line:     i + 1,
				body:     text,
				fragment: fragment,
				snippet:  snippet,
				preamble: preamble,
				before:   preambles,
			})
			if preamble {
				preambles = strings.TrimSpace(preambles + "\n" + text)
			}
			i = j
		}
	}
	return blocks, nil
}

// markerBefore returns the fragment reason or the snippet source named above
// the fence, whichever is there. It looks past blank lines so that a marker can
// sit above a sentence of prose, which is where a reader would put it.
func markerBefore(lines []string, fence int) (fragment, snippet string, preamble bool) {
	for i := fence - 1; i >= 0 && i >= fence-3; i-- {
		if strings.TrimSpace(lines[i]) == "" {
			continue
		}
		if m := fragmentRe.FindStringSubmatch(lines[i]); m != nil && m[1] != "" {
			return m[1], "", false
		}
		if m := snippetRe.FindStringSubmatch(lines[i]); m != nil {
			return "", m[1], false
		}
		if preambleRe.MatchString(lines[i]) {
			return "", "", true
		}
		return "", "", false
	}
	return "", "", false
}

// program turns a block into a compilable file.
func program(b block) (string, error) {
	if strings.HasPrefix(strings.TrimSpace(b.body), "package ") {
		return b.body, nil
	}

	text := b.body
	if b.before != "" && !strings.HasPrefix(strings.TrimSpace(b.body), "package ") {
		// What the page established above, so that a block can go on using the
		// names the page introduced rather than opening its stores again. The
		// preamble is a visible block on the page, so nothing a reader needs
		// is hidden from them to make this check pass.
		text = b.before + "\n" + b.body
	}
	imports, body := splitImports(text)
	if strings.TrimSpace(body) == "" && len(imports) > 0 {
		// A block that is only an import group, which several pages show above
		// the block that uses it. What can be checked is that the paths exist
		// and resolve from this repository, so they are imported blank.
		return importOnly(imports), nil
	}
	inferred, err := infer(body, imports)
	if err != nil {
		return "", err
	}

	signature, extra := params(body)
	if extra != "" && !strings.Contains(inferred, `"`+extra+`"`) {
		inferred = addImport(inferred, extra)
	}
	for _, candidate := range []string{
		"package docsblock\n\n" + inferred + "\n" + body + "\n",
		"package docsblock\n\n" + inferred + "\nfunc docsExample(" + signature + ") {\n" + body + "\n" + uses(body) + "}\n",
	} {
		if _, err := parser.ParseFile(token.NewFileSet(), "block.go", candidate, parser.SkipObjectResolution); err == nil {
			return candidate, nil
		}
	}
	// Neither wrapping parses. Report the error from the statement wrapping,
	// which is the one a prose snippet is, because its message is the more
	// useful of the two.
	_, err = parser.ParseFile(token.NewFileSet(), "block.go",
		"package docsblock\n\n"+inferred+"\nfunc docsExample("+signature+") {\n"+body+"\n"+uses(body)+"}\n", parser.SkipObjectResolution)
	return "", fmt.Errorf("does not parse as a package or as a function body: %w", err)
}

// params returns the parameter list the wrapping function takes, and the
// import that list needs.
//
// There is one, and it is context. Every call in this library takes a context
// and no page can show one without it, so a block that used a ctx it had not
// made would fail here and every page would answer by writing
// `ctx := context.Background()` above its interesting line. That is prose
// written for the compiler, and a reader skips it. So a block that uses a ctx
// it does not declare is compiled inside a function that has one, which is
// exactly the situation the block is describing: somewhere inside a request,
// with a context in hand.
//
// Nothing else is supplied. A block that uses a store it did not open is
// either edited to open one or marked a fragment, because which store it is,
// is the thing the page is about.
func params(body string) (signature, needs string) {
	if !regexp.MustCompile(`\bctx\b`).MatchString(body) {
		return "", ""
	}
	if bound(body)["ctx"] {
		return "", ""
	}
	return "ctx context.Context", "context"
}

// addImport puts one more path into a rendered import block.
func addImport(rendered, path string) string {
	if rendered == "" {
		return fmt.Sprintf("import %q\n", path)
	}
	return strings.Replace(rendered, "import (\n", fmt.Sprintf("import (\n\t%q\n", path), 1)
}

// uses returns a line referring to every name the block declares.
//
// Go refuses to compile a function with an unused local, and a documentation
// snippet usually declares one on purpose: "this is how you build the store"
// ends where the interesting part ends, and making the page use the store
// afterwards would be writing prose for the compiler. Referring to them here
// removes that one objection and keeps every other one, so a wrong argument
// count, a name that does not exist, a signature that changed and anything vet
// refuses still fail.
func uses(body string) string {
	// Only what the block declares at its own top level. A name bound inside a
	// closure or a loop is not in scope where these lines go, and referring to
	// it there is an undefined identifier rather than a use.
	var topLevel []string

	advance, finish := iter.Pull(strings.
		SplitSeq(body, "\n"))
	defer finish()
	for {
		line, available := advance()
		if !available {
			break
		}

		if line == "" || line[0] == ' ' || line[0] == '\t' {
			continue
		}
		// A declaration a keyword leads is scoped to that statement: the name
		// an `if x, ok := ...` binds is gone after the closing brace, and the
		// name a `for k := range ...` binds is gone after the loop.
		if word, _, _ := strings.Cut(line, " "); keywords[word] {
			continue
		}
		topLevel = append(topLevel, line)

	}
	finish()

	names := make([]string, 0, 8)
	for name := range declared(strings.Join(topLevel, "\n")) {
		names = append(names, name)
	}
	sort.Strings(names)
	var b strings.Builder
	for _, name := range names {
		// The address rather than the value, because a value use copies, and
		// copying a sync.Pool, a mutex or anything else carrying a noCopy is
		// something vet refuses. Taking the address is a use and copies
		// nothing.
		fmt.Fprintf(&b, "\t_ = &%s\n", name)
	}
	return b.String()
}

// importOnly renders a block that showed imports and nothing else.
func importOnly(imports map[string]string) string {
	paths := make([]string, 0, len(imports))
	for _, p := range imports {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	var b strings.Builder
	b.WriteString("package docsblock\n\nimport (\n")
	for _, p := range paths {
		fmt.Fprintf(&b, "\t_ %q\n", p)
	}
	b.WriteString(")\n")
	return b.String()
}

// splitImports takes the import lines a block shows off the front of it and
// returns them with the rest.
func splitImports(body string) (map[string]string, string) {
	imports := map[string]string{}
	lines := strings.Split(body, "\n")
	kept := make([]string, 0, len(lines))
	inGroup := false
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		switch {
		case trimmed == "import (":
			inGroup = true
			continue
		case inGroup && trimmed == ")":
			inGroup = false
			continue
		case inGroup && trimmed == "":
			continue
		}
		if m := importLine.FindStringSubmatch(line); m != nil && (inGroup || strings.HasPrefix(trimmed, "import ")) {
			alias := m[1]
			if alias == "" {
				alias = path(m[2])
			}
			imports[alias] = m[2]
			continue
		}
		kept = append(kept, line)
	}
	return imports, strings.Join(kept, "\n")
}

// bound returns the names the block declares itself.
//
// It is a set of regular expressions rather than a parse because the body is
// not yet a program: it has to be read before it can be wrapped, and it cannot
// be wrapped until its imports are known. Over-collecting is the safe
// direction: a name wrongly treated as local is a package the block then has to
// import explicitly, which is a clear message, while a name wrongly treated as
// a package is an import path invented for a variable.
// stripKeyword removes a keyword standing in front of a declaration, so that
// `if exister, ok := ...` binds exister and ok rather than binding nothing
// because the first word was "if".
func stripKeyword(list string) string {
	trimmed := strings.TrimLeft(list, " \t")
	for keyword := range keywords {
		if rest, ok := strings.CutPrefix(trimmed, keyword+" "); ok {
			return rest
		}
	}
	return list
}

// keywords are the Go keywords that can stand in front of a short declaration,
// so that `if err := f(); err != nil` does not bind a variable called "if".
var keywords = map[string]bool{
	"if": true, "for": true, "switch": true, "go": true, "defer": true,
	"select": true, "case": true, "return": true, "func": true,
}

func bound(body string) map[string]bool { return boundBy(body, true) }

// declared returns only the names a short or var declaration binds, leaving out
// function parameters and range variables. It is what a block's own top level
// holds, which is a smaller set than every name in scope anywhere in it.
func declared(body string) map[string]bool { return boundBy(body, false) }

func boundBy(body string, includeParams bool) map[string]bool {
	names := map[string]bool{}
	add := func(list string) {

		advance2, finish2 := iter.Pull(strings.
			SplitSeq(list, ","))
		defer finish2()
		for {
			part, available2 :=

				// A parameter carries its type; the name is the first word.
				advance2()
			if !available2 {
				break
			}

			part = strings.TrimSpace(part)

			if i := strings.IndexAny(part, " \t"); i >= 0 {
				part = part[:i]
			}
			// A keyword is what is left when the pattern matched a short
			// declaration inside a statement, as in `if err := f(); ...`.
			if part != "" && part != "_" && !keywords[part] {
				names[part] = true
			}

		}
		finish2()

	}
	res := []*regexp.Regexp{shortDeclRe, varDeclRe}
	if includeParams {
		res = append(res, rangeRe)
	}
	for _, re := range res {
		for _, m := range re.FindAllStringSubmatch(body, -1) {
			add(stripKeyword(m[1]))
		}
	}
	if includeParams {
		for _, m := range paramsRe.FindAllStringSubmatch(body, -1) {
			add(m[1])
		}
	}
	return names
}

// infer renders the import block, adding what the body's qualifiers need.
func infer(body string, shown map[string]string) (string, error) {
	needed := map[string]string{}
	maps.Copy(needed, shown)
	local := bound(body)
	var unknown []string
	for _, m := range qualifyRe.FindAllStringSubmatch(body, -1) {
		alias := m[1]
		if _, ok := needed[alias]; ok {
			continue
		}
		if local[alias] {
			continue
		}
		p, ok := known[alias]
		if !ok {
			unknown = append(unknown, alias)
			continue
		}
		needed[alias] = p
	}
	if len(unknown) > 0 {
		sort.Strings(unknown)
		return "", fmt.Errorf("uses %s, which this tool cannot resolve to an import path: "+
			"show the import in the block, or add the package to docsbuild's table",
			strings.Join(dedupe(unknown), ", "))
	}
	if len(needed) == 0 {
		return "", nil
	}

	aliases := make([]string, 0, len(needed))
	for alias := range needed {
		aliases = append(aliases, alias)
	}
	sort.Strings(aliases)

	var b strings.Builder
	b.WriteString("import (\n")
	for _, alias := range aliases {
		p := needed[alias]
		switch alias {
		case path(p):
			fmt.Fprintf(&b, "\t%q\n", p)
		default:
			fmt.Fprintf(&b, "\t%s %q\n", alias, p)
		}
	}
	b.WriteString(")\n")
	return b.String(), nil
}

// known maps a package qualifier to the import path the documentation means by
// it.
//
// Repository aliases cover the packages available to documentation snippets.
// The standard library entries are the ones the documentation actually reaches
// for; the table is deliberately not the whole standard library, because a
// qualifier that is not here is reported rather than guessed, and a page that
// wants one shows its import.
var known = map[string]string{
	// This repository.
	"iqkvs":      modulePath,
	"codec":      modulePath + "/codec",
	"dsn":        modulePath + "/dsn",
	"emulate":    modulePath + "/emulate",
	"kvtest":     modulePath + "/kvtest",
	"legacy":     modulePath + "/legacy",
	"memory":     modulePath + "/memory",
	"namespace":  modulePath + "/namespace",
	"null":       modulePath + "/null",
	"file":       modulePath + "/driver/file",
	"bbolt":      modulePath + "/driver/bbolt",
	"pebble":     modulePath + "/driver/pebble",
	"bigtable":   modulePath + "/driver/bigtable",
	"nats":       modulePath + "/driver/nats",
	"dynamodb":   modulePath + "/driver/dynamodb",
	"consul":     modulePath + "/driver/consul",
	"sqlite":     modulePath + "/driver/sqlite",
	"postgres":   modulePath + "/driver/postgres",
	"mysql":      modulePath + "/driver/mysql",
	"aead":       modulePath + "/codec/aead",
	"cbor":       modulePath + "/codec/cbor",
	"compress":   modulePath + "/codec/compress",
	"msgpack":    modulePath + "/codec/msgpack",
	"proto":      modulePath + "/codec/proto",
	"etcd":       modulePath + "/driver/etcd",
	"goredis":    modulePath + "/driver/goredis",
	"memcached":  modulePath + "/driver/memcached",
	"redis":      modulePath + "/driver/redis",
	"standard":   modulePath + "/drivers/standard",
	"breaker":    modulePath + "/middleware/breaker",
	"failover":   modulePath + "/middleware/failover",
	"loader":     modulePath + "/middleware/loader",
	"mirror":     modulePath + "/middleware/mirror",
	"otel":       modulePath + "/middleware/otel",
	"prometheus": modulePath + "/middleware/prometheus",
	"retry":      modulePath + "/middleware/retry",
	"sharded":    modulePath + "/middleware/sharded",
	// Aliases avoid collisions with instrumented package names.
	"kvslog":   modulePath + "/middleware/slog",
	"kvotel":   modulePath + "/middleware/otel",
	"kvprom":   modulePath + "/middleware/prometheus",
	"tiered":   modulePath + "/middleware/tiered",
	"validate": modulePath + "/middleware/validate",

	// The standard library, as far as the documentation uses it.
	"bytes":    "bytes",
	"context":  "context",
	"crypto":   "crypto",
	"encoding": "encoding",
	"errors":   "errors",
	"flag":     "flag",
	"fmt":      "fmt",
	"io":       "io",
	"iter":     "iter",
	"json":     "encoding/json",
	"log":      "log",
	"maps":     "maps",
	"math":     "math",
	"net":      "net",
	"os":       "os",
	"rand":     "math/rand/v2",
	"runtime":  "runtime",
	"slices":   "slices",
	"slog":     "log/slog",
	"sort":     "sort",
	"strconv":  "strconv",
	"strings":  "strings",
	"sync":     "sync",
	"testing":  "testing",
	"time":     "time",
}

// path returns the package name an import path ends in, which is the alias a
// block uses when it shows no explicit one. A path whose last element is a
// major version suffix uses the element before it, as the go tool does.
func path(p string) string {
	parts := strings.Split(p, "/")
	last := parts[len(parts)-1]
	if len(parts) > 1 && len(last) > 1 && last[0] == 'v' && last[1] >= '0' && last[1] <= '9' {
		last = parts[len(parts)-2]
	}
	return last
}

func dedupe(in []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range in {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

// generatedRe matches a path the compiler prints for a generated block. The go
// command writes it with the platform's separator, a backslash on Windows, and
// can leave a slash after the part it shortened, so either is accepted at
// each place.
var generatedRe = regexp.MustCompile(`docsbuildwork[/\\]b(\d+)[/\\]block\.go:(\d+)`)

// attribute rewrites the compiler's generated paths back into page references,
// so that a failure says which block of which page rather than naming a
// directory that has already been deleted by the time anybody reads it.
func attribute(out, work string, blocks []block) []string {
	var problems []string

	advance3, finish3 := iter.Pull(strings.
		SplitSeq(strings.TrimSpace(out), "\n"))
	defer finish3()
	for {
		line, available3 := advance3()
		if !available3 {
			break
		}

		if strings.TrimSpace(line) == "" {
			continue
		}
		line = generatedRe.ReplaceAllStringFunc(line, func(match string) string {
			m := generatedRe.FindStringSubmatch(match)
			index, err := strconv.Atoi(m[1])
			if err != nil || index >= len(blocks) {
				return match
			}
			b := blocks[index]
			return fmt.Sprintf("%s:%d (block line %s)", b.doc, b.line, m[2])
		})
		problems = append(problems, line)

	}
	finish3()

	return problems
}

func run(dir, name string, args ...string) (string, error) {
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// failed reports an error that stops the check and returns the exit status
// for it. It returns rather than exiting, so that check's deferred clean-up
// runs.
func failed(err error) int {
	fmt.Fprintln(os.Stderr, "docsbuild:", err)
	return 1
}
