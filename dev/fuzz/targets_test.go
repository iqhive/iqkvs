package fuzz_test

import (
	"bufio"
	"bytes"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

// notCampaigned are the fuzz targets deliberately left out of targets.txt, by
// directory relative to the repository root and name, each with its reason. A
// target is in the campaign unless it is here.
func notCampaigned() map[string]string {
	return map[string]string{
		"examples/driver-skeleton/skeleton FuzzConfig": "the example a driver author copies, which shows the shape of a configuration target and has no parser of its own to find anything in",
	}
}

// TestEveryFuzzTargetIsCampaigned fails when a fuzz target in the repository is
// not in dev/fuzz/targets.txt, and when a line there names a target the
// repository does not have.
//
// The campaign runs the list and nothing else, and seventeen targets once sat
// in the repository for weeks without a second of campaign time because nobody
// added them: the list is written by hand and nothing held it to the tree. The
// other direction matters as much. A binary asked to fuzz a name it does not
// have says so and exits cleanly, so a line left behind by a rename was
// recorded as a clean target every night.
func TestEveryFuzzTargetIsCampaigned(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	listed := campaigned(t, filepath.Join(root, "dev", "fuzz", "targets.txt"))
	found := fuzzTargets(t, root)
	if len(found) == 0 {
		t.Fatal("no fuzz target was found at all, so the walk looked in the wrong place")
	}
	for _, problem := range campaignProblems(found, listed, notCampaigned()) {
		t.Error(problem)
	}
}

// fuzzTargets walks the repository for fuzz targets, as "directory Target"
// keys with the directory relative to the root. It reads every file whose name
// ends in _test.go outside testdata and hidden directories, including one the
// go command would leave out of its package, for its build constraints or for
// a name that starts with _ or a dot.
func fuzzTargets(t *testing.T, root string) map[string]bool {
	t.Helper()
	found := map[string]bool{}
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			// testdata holds fixtures, including a driver the driver checker
			// is tested against, and hidden directories hold nothing of ours.
			if d.Name() == "testdata" || (path != root && strings.HasPrefix(d.Name(), ".")) {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, "_test.go") {
			return nil
		}
		src, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		// Every fuzz target's name has this in it, and most test files do not.
		if !bytes.Contains(src, []byte("Fuzz")) {
			return nil
		}
		names, err := fuzzTargetsIn(path, src)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, filepath.Dir(path))
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		for _, name := range names {
			found[rel+" "+name] = true
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return found
}

// fuzzTargetsIn returns the fuzz targets a test file declares, by the rule the
// go command lists them by (cmd/go/internal/load): a function, not a method,
// named Fuzz or Fuzz followed by anything but a lower-case letter, with no
// type parameters, no results, and one parameter, named or not, of type *F or
// *<package>.F. The go command does not check which package that is, because
// it does not know how the file imported testing, and neither does this.
//
// A function with such a name and any other signature makes the go command
// refuse to set up the package, so leaving it out here hides nothing the build
// does not report. The regular expression this replaces would have missed a
// target with an unnamed parameter, one written against testing imported
// under another name, and one whose parameters are written over several
// lines, and it took Fuzzy for a target, which the go command does not.
func fuzzTargetsIn(path string, src []byte) ([]string, error) {
	file, err := parser.ParseFile(token.NewFileSet(), path, src, parser.SkipObjectResolution)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Recv != nil || !fuzzName(fn.Name.Name) || !takesOnlyF(fn.Type) {
			continue
		}
		names = append(names, fn.Name.Name)
	}
	return names, nil
}

// fuzzName reports whether the go command takes a function of this name for a
// fuzz target.
func fuzzName(name string) bool {
	rest, ok := strings.CutPrefix(name, "Fuzz")
	if !ok {
		return false
	}
	first, _ := utf8.DecodeRuneInString(rest)
	return rest == "" || !unicode.IsLower(first)
}

// takesOnlyF reports whether a function has the signature the go command
// requires of a fuzz target.
func takesOnlyF(ft *ast.FuncType) bool {
	if ft.TypeParams.NumFields() > 0 || ft.Results.NumFields() > 0 ||
		len(ft.Params.List) != 1 || len(ft.Params.List[0].Names) > 1 {
		return false
	}
	star, ok := ft.Params.List[0].Type.(*ast.StarExpr)
	if !ok {
		return false
	}
	switch x := star.X.(type) {
	case *ast.Ident:
		return x.Name == "F"
	case *ast.SelectorExpr:
		return x.Sel.Name == "F"
	}
	return false
}

// campaignProblems compares the fuzz targets in the tree with the list and the
// exemptions, both ways, and says what is wrong with each that disagrees.
func campaignProblems(found, listed map[string]bool, skip map[string]string) []string {
	var problems []string
	for _, key := range slices.Sorted(maps.Keys(found)) {
		if listed[key] || skip[key] != "" {
			continue
		}
		dir, name, _ := strings.Cut(key, " ")
		problems = append(problems, fmt.Sprintf("%s in %s is not in dev/fuzz/targets.txt, so no campaign runs it; "+
			"add it with a share, or to notCampaigned with a reason", name, dir))
	}
	// A campaign that selects such a line records it as failed. When only the
	// target was renamed, the package's binary says it has nothing to fuzz; when
	// the package's directory is gone, the package cannot be listed, and nothing
	// is built or run.
	for _, key := range slices.Sorted(maps.Keys(listed)) {
		if found[key] {
			continue
		}
		dir, name, _ := strings.Cut(key, " ")
		problems = append(problems, fmt.Sprintf("dev/fuzz/targets.txt names %s in %s, which is not a fuzz target in "+
			"the repository, so a campaign that selects it records it as failed; remove the line or rename it", name, dir))
	}
	for _, key := range slices.Sorted(maps.Keys(skip)) {
		if !found[key] {
			problems = append(problems, fmt.Sprintf("notCampaigned exempts %s, which is not a fuzz target in the repository", key))
		}
		if listed[key] {
			problems = append(problems, key+" is both campaigned and exempted")
		}
	}
	return problems
}

// TestTheListIsHeldToTheTreeBothWays is the comparison on a tree small enough
// to say what it must find.
func TestTheListIsHeldToTheTreeBothWays(t *testing.T) {
	found := map[string]bool{"a FuzzKept": true, "a FuzzNew": true, "b FuzzExempt": true}
	listed := map[string]bool{"a FuzzKept": true, "a FuzzRenamedAway": true}
	skip := map[string]string{"b FuzzExempt": "a reason", "b FuzzDeleted": "a reason"}

	got := strings.Join(campaignProblems(found, listed, skip), "\n")
	for _, want := range []string{
		"FuzzNew in a is not in dev/fuzz/targets.txt",
		"dev/fuzz/targets.txt names FuzzRenamedAway in a, which is not a fuzz target in the repository, " +
			"so a campaign that selects it records it as failed",
		"notCampaigned exempts b FuzzDeleted, which is not a fuzz target",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("the comparison did not say %q; it said:\n%s", want, got)
		}
	}
	if strings.Contains(got, "FuzzKept") || strings.Contains(got, "FuzzExempt") {
		t.Errorf("the comparison complained about a target that is where it should be:\n%s", got)
	}
}

// TestAFuzzTargetIsFoundAsTheGoCommandListsIt holds the rule the walk finds
// fuzz targets by to the go command, on a test file with one function of each
// shape below: it writes the file into a module of its own and compares what
// the walk finds there with what `go test -list` lists. vet is off, because it
// refuses to build a package with a function called Fuzzy, and what is held
// here is that the go command does not list one.
//
// The signatures the go command refuses to set up a package for are held to
// the walk alone, which leaves each of them out.
func TestAFuzzTargetIsFoundAsTheGoCommandListsIt(t *testing.T) {
	const src = `package shapes

import (
	"testing"
	. "testing"
	tt "testing"
)

type s struct{}

func FuzzNamed(f *testing.F)       {}
func FuzzOtherName(ff *testing.F)  {}
func FuzzBlank(_ *testing.F)       {}
func Fuzz(f *testing.F)            {}
func FuzzUnnamed(*testing.F)       {}
func FuzzRenamedImport(f *tt.F)    {}
func Fuzz_underscore(f *testing.F) {}
func Fuzz0(f *testing.F)           {}
func FuzzÉ(f *testing.F)           {}
func FuzzDot(f *F)                 {}
func Fuzzé(f *testing.F)           {}
func FuzzWrapped(
	f *testing.F,
) {
}

func Fuzzy(f *testing.F)          {}
func fuzzHelper(f *testing.F)     {}
func (s) FuzzMethod(f *testing.F) {}
`
	want := []string{
		"Fuzz", "Fuzz0", "FuzzBlank", "FuzzDot", "FuzzNamed", "FuzzOtherName", "FuzzRenamedImport",
		"FuzzUnnamed", "FuzzWrapped", "Fuzz_underscore", "FuzzÉ",
	}
	got, err := fuzzTargetsIn("shapes_test.go", []byte(src))
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Errorf("the walk found %q, want %q", got, want)
	}

	goCmd, err := exec.LookPath("go")
	if err != nil {
		t.Skip("no go command on this machine to hold the walk to")
	}
	dir := t.TempDir()
	for name, content := range map[string]string{
		"go.mod":         "module example.com/shapes\n\ngo 1.24\n",
		"shapes.go":      "package shapes\n",
		"shapes_test.go": src,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.CommandContext(t.Context(), goCmd, "test", "-list", ".", "-vet=off", ".")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go test -list failed: %v\n%s", err, out)
	}
	var listed []string
	for line := range strings.SplitSeq(string(out), "\n") {
		if strings.HasPrefix(line, "Fuzz") {
			listed = append(listed, line)
		}
	}
	slices.Sort(listed)
	if !slices.Equal(got, listed) {
		t.Errorf("the walk found %q, and the go command lists %q", got, listed)
	}

	// The go command refuses to set up a package with one of these, saying
	// that its signature is wrong.
	for _, fn := range []string{
		"func FuzzT(t *testing.T) {}",
		"func FuzzTwo(f, g *testing.F) {}",
		"func FuzzMore(f *testing.F, n int) {}",
		"func FuzzResult(f *testing.F) error { return nil }",
		"func FuzzValue(f testing.F) {}",
		"func FuzzGeneric[T any](f *testing.F) {}",
	} {
		got, err := fuzzTargetsIn("refused_test.go", []byte("package shapes\n\n"+fn+"\n"))
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 0 {
			t.Errorf("the walk found %q in %s", got, fn)
		}
	}
}

// campaigned reads targets.txt into a set of "directory Target" keys, and
// fails t for every line whose flags the runners would not act on as written.
func campaigned(t *testing.T, path string) map[string]bool {
	t.Helper()
	out, problems, err := campaignLines(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range problems {
		t.Error(p)
	}
	return out
}

// campaignLines reads targets.txt into a set of "directory Target" keys, and
// says what is wrong with each line whose flags the runners would not act on
// as written: a flag knownFlag refuses, or more than one procs flag, of which
// fuzz_procs acts only on the last.
func campaignLines(path string) (map[string]bool, []string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	out := map[string]bool{}
	var problems []string
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < 3 || strings.HasPrefix(fields[0], "#") {
			continue
		}
		dir := strings.TrimPrefix(fields[0], "./")
		if dir == "" {
			dir = "."
		}
		procs := 0
		for _, flag := range fields[3:] {
			if !knownFlag(flag) {
				problems = append(problems, fmt.Sprintf("%s %s has the flag %q, which the runners do not act on as written; "+
					"the flags are race and procs=N, with N a whole number from 1 to 2^53", fields[0], fields[1], flag))
			}
			if strings.HasPrefix(flag, "procs=") {
				procs++
			}
		}
		if procs > 1 {
			problems = append(problems, fmt.Sprintf("%s %s has %d procs flags, and fuzz_procs acts only on the last", fields[0], fields[1], procs))
		}
		out[dir+" "+fields[1]] = true
	}
	return out, problems, sc.Err()
}

// TestALineIsRefusedUnlessTheRunnersActOnEveryFlag holds campaignLines to the
// lines it must refuse and to those it must not: a tab between two flags
// separates them for fuzz_race and fuzz_procs as a space does, and a line with
// two procs flags gives its workers only the last one's processors.
func TestALineIsRefusedUnlessTheRunnersActOnEveryFlag(t *testing.T) {
	path := filepath.Join(t.TempDir(), "targets.txt")
	list := "# a comment\n" +
		"./a FuzzSpaced 1 race procs=3\n" +
		"./a FuzzTabbed 1 race\tprocs=3\n" +
		"./b FuzzTwoProcs 1 procs=2 procs=4\n" +
		"./b FuzzProcsBesideRace 1 procs=2 race procs=4\n" +
		"./c FuzzMisspelt 1 proc=3\n"
	if err := os.WriteFile(path, []byte(list), 0o600); err != nil {
		t.Fatal(err)
	}
	listed, problems, err := campaignLines(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 5 {
		t.Errorf("read %d targets from five lines: %v", len(listed), listed)
	}
	for _, c := range []struct {
		target string
		want   string // what the problem must say, or "" for none
	}{
		{"FuzzSpaced", ""},
		{"FuzzTabbed", ""},
		{"FuzzTwoProcs", "has 2 procs flags"},
		{"FuzzProcsBesideRace", "has 2 procs flags"},
		{"FuzzMisspelt", `the flag "proc=3"`},
	} {
		var said []string
		for _, p := range problems {
			if strings.Contains(p, " "+c.target+" ") {
				said = append(said, p)
			}
		}
		switch {
		case c.want == "" && len(said) > 0:
			t.Errorf("%s was refused: %q", c.target, said)
		case c.want != "" && (len(said) != 1 || !strings.Contains(said[0], c.want)):
			t.Errorf("%s was refused with %q, want one problem saying %q", c.target, said, c.want)
		}
	}
}

// maxProcs is the most processors targets.txt can give a worker. fuzz_procs in
// lib.sh reads the number in awk, as a double, which holds every whole number
// up to 2^53 and not every one past it.
const maxProcs = 1 << 53

// knownFlag reports whether a flag in targets.txt is one the runners act on as
// written: race, which campaign.sh reads, or procs=N, which fuzz_procs in
// lib.sh reads, with N in decimal digits, leading zeros allowed, from 1 to
// maxProcs. fuzz_procs gives a worker one processor for procs=0 and for a
// procs flag it cannot read as a number, and can read a number past maxProcs
// as another number. A misspelt flag would be read by neither runner and would
// say nothing: a target marked "proc=3" would run its workers at one processor
// and look as though it had asked for three.
func knownFlag(flag string) bool {
	if flag == "race" {
		return true
	}
	n, ok := strings.CutPrefix(flag, "procs=")
	if !ok {
		return false
	}
	// In base 10, ParseUint takes decimal digits and nothing else.
	procs, err := strconv.ParseUint(n, 10, 64)
	return err == nil && procs >= 1 && procs <= maxProcs
}

// TestAFlagIsKnownWhenTheRunnersActOnIt holds knownFlag to the runners. For
// every flag below that starts procs=, it writes a targets.txt with a line
// carrying the flag beside a copy of lib.sh, and asks fuzz_procs how many
// processors the line gives each worker: knownFlag must accept the flag
// exactly when that is the number the flag says. The other flags are held to
// the answers below alone: race is read by campaign.sh, not by lib.sh, and
// neither runner reads the rest.
func TestAFlagIsKnownWhenTheRunnersActOnIt(t *testing.T) {
	cases := []struct {
		flag string
		want bool
	}{
		{"race", true},
		{"procs=3", true},
		{"procs=1", true},
		{"procs=16", true},
		// fuzz_procs reads the number, so leading zeros say what they seem to.
		{"procs=03", true},
		{"procs=003", true},
		{"procs=9007199254740992", true},
		// fuzz_procs gives one processor for these whatever they say.
		{"procs=0", false},
		{"procs=00", false},
		{"procs=", false},
		{"procs=+3", false},
		{"procs=-3", false},
		{"procs=3x", false},
		{"proc=3", false},
		{"Procs=3", false},
		{"Race", false},
		// And it reads these as other numbers than the ones they say.
		{"procs=9007199254740993", false},
		{"procs=9223372036854775807", false},
		{"procs=99999999999999999999", false},
	}
	for _, c := range cases {
		if got := knownFlag(c.flag); got != c.want {
			t.Errorf("knownFlag(%q) = %v, want %v", c.flag, got, c.want)
		}
	}

	if runtime.GOOS == "windows" {
		t.Skip("the fuzz runners are bash scripts and are run on Linux and macOS")
	}
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("no bash on this machine, so there is no runner to hold knownFlag to")
	}
	root := t.TempDir()
	libSrc, err := os.ReadFile("lib.sh")
	if err != nil {
		t.Fatal(err)
	}
	var list strings.Builder
	var procsFlags, targets []string
	for i, c := range cases {
		if !strings.HasPrefix(c.flag, "procs=") {
			continue
		}
		target := "FuzzFlag" + strconv.Itoa(i)
		fmt.Fprintf(&list, "./pkg %s 1 %s\n", target, c.flag)
		procsFlags = append(procsFlags, c.flag)
		targets = append(targets, target)
	}
	for name, content := range map[string][]byte{
		filepath.Join("dev", "fuzz", "lib.sh"):      libSrc,
		filepath.Join("dev", "fuzz", "targets.txt"): []byte(list.String()),
		filepath.Join("pkg", "p.go"):                []byte("package pkg\n"),
	} {
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	script := `. "$0" && dir="$1" && shift && for target in "$@"; do fuzz_procs "$dir" "$target"; done`
	args := append([]string{"-c", script, filepath.Join(root, "dev", "fuzz", "lib.sh"), filepath.Join(root, "pkg")}, targets...)
	cmd := exec.CommandContext(t.Context(), bash, args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("fuzz_procs failed: %v\n%s", err, out)
	}
	given := strings.Split(strings.TrimSpace(string(out)), "\n")
	if len(given) != len(procsFlags) {
		t.Fatalf("fuzz_procs answered %d times for %d flags:\n%s", len(given), len(procsFlags), out)
	}
	for i, flag := range procsFlags {
		// The number the flag says, written as fuzz_procs prints a number.
		n := strings.TrimPrefix(flag, "procs=")
		says := strings.TrimLeft(n, "0")
		if says == "" && n != "" {
			says = "0"
		}
		if acted := given[i] == says; knownFlag(flag) != acted {
			t.Errorf("fuzz_procs gives each worker %s processors for %q, and knownFlag says %v", given[i], flag, knownFlag(flag))
		}
	}
}
