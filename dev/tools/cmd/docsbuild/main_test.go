package main

import (
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
)

func TestAStatementBlockBecomesAFunctionBody(t *testing.T) {
	got, err := program(block{body: "store := memory.NewBalanced(memory.Config{})"})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"package docsblock",
		`"github.com/iqhive/iqkvs/memory"`,
		"func docsExample(",
		"_ = &store",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("the generated file has no %q:\n%s", want, got)
		}
	}
}

func TestADeclarationBlockBecomesAPackageBody(t *testing.T) {
	got, err := program(block{body: "type myStore struct{ iqkvs.Store }"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(got, "func docsExample") {
		t.Errorf("a type declaration was wrapped in a function:\n%s", got)
	}
	if !strings.Contains(got, `"github.com/iqhive/iqkvs"`) {
		t.Errorf("the import was not inferred:\n%s", got)
	}
}

func TestAWholeProgramIsUsedAsItIs(t *testing.T) {
	const src = "package main\n\nfunc main() {}\n"
	got, err := program(block{body: src})
	if err != nil {
		t.Fatal(err)
	}
	if got != src {
		t.Errorf("a block declaring its own package was rewritten:\n%s", got)
	}
}

func TestAContextIsSuppliedRatherThanDemanded(t *testing.T) {
	got, err := program(block{body: "store := memory.NewBalanced(memory.Config{})\nstore.Set(ctx, \"k\", nil)"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got, "func docsExample(ctx context.Context)") {
		t.Errorf("the block was not given a context:\n%s", got)
	}
	if !strings.Contains(got, `"context"`) {
		t.Errorf("the context import was not added:\n%s", got)
	}
}

func TestABlockThatMakesItsOwnContextDoesNotGetASecond(t *testing.T) {
	got, err := program(block{body: "ctx := context.Background()\nstore := memory.NewBalanced(memory.Config{})\nstore.Set(ctx, \"k\", nil)"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(got, "func docsExample(ctx") {
		t.Errorf("a block declaring its own ctx was given a parameter of the same name:\n%s", got)
	}
}

func TestALocalNameIsNotAnImport(t *testing.T) {
	// The bug this exists for: `store.Get` looks exactly like a package
	// qualifier, so the tool once reported every snippet as using a package
	// called store.
	if _, err := program(block{body: "store := memory.NewBalanced(memory.Config{})\nstore.Delete(ctx, \"k\")"}); err != nil {
		t.Errorf("a local name was taken for a package: %v", err)
	}
}

func TestAKeywordDoesNotBindAVariable(t *testing.T) {
	names := bound("if err := f(); err != nil {\n}")
	if names["if"] {
		t.Error("`if err :=` bound a variable called if")
	}
	if !names["err"] {
		t.Errorf("`if err :=` did not bind err: %v", names)
	}
}

func TestAStatementScopedNameIsNotReferredToAfterwards(t *testing.T) {
	// `exister` exists only inside the if. Referring to it after the closing
	// brace is an undefined identifier, which is what this once generated.
	got, err := program(block{body: "if exister, ok := store.(iqkvs.Exister); ok {\n\t_ = exister\n}"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(got, "\t_ = exister\n}\n") && strings.Count(got, "_ = &exister") > 1 {
		t.Errorf("a statement-scoped name was referred to after its statement:\n%s", got)
	}
}

func TestAnUnresolvableQualifierIsReportedRatherThanGuessed(t *testing.T) {
	_, err := program(block{body: "nosuchpackage.Thing()"})
	if err == nil {
		t.Fatal("an unknown package was accepted")
	}
	if !strings.Contains(err.Error(), "nosuchpackage") {
		t.Errorf("the error does not name the package: %v", err)
	}
}

func TestAnImportOnlyBlockIsCheckedForItsPaths(t *testing.T) {
	got, err := program(block{body: `import "github.com/iqhive/iqkvs/memory"`})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got, `_ "github.com/iqhive/iqkvs/memory"`) {
		t.Errorf("an import-only block was not turned into a blank import:\n%s", got)
	}
}

func TestThePreambleIsPrependedToLaterBlocks(t *testing.T) {
	got, err := program(block{
		before: "l1 := memory.NewBalanced(memory.Config{})",
		body:   "_ = l1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got, "l1 := memory.NewBalanced") {
		t.Errorf("the preamble was not prepended:\n%s", got)
	}
}

func TestMarkersAreReadFromTheLineAboveThroughBlankLines(t *testing.T) {
	lines := []string{
		"<!-- fragment: a reason -->",
		"",
		"```go",
	}
	fragment, snippet, preamble := markerBefore(lines, 2)
	if fragment != "a reason" || snippet != "" || preamble {
		t.Errorf("got (%q, %q, %v)", fragment, snippet, preamble)
	}

	lines = []string{"<!-- snippet:path/to/example.go#handler -->", "```go"}
	if _, snippet, _ := markerBefore(lines, 1); snippet != "path/to/example.go#handler" {
		t.Errorf("snippet marker read as %q", snippet)
	}

	lines = []string{"<!-- preamble -->", "", "```go"}
	if _, _, preamble := markerBefore(lines, 2); !preamble {
		t.Error("preamble marker not read")
	}

	lines = []string{"some prose", "```go"}
	if f, s, p := markerBefore(lines, 1); f != "" || s != "" || p {
		t.Errorf("prose was read as a marker: (%q, %q, %v)", f, s, p)
	}
}

func TestAFragmentMarkerWithNoReasonIsNotAMarker(t *testing.T) {
	// An exemption with no reason is a number that grows quietly, which is the
	// thing the reason exists to stop.
	lines := []string{"<!-- fragment: -->", "```go"}
	if f, _, _ := markerBefore(lines, 1); f != "" {
		t.Errorf("an empty reason was accepted: %q", f)
	}
}

// A compiler error names a generated block by the path the go command prints,
// which is relative to the development module and written with the
// platform's separator, so on Windows it reads docsbuildwork\b001\block.go.
// The go command can also leave a slash after the directory it shortened, when
// the compiler printed slashes. Each form has to come back as the page and
// line, because the generated path names a file the run has deleted.
func TestACompilerErrorIsReportedAgainstItsPage(t *testing.T) {
	blocks := []block{{doc: "docs/a.md", line: 3}, {doc: "docs/page.md", line: 11}}
	const want = "docs/page.md:11 (block line 4):15: undefined: nosuch"
	for _, line := range []string{
		"docsbuildwork/b001/block.go:4:15: undefined: nosuch",
		`docsbuildwork\b001\block.go:4:15: undefined: nosuch`,
		`docsbuildwork\b001/block.go:4:15: undefined: nosuch`,
	} {
		if got := attribute(line, "", blocks); len(got) != 1 || got[0] != want {
			t.Errorf("%q was reported as %q, want %q", line, got, want)
		}
	}
}

// The scratch package sits inside the development module, so one left behind
// is compiled by the next go vet or go test there. A write that failed after
// the first block was written used to exit past the clean-up and leave it.
func TestAFailedWriteLeavesNoScratchPackage(t *testing.T) {
	root := pageRoot(t)
	out, err := runChild(t, root, "fail")
	if err == nil {
		t.Errorf("a run whose second write failed exited zero:\n%s", out)
	}
	if !strings.Contains(string(out), "the disk is full") {
		t.Errorf("the run did not report the failed write:\n%s", out)
	}
	if _, err := os.Stat(filepath.Join(root, "dev", workDir)); !os.IsNotExist(err) {
		t.Errorf("a run whose write failed left its scratch package behind (%v):\n%s", err, out)
	}
}

// The same holds when a block's directory cannot be made, which is the other
// exit the clean-up used to be skipped by.
func TestAFailedDirectoryLeavesNoScratchPackage(t *testing.T) {
	root := pageRoot(t)
	out, err := runChild(t, root, "mkdir")
	if err == nil {
		t.Errorf("a run whose second block's directory could not be made exited zero:\n%s", out)
	}
	// os.MkdirAll reports a file standing where a directory goes as
	// syscall.ENOTDIR, and what that says is the platform's: "not a directory"
	// on Unix, and on Windows, where Go's ENOTDIR is ERROR_PATH_NOT_FOUND,
	// "The system cannot find the path specified." So the test asks for the
	// whole error, the operation and the directory with the platform's reason,
	// rather than for Unix's wording, which a Windows run never prints.
	want := (&fs.PathError{Op: "mkdir", Path: filepath.Join(root, "dev", workDir, "b001"), Err: syscall.ENOTDIR}).Error()
	if !strings.Contains(string(out), want) {
		t.Errorf("the run did not report the directory it could not make; want %q in:\n%s", want, out)
	}
	if _, err := os.Stat(filepath.Join(root, "dev", workDir)); !os.IsNotExist(err) {
		t.Errorf("a run whose directory could not be made left its scratch package behind (%v):\n%s", err, out)
	}
}

// A clean-up that cannot remove the scratch package leaves it where the next
// go vet or go test in the development module compiles it, and git ignores
// it, so the run has to say so and fail, whether the blocks compiled or not.
// The child holds on to each block once it is written, the way hold says,
// which stands in for anything else that stops a removal.
func TestARemovalThatFailsFailsTheRun(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("a directory's permissions do not stop root removing what is in it, and on Unix an open file stops nobody")
	}
	holdStopsARemoval(t)
	for _, c := range []struct {
		name, writes string
		// said is what the run has to have printed besides the removal.
		said string
	}{
		{"after a write that failed", "lock-then-fail", "the disk is full"},
		{"after the blocks compiled", "lock", "2 block(s) compiled and vetted"},
	} {
		c := c
		t.Run(c.name, func(t *testing.T) {
			root := pageRoot(t)
			out, err := runChild(t, root, c.writes)
			if err == nil {
				t.Errorf("a run that could not remove its scratch package exited zero:\n%s", out)
			}
			if !strings.Contains(string(out), c.said) {
				t.Errorf("the run did not get as far as the test needs; want %q in:\n%s", c.said, out)
			}
			if !strings.Contains(string(out), "could not remove the scratch package") {
				t.Errorf("the run did not report that its scratch package is still there:\n%s", out)
			}
		})
	}
}

// childRoot names the environment variable that makes the test binary run
// check over a root instead of running tests, and childWrites the one that
// says how its block writes behave; see TestMain and runChild.
const (
	childRoot   = "DOCSBUILD_TEST_ROOT"
	childWrites = "DOCSBUILD_TEST_WRITES"
)

// TestMain runs check in place of the tests when runChild started the binary,
// and exits with its status the way main does.
func TestMain(m *testing.M) {
	if root := os.Getenv(childRoot); root != "" {
		writeBlock = childWrite(os.Getenv(childWrites))
		os.Exit(check([]string{root}))
	}
	os.Exit(m.Run())
}

// childWrite returns the block write a child run uses. "fail" fails every
// write after the first. "lock" writes each block and then holds it, so that
// neither it nor its directory can be removed. "lock-then-fail" does both.
// "mkdir" writes the first block and then puts a file where the second
// block's directory goes, so that making it fails.
func childWrite(mode string) func(string, []byte, os.FileMode) error {
	writes := 0
	return func(name string, data []byte, perm os.FileMode) error {
		writes++
		if writes > 1 && strings.HasSuffix(mode, "fail") {
			return errors.New("the disk is full")
		}
		if err := os.WriteFile(name, data, perm); err != nil {
			return err
		}
		if strings.HasPrefix(mode, "lock") {
			release, err := hold(name)
			if err != nil {
				return err
			}
			held = append(held, release)
			return nil
		}
		if mode == "mkdir" && writes == 1 {
			return os.WriteFile(filepath.Join(filepath.Dir(filepath.Dir(name)), "b001"), nil, 0o600)
		}
		return nil
	}
}

// held keeps what a child run's hold calls returned until the child exits.
// Each refers to the file it opened, and an *os.File nothing refers to is
// closed when it is collected, which on Windows would let through the removal
// it was opened to stop.
var held []func()

// hold keeps the block file name, and the directory it is in, from being
// removed until the returned function is called, by the means each platform
// honours. Unix refuses to unlink anything from a directory its owner cannot
// write, so hold takes write permission away from the directory. Windows does
// not: os.Chmod sets only a directory's read-only attribute there, which
// protects nothing in it, and os.RemoveAll deletes past the attribute anyway.
// What Windows refuses is to delete a file while a handle is open on it that
// does not share delete access, which os.Open never shares, so hold also
// keeps the file open. Each platform is stopped by its own half and is not
// stopped by the other.
func hold(name string) (release func(), err error) {
	f, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	dir := filepath.Dir(name)
	if err := os.Chmod(dir, 0o500); err != nil {
		_ = f.Close()
		return nil, err
	}
	return func() {
		_ = f.Close()
		_ = os.Chmod(dir, 0o755)
	}, nil
}

// holdStopsARemoval fails the test unless hold keeps os.RemoveAll from
// removing a block on this platform. A hold that stops nothing makes the child
// run's clean-up succeed, and the run then rightly reports nothing, which
// reads as the tool failing to report a removal that failed. That is how
// taking write permission away, all this test once did, read on Windows.
func holdStopsARemoval(t *testing.T) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "b000")
	name := filepath.Join(dir, "block.go")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(name, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	release, err := hold(name)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if err := os.RemoveAll(dir); err == nil {
		t.Fatalf("on %s, holding a block does not stop its removal, so this test cannot make a run's clean-up fail", runtime.GOOS)
	}
}

// runChild runs check over root in a child process of the test binary, with
// block writes behaving as writes names, and returns what it printed and how
// it exited. It is a child because an exit that skips a deferred clean-up is
// only visible from outside the process that took it.
func runChild(t *testing.T, root, writes string) ([]byte, error) {
	t.Helper()
	cmd := exec.Command(os.Args[0])
	// The root is outside the repository's workspace, and its development
	// module is the one pageRoot writes.
	cmd.Env = append(os.Environ(), childRoot+"="+root, childWrites+"="+writes, "GOWORK=off")
	return cmd.CombinedOutput()
}

// pageRoot returns a root holding one page of two blocks that are programs
// and a development module with nothing in it, which the blocks compile in.
// Its clean-up gives back any write permission a child run took away, so that
// the temporary directory can be removed; the files a child held open were
// closed when it exited.
func pageRoot(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	t.Cleanup(func() {
		_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err == nil && d.IsDir() {
				_ = os.Chmod(path, 0o755)
			}
			return nil
		})
	})
	page := "# A page\n\n```go\npackage main\n\nfunc main() {}\n```\n\n" +
		"```go\npackage main\n\nfunc main() {}\n```\n"
	for name, content := range map[string]string{
		filepath.Join("docs", "page.md"): page,
		filepath.Join("dev", "go.mod"):   "module docsbuildtest\n",
	} {
		if err := os.MkdirAll(filepath.Join(root, filepath.Dir(name)), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return root
}
