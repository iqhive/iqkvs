package wordsize_test

import (
	"bufio"
	"bytes"
	"go/build/constraint"
	"go/types"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/internal/sequtil"
	"github.com/iqhive/iqkvs/internal/stringutil"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// knownArch is every GOARCH value the go command recognises, as go/build's own
// list (internal/syslist) gives them. A build constraint may name any of them;
// the go command builds for a subset, which `go tool dist list` prints.
var knownArch = []string{
	"386", "amd64", "amd64p32", "arm", "armbe", "arm64", "arm64be", "loong64",
	"mips", "mipsle", "mips64", "mips64le", "mips64p32", "mips64p32le",
	"ppc", "ppc64", "ppc64le", "riscv", "riscv64", "s390", "s390x",
	"sparc", "sparc64", "wasm",
}

// intSize is the size of an int on arch, in bytes, as the gc compiler lays one
// out, or gccgo for an architecture gc does not build for.
func intSize(t *testing.T, arch string) int64 {
	t.Helper()
	sizes := types.SizesFor("gc", arch)
	if sizes == nil {
		sizes = types.SizesFor("gccgo", arch)
	}
	if sizes == nil {
		t.Fatalf("go/types knows no sizes for %s", arch)
	}
	return sizes.Sizeof(types.Typ[types.Int])
}

// The refusal is built on every architecture whose int is 32 bits and on no
// other. One it missed would build, or fail with the constant overflows the
// refusal exists to stand in front of; one it wrongly named would refuse a
// platform the library supports.
func TestTheRefusalIsBuiltForEvery32BitArchitectureAndNoOther(t *testing.T) {
	src, err := os.ReadFile("requires64bit.go")
	if err != nil {
		t.Fatal(err)
	}
	var expr constraint.Expr
	scanner := bufio.NewScanner(bytes.NewReader(src))
	for scanner.Scan() {
		if line := scanner.Text(); constraint.IsGoBuild(line) {
			if expr, err = constraint.Parse(line); err != nil {
				t.Fatal(err)
			}
			break
		}
	}
	if expr == nil {
		t.Fatal("requires64bit.go has no //go:build line, so it is built everywhere and refuses every platform")
	}
	if !strings.Contains(string(src), "iqkvs_requires_a_64_bit_platform") {
		t.Fatal("requires64bit.go no longer names iqkvs_requires_a_64_bit_platform, which is the error a 32-bit build shows")
	}
	for _, arch := range knownArch {
		is32 := intSize(t, arch) == 4
		built := expr.Eval(func(tag string) bool { return tag == arch })
		switch {
		case is32 && !built:
			t.Errorf("%s has a 32-bit int and the refusal is not built for it", arch)
		case !is32 && built:
			t.Errorf("%s has a 64-bit int and the refusal is built for it, which refuses a supported platform", arch)
		}
	}
}

// Every architecture the go command builds for is one the test above judges,
// so a new 32-bit port is refused from the release that adds it.
func TestEveryPortIsJudged(t *testing.T) {
	gobin, err := exec.LookPath("go")
	if err != nil {
		t.Skip("no go command to list the ports with")
	}
	out, err := exec.CommandContext(testutil.CleanupContext(t), gobin, "tool", "dist", "list").Output()
	if err != nil {
		t.Fatalf("go tool dist list: %v", err)
	}

	advance, finish := sequtil.Pull(stringutil.
		FieldsSeq(string(out)))
	defer finish()
	for {
		port, available := advance()
		if !available {
			break
		}

		_, arch, ok := strings.Cut(port, "/")
		if !ok {
			t.Fatalf("go tool dist list printed %q, which is not a GOOS/GOARCH pair", port)
		}
		if !slices.Contains(knownArch, arch) {
			t.Errorf("the go command builds for %s, which knownArch does not list, so nothing says whether "+
				"the refusal should be built for it", port)
		}

	}
	finish()

}
