// Command crossbuild builds every released module for every platform this
// repository claims to build for.
//
// It exists because the claim was not being checked anywhere a contributor
// could see. The cross-build workflow held the platform list inline in a shell
// loop, nothing local ran it, and from the commit that added driver/etcd it was
// failing: that driver's client library reaches syscall.Flock and
// syscall.UnixRights through go.etcd.io/etcd/client/pkg/v3/fileutil and
// github.com/coreos/go-systemd, and neither exists on wasm.
//
// A module that cannot build on a platform is not always a defect. It is a
// defect when it is this repository's code, and a fact about somebody else's
// library when it is not, so the exemptions below name the module, the
// platform and the reason, and a stale exemption fails: if a module this tool
// is told to skip now builds, the reason has gone and the entry should go with
// it.
//
// It also holds the other half of the claim: the library is 64-bit only
// and a 32-bit build of any released module must fail, first and
// only with the refusal internal/wordsize makes, "undefined:
// iqkvs_requires_a_64_bit_platform". A 32-bit build that succeeds has reached a
// package that does not import the refusal, and one that fails with another
// error of this repository's shows a user a constant overflow beside the
// reason, or before it, which is what every 32-bit build did before the
// refusal existed.
//
// Usage:
//
//	go run ./dev/tools/cmd/crossbuild                       # every platform
//	go run ./dev/tools/cmd/crossbuild -goos js -goarch wasm # one of them
package main

import (
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
)

// platforms is the build-only matrix. The cross-build workflow runs this tool
// through make cross-check, as a contributor does, so the list lives here and
// the two cannot drift apart.
//
// linux/amd64 is absent because every other check already builds it.
//
// linux/s390x is here as a build although the big-endian workflow runs the
// tests there under emulation, which is the stronger check and runs only when
// the code it guards changes, weekly and on a release. Installing the emulator
// changes the machine rather than the checkout, so a contributor cannot run
// that job, and a build is the part of it they can have: it catches a
// dependency that will not compile for a big-endian target, which is the
// failure that would otherwise reach them from CI.
var platforms = []struct{ goos, goarch string }{
	{"linux", "s390x"},
	{"js", "wasm"},
	{"wasip1", "wasm"},
	{"freebsd", "amd64"},
	{"linux", "arm64"},
	{"linux", "ppc64"},
	{"windows", "arm64"},
}

// refused is the 32-bit platforms, where every released module must fail to
// build with the refusal and nothing else of this repository's. They stand in
// for the GOARCH=386 compile and test the design once asked for: the
// word size is decided rather than tested, and what is held here is
// that a user who tries anyway is told so. 386 and arm are the two 32-bit ports
// anybody still deploys; internal/wordsize's own test holds its build
// constraint to every 32-bit GOARCH the go command knows.
var refused = []struct{ goos, goarch string }{
	{"linux", "386"},
	{"linux", "arm"},
}

// refusal is the compiler's error for internal/wordsize's 32-bit file, and
// wordsizePackage the package it is reported under.
const (
	refusal         = "undefined: iqkvs_requires_a_64_bit_platform"
	wordsizePackage = "github.com/iqhive/iqkvs/internal/wordsize"
)

// exempt names a module that cannot be built for a platform, and why.
//
// The reason is the point. An exemption with no reason is indistinguishable
// from a defect somebody stopped looking at.
var exempt = map[string]map[string]string{
	"./driver/etcd": {
		"js/wasm": "go.etcd.io/etcd/client/pkg/v3/fileutil reaches syscall.Flock and " +
			"github.com/coreos/go-systemd reaches syscall.UnixRights; wasm has neither, " +
			"and an etcd client that cannot dial is of no use on that platform anyway",
		"wasip1/wasm": "the same two symbols as js/wasm: wasip1 has no Flock and no UnixRights",
	},
	"./driver/bbolt": {
		"js/wasm": "bbolt declares no maximum allocation size for wasm: go.etcd.io/bbolt/internal/common " +
			"sizes an array by MaxAllocSize, which only its per-architecture files define, and none of " +
			"them is wasm. A single-file database also needs mmap and flock, which neither wasm " +
			"target has",
		"wasip1/wasm": "the same undefined MaxAllocSize in go.etcd.io/bbolt/internal/common, for the same reason",
	},
	"./driver/consul": {
		"js/wasm": "the Consul client imports github.com/armon/go-metrics, whose const_unix.go names " +
			"syscall.SIGUSR1, which js/wasm does not define",
	},
	"./driver/pebble": {
		"js/wasm": "Pebble declares no maximum array length for wasm: " +
			"github.com/cockroachdb/pebble/v2/internal/rawalloc sizes an array by maxArrayLen, which only " +
			"its per-architecture files define, and none of them is wasm",
		"wasip1/wasm": "the same undefined maxArrayLen in github.com/cockroachdb/pebble/v2/internal/rawalloc",
	},
	"./cmd/iqkvsctl": {
		"js/wasm": "the tool is a consumer of the bundle, so it links every shipped driver and " +
			"inherits driver/etcd's two symbols exactly: syscall.Flock through " +
			"go.etcd.io/etcd/client/pkg/v3/fileutil and syscall.UnixRights through " +
			"github.com/coreos/go-systemd. An operator tool for a platform with no processes " +
			"and no terminal is of no use anyway",
		"wasip1/wasm": "the same two symbols as js/wasm, inherited from driver/etcd for the same reason",
	},
	"./drivers/standard": {
		"js/wasm": "the bundle links every shipped driver, so it inherits driver/etcd's two " +
			"symbols exactly: syscall.Flock through go.etcd.io/etcd/client/pkg/v3/fileutil and " +
			"syscall.UnixRights through github.com/coreos/go-systemd. A bundle is the union of " +
			"its members' constraints and this is the union showing",
		"wasip1/wasm": "the same two symbols as js/wasm, inherited from driver/etcd for the same reason",
	},
}

func main() {
	var goos, goarch string
	flag.StringVar(&goos, "goos", "", "build for this GOOS only")
	flag.StringVar(&goarch, "goarch", "", "build for this GOARCH only")
	flag.Parse()

	root := "."
	if flag.NArg() > 0 {
		root = flag.Arg(0)
	}

	if (goos == "") != (goarch == "") {
		fatal(errors.New("-goos and -goarch are given together or not at all"))
	}

	want, refuse := platforms, refused
	if goos != "" {
		want, refuse = nil, nil
		for _, p := range platforms {
			if p.goos == goos && p.goarch == goarch {
				want = append(want, p)
			}
		}
		for _, p := range refused {
			if p.goos == goos && p.goarch == goarch {
				refuse = append(refuse, p)
			}
		}
		if want == nil && refuse == nil {
			fatal(fmt.Errorf("%s/%s is not in this repository's platform list; add it here if it should be",
				goos, goarch))
		}
	}

	mods, err := modules(root)
	if err != nil {
		fatal(err)
	}

	var failures, stale []string
	for _, p := range want {
		key := p.goos + "/" + p.goarch
		for _, mod := range mods {
			reason, skipped := exempt[mod][key]
			out, berr := build(root, mod, p.goos, p.goarch)

			switch {
			case skipped && berr == nil:
				stale = append(stale, fmt.Sprintf("%s on %s builds, and is exempted for %q",
					mod, key, reason))
			case skipped:
				fmt.Printf("  skip %s %s: %s\n", key, mod, reason)
			case berr != nil:
				failures = append(failures, fmt.Sprintf("%s on %s:\n%s", mod, key, indent(out)))
			default:
				fmt.Printf("    ok %s %s\n", key, mod)
			}
		}
	}

	for _, p := range refuse {
		key := p.goos + "/" + p.goarch
		for _, mod := range mods {
			out, berr := build(root, mod, p.goos, p.goarch)
			if why := judgeRefusal(out, berr); why != "" {
				failures = append(failures, fmt.Sprintf("%s on %s %s:\n%s", mod, key, why, indent(out)))
				continue
			}
			fmt.Printf("refused %s %s\n", key, mod)
		}
	}

	for _, s := range stale {
		fmt.Fprintf(os.Stderr, "crossbuild: stale exemption: %s\n", s)
	}
	for _, f := range failures {
		fmt.Fprintf(os.Stderr, "crossbuild: %s\n", f)
	}
	if len(stale) > 0 || len(failures) > 0 {
		fmt.Fprintf(os.Stderr, "\ncrossbuild: %d failure(s), %d stale exemption(s).\n"+
			"A module that cannot build on a platform is exempted in this tool with the\n"+
			"reason, and an exemption whose module now builds is removed. On a 32-bit\n"+
			"platform every module must fail with internal/wordsize's refusal alone.\n",
			len(failures), len(stale))
		os.Exit(1)
	}
}

// judgeRefusal says what is wrong with a 32-bit build's outcome, or returns ""
// when the build failed with the refusal and with no other error from a
// package of this repository. The go command reports a package that failed
// under a "# <import path>" line and builds nothing that depends on it, so a
// package that reaches the refusal adds nothing, and one that does not either
// builds or reports its own errors under its own line.
//
// A third-party package that fails on its own is not this repository's to
// fix, and is let through: its error reaches the user beside the refusal, and
// the refusal still says why.
func judgeRefusal(out string, err error) string {
	if err == nil {
		return "builds, and a 32-bit build must be refused: some package of it does not import " +
			"internal/wordsize, directly or through the root package"
	}
	if !strings.Contains(out, refusal) {
		return fmt.Sprintf("fails without %q, so a user is shown the errors below rather than the reason", refusal)
	}
	var others []string
	for line := range strings.SplitSeq(out, "\n") {
		pkg, ok := strings.CutPrefix(line, "# ")
		if !ok {
			continue
		}
		pkg = strings.TrimSpace(pkg)
		if pkg == wordsizePackage {
			continue
		}
		if pkg == "github.com/iqhive/iqkvs" || strings.HasPrefix(pkg, "github.com/iqhive/iqkvs/") {
			others = append(others, pkg)
		}
	}
	if len(others) > 0 {
		return fmt.Sprintf("fails with the refusal and with errors of its own in %s, which a user sees beside "+
			"the reason and may see first; have each import internal/wordsize", strings.Join(others, ", "))
	}
	return ""
}

// modules returns every released module, named relative to root: "." for the
// root module and a relative directory for each nested module.
//
// The name is relative to root rather than spelled the way root was, because
// the exclusion below and the exemption table both match on it. An earlier
// version returned filepath.Dir's own spelling, so a run from anywhere but the
// repository root produced "./../../../../dev" and the exclusion missed it,
// which put the development module into a build it is not released by. Its own
// test caught that; nothing else would have, because the tool is always run
// from the root in practice.
func modules(root string) ([]string, error) {
	var out []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch d.Name() {
			case ".git", "bin", "site", "node_modules":
				return fs.SkipDir
			}
			// A directory whose name begins with a dot is not this
			// repository's, which is the go command's rule for "./...":
			// a tool's checkout of another revision under .cache/checkouts
			// would otherwise add every module of that copy to the build.
			if path != root && strings.HasPrefix(d.Name(), ".") {
				return fs.SkipDir
			}
			return nil
		}
		if d.Name() != "go.mod" {
			return nil
		}
		rel, rerr := filepath.Rel(root, filepath.Dir(path))
		if rerr != nil {
			return rerr
		}
		dir := filepath.ToSlash(rel)
		if dir == "." {
			out = append(out, ".")
			return nil
		}
		dir = "./" + dir
		// The development module and everything under it is not released
		// and is built only where it is used.
		if dir == "./dev" || strings.HasPrefix(dir, "./dev/") {
			return nil
		}
		// The examples module is not a library and is not in the compatibility
		// manifest, which dev/release/cmd/compat skips it from by name for the
		// same reason: nobody combines versions of a program that demonstrates
		// the ones that are. Building it for every platform would be building
		// the union of its dependencies' constraints against a list that exists
		// to say what a consumer of this library can target.
		if dir == "./examples" || strings.HasPrefix(dir, "./examples/") {
			return nil
		}
		out = append(out, dir)
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(out)
	return out, nil
}

// build compiles one module for one platform. dir is root-relative, as
// [modules] returns it, so the two are joined here rather than assuming the
// tool was run from the repository root.
func build(root, dir, goos, goarch string) (string, error) {
	cmd := exec.Command("go", "build", "./...")
	cmd.Dir = filepath.Join(root, dir)
	cmd.Env = append(os.Environ(), "GOOS="+goos, "GOARCH="+goarch, "GOTOOLCHAIN=local")
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func indent(s string) string {
	s = strings.TrimRight(s, "\n")
	if s == "" {
		return "    (no output)"
	}
	return "    " + strings.ReplaceAll(s, "\n", "\n    ")
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "crossbuild:", err)
	os.Exit(1)
}
