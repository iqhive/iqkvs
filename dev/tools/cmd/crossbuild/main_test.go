package main

import (
	"errors"
	"go/types"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// TestModulesLeavesOutDotDirectories keeps nested checkouts and caches
// from adding modules that the go command's "./..." walk excludes.
func TestModulesLeavesOutDotDirectories(t *testing.T) {
	root := t.TempDir()
	for _, dir := range []string{".", "driver/x", ".cache/checkouts/revision-1", ".cache/checkouts/revision-1/driver/x"} {
		full := filepath.Join(root, dir)
		if err := os.MkdirAll(full, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(full, "go.mod"), []byte("module m\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	got, err := modules(root)
	if err != nil {
		t.Fatalf("modules: %v", err)
	}
	if want := []string{".", "./driver/x"}; !slices.Equal(got, want) {
		t.Errorf("modules = %v, want %v", got, want)
	}
}

func TestEveryExemptionNamesAPlatformThisToolBuilds(t *testing.T) {
	// An exemption for a platform not in the list is dead text: nothing
	// will ever read it, and the module it names is not being built there
	// for a different reason.
	known := map[string]bool{}
	for _, p := range platforms {
		known[p.goos+"/"+p.goarch] = true
	}
	for mod, byPlatform := range exempt {
		for platform, reason := range byPlatform {
			if !known[platform] {
				t.Errorf("%s is exempted on %s, which is not in the platform list", mod, platform)
			}
			if strings.TrimSpace(reason) == "" {
				t.Errorf("%s on %s is exempted with no reason, which is indistinguishable "+
					"from a defect somebody stopped looking at", mod, platform)
			}
		}
	}
}

func TestEveryExemptedModuleIsOneThisRepositoryReleases(t *testing.T) {
	mods, err := modules("../../../..")
	if err != nil {
		t.Fatalf("modules: %v", err)
	}
	for mod := range exempt {
		if !slices.Contains(mods, mod) {
			t.Errorf("%s is exempted and is not a released module; the entry has outlived "+
				"whatever it was about", mod)
		}
	}
}

// Every refused platform is one whose int is 32 bits, and no platform is both
// built and refused. A 64-bit platform in the refused list would demand that a
// build the library supports fail.
func TestEveryRefusedPlatformIsA32BitOne(t *testing.T) {
	built := map[string]bool{}
	for _, p := range platforms {
		built[p.goos+"/"+p.goarch] = true
	}
	if len(refused) == 0 {
		t.Fatal("no 32-bit platform is refused, so nothing holds a 32-bit build to failing with the reason")
	}
	for _, p := range refused {
		key := p.goos + "/" + p.goarch
		sizes := types.SizesFor("gc", p.goarch)
		if sizes == nil {
			t.Errorf("%s is refused and the gc compiler does not build for %s", key, p.goarch)
			continue
		}
		if n := sizes.Sizeof(types.Typ[types.Int]); n != 4 {
			t.Errorf("%s is refused and its int is %d bytes, not 4", key, n)
		}
		if built[key] {
			t.Errorf("%s is both built and refused", key)
		}
	}
}

// A 32-bit build is judged by what it printed: refused with the reason alone,
// or not. The outputs are the go command's, the first two as a 32-bit build of
// the root module printed them before the refusal existed and after.
func TestARefusalIsJudgedByWhatTheBuildSaid(t *testing.T) {
	failed := errors.New("exit status 1")
	for _, c := range []struct {
		name string
		out  string
		err  error
		want string // a part of the problem, or "" for none
	}{
		{
			name: "constant overflows, as before the refusal",
			out: "# github.com/iqhive/iqkvs/memory/internal/swiss\n" +
				"memory/internal/swiss/swiss.go:164:13: MaxEntries (untyped int constant 3758096384) overflows int\n" +
				"# github.com/iqhive/iqkvs/driver/file\n" +
				"driver/file/envelope.go:70:20: maxValueBytes (untyped int constant 4294967255) overflows int\n",
			err:  failed,
			want: "fails without",
		},
		{
			name: "the refusal alone",
			out: "# github.com/iqhive/iqkvs/internal/wordsize\n" +
				"../../internal/wordsize/requires64bit.go:10:11: undefined: iqkvs_requires_a_64_bit_platform\n",
			err: failed,
		},
		{
			name: "the refusal beside a package of this repository that does not import it",
			out: "# github.com/iqhive/iqkvs/internal/wordsize\n" +
				"internal/wordsize/requires64bit.go:10:11: undefined: iqkvs_requires_a_64_bit_platform\n" +
				"# github.com/iqhive/iqkvs/memory/internal/swiss\n" +
				"memory/internal/swiss/swiss.go:164:13: MaxEntries (untyped int constant 3758096384) overflows int\n",
			err:  failed,
			want: "github.com/iqhive/iqkvs/memory/internal/swiss",
		},
		{
			name: "the refusal beside somebody else's package",
			out: "# example.com/dependency\n" +
				"dependency.go:3:7: cannot use 1 << 40 (untyped int constant 1099511627776) as int value\n" +
				"# github.com/iqhive/iqkvs/internal/wordsize\n" +
				"internal/wordsize/requires64bit.go:10:11: undefined: iqkvs_requires_a_64_bit_platform\n",
			err: failed,
		},
		{
			name: "a build that succeeds",
			want: "builds",
		},
		{
			name: "a failure before compiling anything",
			out:  "go: github.com/iqhive/iqkvs@v0.2.3: reading github.com/iqhive/iqkvs/go.mod: unknown revision\n",
			err:  failed,
			want: "fails without",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := judgeRefusal(c.out, c.err)
			if c.want == "" && got != "" {
				t.Errorf("judged %q, want no problem", got)
			}
			if c.want != "" && !strings.Contains(got, c.want) {
				t.Errorf("judged %q, want a problem saying %q", got, c.want)
			}
		})
	}
}
