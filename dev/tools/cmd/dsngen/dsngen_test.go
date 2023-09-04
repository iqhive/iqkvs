package main_test

import (
	"bytes"
	"errors"
	"go/format"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/tools/cmd/dsngen/internal/example"
	"github.com/iqhive/iqkvs/dsn"
)

const fixture = "./tools/cmd/dsngen/internal/example"

func repoRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	// The test runs in its own package directory; the generator takes paths
	// relative to the dev module root.
	return filepath.Clean(filepath.Join(wd, "..", "..", ".."))
}

// The check mode is what stands between a renamed parameter and a grammar that
// still documents the old name.
func TestCheckReportsNoDriftWhenCommitted(t *testing.T) {
	cmd := exec.Command("go", "run", "./tools/cmd/dsngen", "--check", fixture)
	cmd.Dir = repoRoot(t)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("the committed output is out of date; run go run ./dev/tools/cmd/dsngen\n%s", out)
	}
}

func TestCheckDetectsDrift(t *testing.T) {
	root := repoRoot(t)
	path := filepath.Join(root, "tools", "cmd", "dsngen", "internal", "example", "zz_dsn.go")

	original, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.WriteFile(path, original, 0o644) })

	edited := strings.Replace(string(original), `u.Query.Int("pool")`, `u.Query.Int("poolsize")`, 1)
	if edited == string(original) {
		t.Fatal("the fixture no longer contains the line this test edits")
	}
	if err := os.WriteFile(path, []byte(edited), 0o644); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command("go", "run", "./tools/cmd/dsngen", "--check", fixture)
	cmd.Dir = root
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("an edited generated file passed the check\n%s", out)
	}
	if !strings.Contains(string(out), "zz_dsn.go") {
		t.Errorf("the failure does not name the file:\n%s", out)
	}
}

func TestGenerationIsIdempotent(t *testing.T) {
	root := repoRoot(t)
	path := filepath.Join(root, "tools", "cmd", "dsngen", "internal", "example", "zz_dsn.go")

	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("go", "run", "./tools/cmd/dsngen", fixture)
	cmd.Dir = root
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Error("running the generator twice produced different output")
	}
}

// gofmt rewrites doc comments. An upper-case marker line surrounded by blank
// comment lines is promoted to a heading, which renames it, and the generator
// then silently stops finding the end of its own block: the parser keeps
// changing and the documented grammar quietly stops.
func TestMarkersSurviveFormatting(t *testing.T) {
	root := repoRoot(t)
	path := filepath.Join(root, "tools", "cmd", "dsngen", "internal", "example", "doc.go")

	src, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	formatted, err := format.Source(src)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(src, formatted) {
		t.Errorf("gofmt would change the generated doc comment:\n%s", formatted)
	}
	for _, marker := range []string{"dsngen:grammar begin", "dsngen:grammar end"} {
		if !bytes.Contains(formatted, []byte(marker)) {
			t.Errorf("formatting removed the %q marker", marker)
		}
	}
}

// The registry reads ns and timeout for every scheme. A driver that also
// claimed one would have it applied twice, so the generator refuses it.
func TestReservedParametersAreRefused(t *testing.T) {
	cmd := exec.Command("go", "run", "./tools/cmd/dsngen", "./tools/cmd/dsngen/testdata/reserved")
	cmd.Dir = repoRoot(t)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("a driver claiming the reserved timeout parameter was accepted\n%s", out)
	}
	if !strings.Contains(string(out), "reserved") || !strings.Contains(string(out), "dialtimeout") {
		t.Errorf("the message does not say what is wrong or what to do instead:\n%s", out)
	}
}

// The rest exercises the generated parser itself, because a generator whose
// output compiles can still produce a parser that reads the wrong parameter.

func parse(t *testing.T, raw string) (example.Config, error) {
	t.Helper()
	u, err := dsn.Parse(raw)
	if err != nil {
		return example.Config{}, err
	}
	cfg := example.Config{Pool: 8, Name: "default"}
	return cfg, cfg.ApplyDSN(u)
}

func TestGeneratedParserReadsEveryKind(t *testing.T) {
	u, err := dsn.Parse("example://user:secret@h1:1234,h2:1234/var/lib/kv" +
		"?pool=64&dialtimeout=250ms&tls=yes&maxvalue=2MiB&shards=1024" +
		"&protocol=meta&tags=a,b&name=primary")
	if err != nil {
		t.Fatal(err)
	}
	var cfg example.Config
	if err := cfg.ApplyDSN(u); err != nil {
		t.Fatal(err)
	}

	if len(cfg.Addrs) != 2 || cfg.Addrs[0] != "h1:1234" {
		t.Errorf("Addrs = %v", cfg.Addrs)
	}
	if cfg.Username != "user" || cfg.Password != "secret" {
		t.Errorf("credentials = %q / %q", cfg.Username, cfg.Password)
	}
	// The leading slash survives, or a filesystem driver writes beside the
	// working directory instead of where it was told.
	if cfg.Dir != "/var/lib/kv" {
		t.Errorf("Dir = %q", cfg.Dir)
	}
	if cfg.Pool != 64 {
		t.Errorf("Pool = %d", cfg.Pool)
	}
	if cfg.DialTimeout != 250*time.Millisecond {
		t.Errorf("DialTimeout = %v", cfg.DialTimeout)
	}
	if !cfg.TLS {
		t.Error("TLS was not set")
	}
	if cfg.MaxValueBytes != 2<<20 {
		t.Errorf("MaxValueBytes = %d", cfg.MaxValueBytes)
	}
	if cfg.Shards != 1024 {
		t.Errorf("Shards = %d", cfg.Shards)
	}
	if cfg.Protocol != example.Protocol("meta") {
		t.Errorf("Protocol = %q", cfg.Protocol)
	}
	if len(cfg.Tags) != 2 || cfg.Tags[1] != "b" {
		t.Errorf("Tags = %v", cfg.Tags)
	}
	if cfg.Name != "primary" {
		t.Errorf("Name = %q", cfg.Name)
	}
}

// A connection string that mentions nothing must change nothing, because the
// alternative is that adding "?tls=true" silently resets every other default.
func TestUnmentionedFieldsKeepTheirDefaults(t *testing.T) {
	cfg, err := parse(t, "example://host")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Pool != 8 {
		t.Errorf("Pool = %d, want the default 8", cfg.Pool)
	}
	if cfg.Name != "default" {
		t.Errorf("Name = %q, want the default", cfg.Name)
	}
}

// The requirement that gives the generator its reason to exist: shrads=256
// must not quietly yield the default.
func TestMisspelledParameterIsRejectedByName(t *testing.T) {
	_, err := parse(t, "example://host?shrads=256")
	if err == nil {
		t.Fatal("a misspelled parameter was accepted")
	}
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("err = %v, want a caller mistake", err)
	}

	var unknown *dsn.UnknownParamError
	if !errors.As(err, &unknown) {
		t.Fatalf("err = %v", err)
	}
	if unknown.Name != "shrads" {
		t.Errorf("Name = %q", unknown.Name)
	}
	if unknown.Suggestion != "shards" {
		t.Errorf("Suggestion = %q, want shards", unknown.Suggestion)
	}
}

// Every field must be asked for, whether or not it appears. If the generator
// skipped absent parameters, the set of known names would depend on the
// connection string, and the suggestion above would have nothing to draw on.
func TestEveryParameterIsKnownEvenWhenAbsent(t *testing.T) {
	u, err := dsn.Parse("example://host?nonsense=1")
	if err != nil {
		t.Fatal(err)
	}
	var cfg example.Config
	err = cfg.ApplyDSN(u)

	var unknown *dsn.UnknownParamError
	if !errors.As(err, &unknown) {
		t.Fatalf("err = %v", err)
	}
	for _, want := range []string{"pool", "dialtimeout", "tls", "maxvalue", "shards", "protocol", "tags", "name"} {
		if !slices.Contains(unknown.Known, want) {
			t.Errorf("%q is missing from the known parameters %v", want, unknown.Known)
		}
	}
}

func TestBadValuesAreRejected(t *testing.T) {
	for _, raw := range []string{
		"example://host?pool=many",
		"example://host?dialtimeout=soon",
		"example://host?tls=maybe",
		"example://host?maxvalue=huge",
		"example://host?protocol=smoke",
	} {
		if _, err := parse(t, raw); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s gave %v", raw, err)
		}
	}
}

// An error about a connection string is printed, so it must not carry the
// password that string contained.
func TestErrorsNeverCarryThePassword(t *testing.T) {
	const raw = "example://user:hunter2@host?shrads=1"
	_, err := parse(t, raw)
	if err == nil {
		t.Fatal("expected an error")
	}
	if strings.Contains(err.Error(), "hunter2") {
		t.Errorf("the password appears in %q", err.Error())
	}
	u, _ := dsn.Parse(raw)
	if strings.Contains(u.String(), "hunter2") {
		t.Errorf("the password appears in %q", u.String())
	}
}

func TestGrammarMatchesTheParser(t *testing.T) {
	g := example.DSNGrammar()

	if len(g.Schemes) != 2 || g.Schemes[0] != "example" {
		t.Errorf("Schemes = %v", g.Schemes)
	}
	if g.Host != "Addrs" || g.User != "Username" || g.Password != "Password" || g.Path != "Dir" {
		t.Errorf("bound fields = %q %q %q %q", g.Host, g.User, g.Password, g.Path)
	}

	// Every parameter the grammar names must be one the parser reads, and the
	// reverse: that is the whole claim the generator makes.
	u, err := dsn.Parse("example://host")
	if err != nil {
		t.Fatal(err)
	}
	var cfg example.Config
	if err := cfg.ApplyDSN(u); err != nil {
		t.Fatal(err)
	}
	read := u.Query.Known()

	for _, p := range g.Params {
		if !slices.Contains(read, p.Name) {
			t.Errorf("the grammar names %q but the parser never reads it", p.Name)
		}
	}
	if len(read) != len(g.Params) {
		t.Errorf("the parser reads %d parameters, the grammar names %d: %v vs %v",
			len(read), len(g.Params), read, g.Params)
	}

	// A secret must be marked, since the grammar is what a tool prints.
	if strings.Contains(g.String(), "Password") && !strings.Contains(g.String(), "never printed") {
		t.Error("the grammar shows a password without marking it")
	}
}
