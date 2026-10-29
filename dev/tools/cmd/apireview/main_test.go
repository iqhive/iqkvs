package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A package's section lists every exported identifier with its summary, and
// nothing unexported.
func TestAPackageIsListedWholeAndOnlyExported(t *testing.T) {
	dir := t.TempDir()
	src := `// Package p is a scratch package.
package p

// Config configures.
type Config struct {
	// Name names it.
	Name string
	hidden int
}

// Doer does.
type Doer interface {
	// Do does it.
	Do() error
}

// New returns a Config.
func New() Config { return Config{} }

// Validate checks it.
func (Config) Validate() error { return nil }

func (Config) unexported() {}

// Kinds.
const (
	// KindA is the first.
	KindA = iota
	kindB
)

// Helper helps.
func Helper() {}
`
	if err := os.WriteFile(filepath.Join(dir, "p.go"), []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	p, ok, err := renderPackage(dir, "example.com/p")
	if err != nil || !ok {
		t.Fatalf("renderPackage: ok=%v err=%v", ok, err)
	}
	for _, want := range []string{
		"## `example.com/p`", "Package p is a scratch package.",
		"- `type Config`: Config configures.",
		"  - `Config.Name`: Name names it.",
		"  - `func New`: New returns a Config.",
		"  - `(Config) Validate()`: Validate checks it.",
		"- `type Doer`: Doer does.",
		"  - `Doer.Do()`: Do does it.",
		"- `KindA`: KindA is the first.",
		"- `func Helper`: Helper helps.",
	} {
		if !strings.Contains(p.text, want) {
			t.Errorf("the section lacks %q:\n%s", want, p.text)
		}
	}
	for _, unwanted := range []string{"hidden", "unexported", "kindB"} {
		if strings.Contains(p.text, unwanted) {
			t.Errorf("the section lists the unexported %q:\n%s", unwanted, p.text)
		}
	}
	if p.count != 8 {
		t.Errorf("counted %d identifiers, want 8", p.count)
	}
}

// A program is not a released package, however many exported names it has.
func TestAProgramIsNotListed(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte("package main\n\n// Exported is exported.\nfunc Exported() {}\n\nfunc main() {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := renderPackage(dir, "example.com/cmd"); ok || err != nil {
		t.Errorf("a program was listed: ok=%v err=%v", ok, err)
	}
}
