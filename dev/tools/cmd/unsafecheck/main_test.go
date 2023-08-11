package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"testing"
)

func parse(t *testing.T, src string) (*token.FileSet, *ast.File) {
	t.Helper()
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "x.go", src, parser.ParseComments)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	return fset, f
}

func rules(t *testing.T, rel, src string) []string {
	t.Helper()
	fset, f := parse(t, src)
	findings := checkFile(fset, f, rel)
	got := make([]string, 0, len(findings))
	for _, fi := range findings {
		got = append(got, fi.rule)
	}
	return got
}

func TestUnsafeImportIsConfined(t *testing.T) {
	const src = "package p\n\nimport _ \"unsafe\"\n"

	if got := rules(t, "memory/readmostly.go", src); len(got) != 1 || got[0] != "unsafe-confinement" {
		t.Errorf("ordinary package: got %v, want one unsafe-confinement finding", got)
	}
	if got := rules(t, "internal/unsafeutil/convert.go", src); len(got) != 0 {
		t.Errorf("internal/unsafeutil: got %v, want none", got)
	}
	if got := rules(t, "memory/readmostly_test.go", src); len(got) != 0 {
		t.Errorf("test file: got %v, want none", got)
	}
	if got := rules(t, "driver/redis/internal/unsafeutil/x.go", src); len(got) != 0 {
		t.Errorf("nested module unsafeutil: got %v, want none", got)
	}
}

func TestLinknameIsRejected(t *testing.T) {
	const src = "package p\n\n//go:linkname memhash runtime.memhash\nfunc memhash()\n"
	got := rules(t, "internal/hash/hash.go", src)
	if len(got) != 1 || got[0] != "no-linkname" {
		t.Errorf("got %v, want one no-linkname finding", got)
	}
}

func TestLinknameIsRejectedEvenInUnsafeutil(t *testing.T) {
	const src = "package p\n\n//go:linkname x runtime.y\nfunc x()\n"
	got := rules(t, "internal/unsafeutil/x.go", src)
	if len(got) != 1 || got[0] != "no-linkname" {
		t.Errorf("confinement does not license linkname: got %v", got)
	}
}

func TestReflectHeadersAreRejected(t *testing.T) {
	const src = `package p

import "reflect"

func f(h *reflect.SliceHeader) *reflect.StringHeader { return nil }
`
	got := rules(t, "internal/unsafeutil/x.go", src)
	if len(got) != 2 {
		t.Fatalf("got %v, want two no-reflect-headers findings", got)
	}
	for _, r := range got {
		if r != "no-reflect-headers" {
			t.Errorf("unexpected rule %q", r)
		}
	}
}

func TestCleanFileHasNoFindings(t *testing.T) {
	const src = `package p

import "strings"

// F reports whether s is empty.
func F(s string) bool { return strings.TrimSpace(s) == "" }
`
	if got := rules(t, "memory/readmostly.go", src); len(got) != 0 {
		t.Errorf("got %v, want none", got)
	}
}

func TestDirOf(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"main.go", "."},
		{"memory/readmostly.go", "memory"},
		{"memory/internal/cow/fixed.go", "memory/internal/cow"},
	} {
		if got := dirOf(tc.in); got != tc.want {
			t.Errorf("dirOf(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}
