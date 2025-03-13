package main

import (
	"path/filepath"
	"testing"
)

func TestCheckFile(t *testing.T) {
	got, err := checkFile(filepath.Join("testdata", "sample.md"), ".")
	if err != nil {
		t.Fatalf("checkFile: %v", err)
	}

	want := map[int]string{
		11: "an unlabelled figure inside a performance section",
		33: "an unlabelled figure inside an explicit performance region",
	}

	if len(got) != len(want) {
		for _, v := range got {
			t.Logf("line %d: %s", v.line, v.text)
		}
		t.Fatalf("got %d violations, want %d", len(got), len(want))
	}
	for _, v := range got {
		if _, ok := want[v.line]; !ok {
			t.Errorf("unexpected violation at line %d: %s", v.line, v.text)
		}
	}
}

func TestAllowlist(t *testing.T) {
	v := violation{file: "docs/x.md", line: 3, text: "the budget is 5 %"}

	var empty allowlist
	if empty.permits(v) {
		t.Error("empty allowlist permitted a violation")
	}

	whole := allowlist{entries: []allowEntry{{file: "docs/x.md"}}}
	if !whole.permits(v) {
		t.Error("whole-file entry did not permit its file")
	}
	if whole.permits(violation{file: "docs/y.md", text: "9 ns"}) {
		t.Error("whole-file entry leaked to another file")
	}
}

func TestFigurePatternIgnoresVersions(t *testing.T) {
	for _, s := range []string{"v0.x", "v1.2.3", "Go 1.24", "100 000:1", "Apache-2.0"} {
		if figureRe.MatchString(exemptRe.ReplaceAllString(s, "")) {
			t.Errorf("%q was treated as a performance figure", s)
		}
	}
	for _, s := range []string{"27 ns", "1.5x", "200 B/op", "5 %", "3 allocs/op", "64 KiB"} {
		if !figureRe.MatchString(exemptRe.ReplaceAllString(s, "")) {
			t.Errorf("%q was not treated as a performance figure", s)
		}
	}
}
