package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func experiment(t *testing.T, dir, slug, front string) {
	t.Helper()
	d := filepath.Join(dir, slug)
	if err := os.MkdirAll(d, 0o755); err != nil {
		t.Fatal(err)
	}
	body := "---\n" + front + "\n---\n\nProse about the experiment.\n"
	if err := os.WriteFile(filepath.Join(d, "RESULT.md"), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestLoadReadsFrontMatter(t *testing.T) {
	dir := t.TempDir()
	experiment(t, dir, "swar-probe", `id: "0001"
title: "SWAR probe"
dp: "criterion 8"
date: 2023-09-01
machine: refbox-amd64
status: provisional
metric: "Get p50"
baseline: "24.1 ns"
result: "19.8 ns"
delta_pct: "-17.8"`)

	entries, err := load(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("loaded %d entries, want 1", len(entries))
	}
	e := entries[0]
	if e.Title != "SWAR probe" || e.DP != "criterion 8" || e.Status != "provisional" || e.Delta != "-17.8" {
		t.Errorf("entry = %+v", e)
	}
}

func TestLoadRejectsUnknownStatus(t *testing.T) {
	dir := t.TempDir()
	experiment(t, dir, "x", "title: X\nstatus: maybe")
	if _, err := load(dir); err == nil || !strings.Contains(err.Error(), "status") {
		t.Fatalf("err = %v, want a status error", err)
	}
}

func TestLoadRequiresResultFile(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "empty"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := load(dir); err == nil || !strings.Contains(err.Error(), "RESULT.md") {
		t.Fatalf("err = %v, want a missing-RESULT.md error", err)
	}
}

func TestLoadMissingDirectoryIsNotAnError(t *testing.T) {
	entries, err := load(filepath.Join(t.TempDir(), "absent"))
	if err != nil || entries != nil {
		t.Fatalf("entries=%v err=%v", entries, err)
	}
}

func TestEmptySummaryExplainsMissingRecords(t *testing.T) {
	if !strings.Contains(string(render(nil)), "There are no experiment records") {
		t.Fatal("empty summary must explain that no experiment records are available")
	}
}

func TestRenderListsRejectionsToo(t *testing.T) {
	out := string(render([]entry{
		{dir: "a", Title: "Adopted thing", Status: "adopted", DP: "criterion 7"},
		{dir: "b", Title: "Rejected thing", Status: "rejected", DP: "criterion 7"},
	}))
	for _, want := range []string{"Adopted thing", "Rejected thing", "1 adopted, 1 rejected"} {
		if !strings.Contains(out, want) {
			t.Errorf("register does not mention %q", want)
		}
	}
}

func TestRenderIsDeterministic(t *testing.T) {
	entries := []entry{{dir: "a", Title: "A", Status: "adopted"}}
	first := string(render(entries))
	second := string(render(entries))
	if first != second {
		t.Error("render is not deterministic")
	}
}

// experimentWithBody writes a record whose prose is the caller's, so that a
// test can put a citation of another record in it. The ordinary helper writes
// a fixed sentence, which is what every test that is not about citations wants.
func experimentWithBody(t *testing.T, dir, slug, front, body string) {
	t.Helper()
	d := filepath.Join(dir, slug)
	if err := os.MkdirAll(d, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(d, "RESULT.md"), []byte("---\n"+front+"\n---\n\n"+body+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
}

// A record without an identifier cannot be cited.
func TestLoadRejectsARecordWithoutAnIdentifier(t *testing.T) {
	dir := t.TempDir()
	experiment(t, dir, "nameless", "title: Nameless\nstatus: adopted")
	if _, err := load(dir); err == nil || !strings.Contains(err.Error(), "no id") {
		t.Fatalf("err = %v, want a missing-identifier error", err)
	}
}

// TestLoadRejectsTwoRecordsUnderOneIdentifier drives the ambiguity. Two records
// carrying one identifier make every citation of it resolve to both, and the
// rendered table shows nothing wrong.
func TestLoadRejectsTwoRecordsUnderOneIdentifier(t *testing.T) {
	dir := t.TempDir()
	experiment(t, dir, "first", `id: "E-0001"
title: First
status: adopted`)
	experiment(t, dir, "second", `id: "E-0001"
title: Second
status: rejected`)
	_, err := load(dir)
	if err == nil || !strings.Contains(err.Error(), "E-0001") {
		t.Fatalf("err = %v, want a duplicate-identifier error naming E-0001", err)
	}
	for _, want := range []string{"first", "second"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal %q does not name %q", err, want)
		}
	}
}

// TestLoadRejectsACitationOfAnIdentifierNoRecordCarries is the dead end the
// check exists for: a record pointing at another that was renamed, withdrawn or
// never written.
func TestLoadRejectsACitationOfAnIdentifierNoRecordCarries(t *testing.T) {
	dir := t.TempDir()
	experimentWithBody(t, dir, "cites", `id: "E-0001"
title: Cites something absent
status: provisional`, "What it is read against is E-0099, which is the half of it that exists.")
	_, err := load(dir)
	if err == nil || !strings.Contains(err.Error(), "E-0099") {
		t.Fatalf("err = %v, want a stale-citation error naming E-0099", err)
	}
	if !strings.Contains(err.Error(), "cites") {
		t.Errorf("the refusal %q does not name the record making the citation", err)
	}
}

// TestLoadAcceptsACitationThatResolves and the case below are what keep the
// check from being satisfied by refusing everything: a citation of a record
// that is there is not an error, and a record naming its own identifier in its
// prose is not citing anything.
func TestLoadAcceptsACitationThatResolves(t *testing.T) {
	dir := t.TempDir()
	experimentWithBody(t, dir, "wheel", `id: "E-0036"
title: The wheel
status: provisional`, "The wheel alone.")
	experimentWithBody(t, dir, "hybrid", `id: "E-0037"
title: The wheel with a sweep on the write path
status: provisional`, "The wheel alone is E-0036, which is the half of this candidate that is built.")
	entries, err := load(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 {
		t.Fatalf("loaded %d entries, want 2", len(entries))
	}
}

func TestARecordsOwnIdentifierIsNotACitation(t *testing.T) {
	dir := t.TempDir()
	experimentWithBody(t, dir, "self", `id: "E-0007"
title: Self
status: provisional`, "This record, E-0007, says what E-0007 is for.")
	entries, err := load(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || len(entries[0].refs) != 0 {
		t.Fatalf("entry cites %v, want nothing; a record's own identifier is not a citation", entries[0].refs)
	}
}
