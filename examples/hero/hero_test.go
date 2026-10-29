package main

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/banner"
)

// Storage results are pinned to the documented semantic contract.
func TestFramesAreComputed(t *testing.T) {
	a := mustBuild(t, 0)
	frames := a.Frames
	var all strings.Builder
	for i := range frames {
		all.WriteString(banner.PlainText(&frames[i]))
	}
	for _, want := range []string{`"hello"   found: true   err: <nil>`, `nil: true   found: false   err: <nil>`, `snap.Get("mode")  =>  "draft", true`, `store.Set(ctx, "mode", []byte("live"))`} {
		if !strings.Contains(all.String(), want) {
			t.Errorf("no frame shows %q", want)
		}
	}
}

func mustBuild(t *testing.T, seed uint64) banner.Animation {
	t.Helper()
	a, err := build(seed)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func TestNotATerminal(t *testing.T) {
	var out, errs bytes.Buffer
	if code := run(nil, &out, &errs); code != 0 {
		t.Fatalf("run = %d, stderr %q", code, errs.String())
	}
	a := mustBuild(t, 0)
	frames := a.Frames
	if got, want := out.String(), banner.PlainText(&frames[a.StaticFrame]); got != want {
		t.Errorf("output is not the project card:\n%s\nwant:\n%s", got, want)
	}
	for _, want := range []string{tagline, subline, install} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output lacks %q", want)
		}
	}
	if strings.Contains(out.String(), "\x1b") {
		t.Error("output has escape sequences")
	}
}

func TestSVGIsCurrent(t *testing.T) {
	committed, err := os.ReadFile("../../docs/hero.svg")
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := banner.WriteSVG(&out, mustBuild(t, 0)); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(committed, out.Bytes()) {
		t.Fatal("docs/hero.svg is stale; run go run ./examples/hero -svg docs/hero.svg")
	}
}

func TestPacingAndSceneCount(t *testing.T) {
	a := mustBuild(t, 0)
	if d := banner.Duration(a.Frames); d != 25*time.Second {
		t.Fatalf("duration %v, want 25 seconds", d)
	}
	if len(a.Frames) != 128 {
		t.Fatalf("got %d frames; want 126 original plus two supporting-point reveal steps", len(a.Frames))
	}
	if a.Frames[a.StaticFrame].Hold != 3980*time.Millisecond || a.Frames[len(a.Frames)-1].Hold != time.Second {
		t.Fatal("incorrect closing holds")
	}
}

func TestCommandGeneratesSVG(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hero.svg")
	var errs bytes.Buffer
	if code := run([]string{"-svg", path}, io.Discard, &errs); code != 0 {
		t.Fatalf("exit %d: %s", code, errs.String())
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var direct bytes.Buffer
	if err := banner.WriteSVG(&direct, mustBuild(t, 0)); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(data, direct.Bytes()) {
		t.Fatal("CLI and library render different SVGs")
	}
}

func TestSupportingPointsReveal(t *testing.T) {
	a := mustBuild(t, 0)
	first, second, third := a.Frames[23], a.Frames[24], a.Frames[25]
	if !strings.Contains(banner.PlainText(&first), interfacePoint) || strings.Contains(banner.PlainText(&first), backendsPoint) {
		t.Fatal("first point did not reveal independently")
	}
	if !strings.Contains(banner.PlainText(&second), backendsPoint) || strings.Contains(banner.PlainText(&second), dependenciesPoint) {
		t.Fatal("second point did not reveal independently")
	}
	if !strings.Contains(banner.PlainText(&third), subline) {
		t.Fatal("complete supporting line is clipped")
	}
	if first.Hold != 200*time.Millisecond || second.Hold != 200*time.Millisecond || third.Hold != 200*time.Millisecond {
		t.Fatal("point reveals are not 200ms apart")
	}
}

func TestHeaderRevealsWithTitle(t *testing.T) {
	a := mustBuild(t, 0)
	if strings.Contains(banner.PlainText(&a.Frames[0]), tagline) ||
		!strings.Contains(banner.PlainText(&a.Frames[21]), tagline) {
		t.Fatal("header does not reveal with title sweep")
	}
}

func TestIQCapsWordmark(t *testing.T) {
	a := mustBuild(t, 0)
	if a.Theme.Name != "iqcaps" {
		t.Fatal("iqkvs does not select iqcaps")
	}
	layout, err := banner.LayoutWordmark("IQKVS", banner.WordmarkOptions{SansSerifI: true})
	if err != nil || layout.Gap < 1 {
		t.Fatal("uppercase layout has no gap", err)
	}
	card := a.Frames[a.StaticFrame]
	for _, c := range layout.Cells {
		if card.Cells[c.Y][c.X].Rune != c.Digit || card.Cells[c.Y][c.X].Style < banner.Mark {
			t.Fatal("uppercase glyph missing")
		}
	}
	// Changing the shared theme must leave project behavior and timing intact.
	bluegreen, err := a.WithTheme(banner.BlueGreenTheme())
	if err != nil {
		t.Fatal(err)
	}
	for i := 27; i < a.StaticFrame; i++ {
		if a.Frames[i].Cells != bluegreen.Frames[i].Cells || a.Frames[i].Hold != bluegreen.Frames[i].Hold {
			t.Fatalf("theme changed demo frame %d", i)
		}
	}
}
