package markers

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "doc.md")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestParseFindsRegions(t *testing.T) {
	path := writeFile(t, `# Title

<!-- benchtable:release:headline -->
old body
<!-- /benchtable -->

Prose.

<!-- benchtable:machines:profiles -->
<!-- /benchtable -->
`)
	f, err := Parse(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(f.Regions) != 2 {
		t.Fatalf("found %d regions, want 2", len(f.Regions))
	}
	if f.Regions[0].Suite != "release" || f.Regions[0].Cell != "headline" {
		t.Errorf("first region: %+v", f.Regions[0])
	}
	if f.Regions[0].Body != "old body" {
		t.Errorf("body = %q", f.Regions[0].Body)
	}
	if f.Regions[1].Body != "" {
		t.Errorf("empty region body = %q", f.Regions[1].Body)
	}
}

func TestParseRejectsUnclosedRegion(t *testing.T) {
	path := writeFile(t, "<!-- benchtable:a:b -->\nbody\n")
	if _, err := Parse(path); err == nil || !strings.Contains(err.Error(), "never closed") {
		t.Fatalf("err = %v, want an unclosed-region error", err)
	}
}

func TestParseRejectsNestedRegion(t *testing.T) {
	path := writeFile(t, "<!-- benchtable:a:b -->\n<!-- benchtable:c:d -->\n<!-- /benchtable -->\n")
	if _, err := Parse(path); err == nil || !strings.Contains(err.Error(), "before the previous one closes") {
		t.Fatalf("err = %v, want a nesting error", err)
	}
}

func TestRenderReplacesOnlyRegionBodies(t *testing.T) {
	path := writeFile(t, `Before.

<!-- benchtable:release:headline -->
stale
<!-- /benchtable -->

After.
`)
	f, err := Parse(path)
	if err != nil {
		t.Fatal(err)
	}
	got, err := f.Render(func(r Region) (string, error) { return "fresh " + r.Suite, nil })
	if err != nil {
		t.Fatal(err)
	}
	want := `Before.

<!-- benchtable:release:headline -->
fresh release
<!-- /benchtable -->

After.
`
	if string(got) != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
}

func TestRenderIsIdempotent(t *testing.T) {
	path := writeFile(t, "<!-- benchtable:a:b -->\nx\n<!-- /benchtable -->\n")
	f, err := Parse(path)
	if err != nil {
		t.Fatal(err)
	}
	render := func(Region) (string, error) { return "body", nil }

	once, err := f.Render(render)
	if err != nil {
		t.Fatal(err)
	}
	if werr := os.WriteFile(path, once, 0o644); werr != nil {
		t.Fatal(werr)
	}
	f2, err := Parse(path)
	if err != nil {
		t.Fatal(err)
	}
	twice, err := f2.Render(render)
	if err != nil {
		t.Fatal(err)
	}
	if string(once) != string(twice) {
		t.Errorf("rendering twice differs:\n%s\nversus\n%s", once, twice)
	}
}

func TestRenderPropagatesRendererErrors(t *testing.T) {
	path := writeFile(t, "<!-- benchtable:a:b -->\n<!-- /benchtable -->\n")
	f, err := Parse(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Render(func(Region) (string, error) { return "", os.ErrNotExist }); err == nil {
		t.Fatal("expected the renderer's error to propagate")
	}
}

func TestScanSkipsFilesWithoutRegions(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "plain.md"), []byte("# nothing here\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "marked.md"),
		[]byte("<!-- benchtable:a:b -->\n<!-- /benchtable -->\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	files, err := Scan(dir, []string{"."})
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || !strings.HasSuffix(files[0].Path, "marked.md") {
		t.Fatalf("scan returned %d files: %+v", len(files), files)
	}
}
