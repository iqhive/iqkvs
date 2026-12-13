package kvtest

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// overheadTree builds a repository with one driver module in it, so that the
// item 11 check can be run over a tree a test owns.
//
// It is a function rather than a fixture directory because every case here is
// one file of it removed or spoilt, and a case that edits a committed fixture
// changes what the next case sees. What it writes is the smallest arrangement
// the check reads: a workspace, a module for the driver, a table definition, the
// artefact that table names, the rendered document and the manifest.
// campaign writes an empty results directory for a release, which is what a
// campaign having been run looks like to this check.
func campaign(tb testing.TB, root, version string) {
	tb.Helper()

	dir := filepath.Join(root, "dev", "bench", "results", version, "refbox-amd64")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		tb.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "summary.json"), []byte("{}"), 0o644); err != nil {
		tb.Fatal(err)
	}
}

func overheadTree(tb testing.TB) string {
	tb.Helper()

	root := tb.TempDir()
	write := func(path, body string) {
		tb.Helper()
		full := filepath.Join(root, filepath.FromSlash(path))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			tb.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(body), 0o644); err != nil {
			tb.Fatal(err)
		}
	}

	write("go.work", "go 1.27.0\n\nuse (\n\t.\n\t./driver/example\n)\n")
	write("go.mod", "module example.test/kv\n\ngo 1.27.0\n")
	write("driver/example/go.mod", "module example.test/kv/driver/example\n\ngo 1.27.0\n\nrequire example.test/client v1.0.0\n")
	write("compatibility.json", `{"root":"v0.3.0","modules":{"driver/example":{"path":"example.test/kv/driver/example","requires_root":"v0.3.0"}}}`)
	write("dev/bench/results/v0.3.0/refbox-amd64/summary.json", "{}")
	write("dev/bench/tables/drivers.read.json", `{
	  "kind": "overhead",
	  "results": "dev/bench/results/v0.3.0/refbox-amd64",
	  "rows": [{"label": "`+"`driver/example`"+`", "raw": "example.test/client"}]
	}`)
	write("README.md", benchmarksPage("| Adapter | Raw client | adapter ns/op | raw ns/op | difference |",
		"| `driver/example` | example.test/client | 1 | 1 | 0 |"))
	return root
}

// benchmarksPage renders a document holding one generated region.
func benchmarksPage(header, row string) string {
	return "# Benchmarks\n\n<!-- benchtable:drivers:read -->\n" +
		header + "\n|---|---|---:|---:|---:|\n" + row + "\n<!-- /benchtable -->\n"
}

// The tree above is what a driver that has paid item 11 looks like, and the
// check has to be silent about it. A check that complained here would be turned
// off by whoever met it next, which is how an item comes to be reported as
// unchecked for a year.
func TestOverheadBenchmarkIsFoundWhenItIsPublished(t *testing.T) {
	root := overheadTree(t)

	published, complaints, err := CheckOverheadBenchmark(filepath.Join(root, "driver", "example"), Tier1)
	if err != nil {
		t.Fatalf("reading the tree: %v", err)
	}
	if len(complaints) > 0 {
		t.Errorf("a published benchmark should satisfy the item: %v", complaints)
	}
	if published.Module != "driver/example" {
		t.Errorf("the publication should name the module directory, got %q", published.Module)
	}
	if len(published.Rows) != 1 || !strings.Contains(published.Rows[0], "driver/example") {
		t.Errorf("the publication should name the row it found, got %v", published.Rows)
	}
	if published.Release != "v0.3.0" {
		t.Errorf("the release should be read from the artefact's path, got %q", published.Release)
	}
	if !strings.Contains(published.Describe(), "README.md") {
		t.Errorf("the description should say where the rows were found, got %q", published.Describe())
	}
}

// Every way the item can be unpaid, and what the check says about each.
//
// This is the whole point of the check and the reason the table is written out
// rather than collapsed: an item that cannot fail is a line in a report rather
// than evidence, and item 11 was exactly that until each of these cases failed
// it. Each case spoils one file of the tree above and names the words a reader
// would search for.
func TestOverheadBenchmarkFailsWhenItIsNot(t *testing.T) {
	for _, tc := range []struct {
		name  string
		tier  Tier
		spoil func(tb testing.TB, root string)
		want  string
	}{
		{
			name: "no table prices this driver",
			tier: Tier1,
			spoil: func(tb testing.TB, root string) {
				remove(tb, root, "dev/bench/tables/drivers.read.json")
			},
			want: "no table in dev/bench/tables prices driver/example",
		},
		{
			name: "the table names a driver and no client",
			tier: Tier1,
			spoil: func(tb testing.TB, root string) {
				rewrite(tb, root, "dev/bench/tables/drivers.read.json", `{
				  "kind": "overhead",
				  "results": "dev/bench/results/v0.3.0/refbox-amd64",
				  "rows": [{"label": "`+"`driver/example`"+`"}]
				}`)
			},
			want: "against no named client",
		},
		{
			name: "the run the table names is not in the tree",
			tier: Tier1,
			spoil: func(tb testing.TB, root string) {
				remove(tb, root, "dev/bench/results/v0.3.0/refbox-amd64/summary.json")
			},
			want: "that artefact is not in this tree",
		},
		{
			name: "the row is typed into the page rather than generated",
			tier: Tier1,
			spoil: func(tb testing.TB, root string) {
				rewrite(tb, root, "README.md",
					"# Benchmarks\n\n| Adapter | Raw client | difference |\n|---|---|---:|\n"+
						"| `driver/example` | example.test/client | 0 |\n")
			},
			want: "renders no generated row",
		},
		{
			name: "the published table carries no difference column",
			tier: Tier1,
			spoil: func(tb testing.TB, root string) {
				rewrite(tb, root, "README.md", benchmarksPage(
					"| Adapter | Raw client | adapter ns/op | raw ns/op |",
					"| `driver/example` | example.test/client | 1 | 1 |"))
			},
			want: "no difference column",
		},
		{
			name: "a newer campaign has run and the published rows still name the older one",
			tier: Tier1,
			spoil: func(tb testing.TB, root string) {
				campaign(tb, root, "v0.4.0")
			},
			want: "regenerated from the newest campaign",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := overheadTree(t)
			tc.spoil(t, root)

			_, complaints, err := CheckOverheadBenchmark(filepath.Join(root, "driver", "example"), tc.tier)
			if err != nil {
				t.Fatalf("reading the tree: %v", err)
			}
			if !strings.Contains(strings.Join(complaints, "\n"), tc.want) {
				t.Errorf("the check should say %q, and it said: %v", tc.want, complaints)
			}
		})
	}
}

// The clause about the release belongs to the tier that owes a benchmark every
// release and to no other, because nothing here reads the calendar a schedule
// is kept against.
func TestTheReleaseClauseIsTheTierOneObligation(t *testing.T) {
	root := overheadTree(t)
	campaign(t, root, "v0.4.0")

	for _, tier := range []Tier{Tier2, TierCommunity, TierUnstated} {
		_, complaints, err := CheckOverheadBenchmark(filepath.Join(root, "driver", "example"), tier)
		if err != nil {
			t.Fatalf("reading the tree: %v", err)
		}
		if len(complaints) > 0 {
			t.Errorf("at %v the benchmark is not owed on every release: %v", tier, complaints)
		}
	}
}

// The manifest names the version being prepared, and a campaign for it can only
// be run once that version's code is settled, so a rule comparing the two fails
// for the whole of the preparation and can be satisfied at no moment before the
// campaign. This is that window: the manifest has moved to the next version,
// the newest campaign is still the last release's, and the published rows name
// it, which is everything that is true of the tree at the time. What the
// release itself owes is the release gate's to refuse, and it does, by reading
// the results directory the tag names.
func TestPreparingAVersionIsNotAStaleBenchmark(t *testing.T) {
	root := overheadTree(t)
	rewrite(t, root, "compatibility.json", `{"root":"v0.4.0","modules":{}}`)

	published, complaints, err := CheckOverheadBenchmark(filepath.Join(root, "driver", "example"), Tier1)
	if err != nil {
		t.Fatalf("reading the tree: %v", err)
	}
	if len(complaints) > 0 {
		t.Errorf("preparing a version is not a defect in the published rows: %v", complaints)
	}
	if published.Releasing != "v0.4.0" || published.Newest != "v0.3.0" {
		t.Errorf("the report should say what is being prepared and what has been measured, "+
			"and it says releasing=%q newest=%q", published.Releasing, published.Newest)
	}
}

// Campaign directories are compared by their numbers and not as text, or v1.9.0
// would be newer than v1.10.0 and the rows of a later release would pass as the
// newest measurement.
func TestTheNewestCampaignIsTheHighestVersionRatherThanTheLastName(t *testing.T) {
	for _, pair := range []struct{ older, newer string }{
		{"v1.9.0", "v1.10.0"},
		{"v9.1.0", "v10.1.0"},
		{"v1.2.9", "v1.2.10"},
	} {
		t.Run(pair.newer, func(t *testing.T) {
			root := overheadTree(t)
			campaign(t, root, pair.older)
			campaign(t, root, pair.newer)
			newest, err := newestCampaign(root)
			if err != nil {
				t.Fatal(err)
			}
			if newest != pair.newer {
				t.Errorf("the newest campaign is %q, want %q", newest, pair.newer)
			}
		})
	}
}

// A tree with no manifest is not a tree with a stale benchmark. The release
// apparatus refuses a missing manifest on its own, and a driver's own test run
// discovering it would send whoever met the failure to the wrong place.
func TestAMissingManifestDecidesNothingAboutTheRelease(t *testing.T) {
	root := overheadTree(t)
	remove(t, root, "compatibility.json")

	published, complaints, err := CheckOverheadBenchmark(filepath.Join(root, "driver", "example"), Tier1)
	if err != nil {
		t.Fatalf("reading the tree: %v", err)
	}
	if len(complaints) > 0 {
		t.Errorf("a tree with no manifest should not fail the item: %v", complaints)
	}
	if published.Releasing != "" {
		t.Errorf("nothing should be releasing, got %q", published.Releasing)
	}
}

// A driver in the root module is owed no such benchmark, and one outside this
// repository keeps its figures somewhere this check cannot read. Both report
// why rather than failing, which is what keeps the failures above meaningful.
func TestTheItemIsNotDecidedWhereThereIsNoRawClient(t *testing.T) {
	root := overheadTree(t)

	if why := overheadUndecidable(Subject{Package: root}); !strings.Contains(why, "root module") {
		t.Errorf("a driver in the root module owes no benchmark against a client: %q", why)
	}
	if why := overheadUndecidable(Subject{}); !strings.Contains(why, "no package directory") {
		t.Errorf("a subject with no package names one: %q", why)
	}

	remove(t, root, "README.md")
	if why := overheadUndecidable(Subject{Package: filepath.Join(root, "driver", "example")}); !strings.Contains(why, "README.md") {
		t.Errorf("a tree with no benchmarks document should say so: %q", why)
	}
}

// unpublish turns the tree into one that defines its benchmark and publishes no
// run of it, which is what a checkout without the results directory is.
func unpublish(tb testing.TB, root string) {
	tb.Helper()
	if err := os.RemoveAll(filepath.Join(root, "dev", "bench", "results")); err != nil {
		tb.Fatal(err)
	}
	rewrite(tb, root, "dev/bench/tables/drivers.read.json", `{
	  "kind": "overhead",
	  "results": "",
	  "rows": [{"label": "`+"`driver/example`"+`", "raw": "example.test/client"}]
	}`)
	rewrite(tb, root, "README.md", "# Benchmarks\n\nNo run is published.\n")
}

// A tree that publishes no results leaves the item undecided and says so,
// because there are no figures in it to hold a driver to.
func TestATreeWithNoPublishedResultsLeavesTheItemUndecided(t *testing.T) {
	root := overheadTree(t)
	unpublish(t, root)
	why := overheadUndecidable(Subject{Package: filepath.Join(root, "driver", "example")})
	if !strings.Contains(why, "no benchmark results are published in this tree") {
		t.Errorf("the reason should say that nothing is published, got %q", why)
	}
}

// Each of these has some sign of a run or a benchmark that is not properly
// defined, so the check has to run, and has to fail.
func TestAnIncompletePublicationIsStillChecked(t *testing.T) {
	for _, tc := range []struct {
		name  string
		spoil func(tb testing.TB, root string)
	}{
		{"a table names a run that is not here", func(tb testing.TB, root string) {
			rewrite(tb, root, "dev/bench/tables/drivers.read.json", `{
			  "kind": "overhead",
			  "results": "dev/bench/results/v0.3.0/refbox-amd64",
			  "rows": [{"label": "`+"`driver/example`"+`", "raw": "example.test/client"}]
			}`)
		}},
		{"the page still renders a row", func(tb testing.TB, root string) {
			rewrite(tb, root, "README.md", benchmarksPage("| Adapter | Raw client | difference |",
				"| `driver/example` | example.test/client | 0 |"))
		}},
		{"a campaign is here and no table draws from it", func(tb testing.TB, root string) {
			campaign(tb, root, "v0.4.0")
		}},
		{"a release directory is here without its summary", func(tb testing.TB, root string) {
			if err := os.MkdirAll(filepath.Join(root, "dev", "bench", "results", "v0.4.0"), 0o755); err != nil {
				tb.Fatal(err)
			}
		}},
		{"no table prices the driver", func(tb testing.TB, root string) {
			remove(tb, root, "dev/bench/tables/drivers.read.json")
		}},
		{"the table names no client", func(tb testing.TB, root string) {
			rewrite(tb, root, "dev/bench/tables/drivers.read.json",
				`{"kind": "overhead", "results": "", "rows": [{"label": "`+"`driver/example`"+`"}]}`)
		}},
		{"the table does not parse", func(tb testing.TB, root string) {
			rewrite(tb, root, "dev/bench/tables/drivers.read.json", `{"kind": "overhead",`)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := overheadTree(t)
			unpublish(t, root)
			tc.spoil(t, root)
			dir := filepath.Join(root, "driver", "example")
			if why := overheadUndecidable(Subject{Package: dir}); why != "" {
				t.Errorf("the check should run, and it was skipped: %s", why)
			}
			if _, complaints, err := CheckOverheadBenchmark(dir, Tier2); err == nil && len(complaints) == 0 {
				t.Error("the check should fail, and it found nothing wrong")
			}
		})
	}
}

// A row a filter or a missing artefact kept out of the page is a row the reader
// never sees, so the rows this check reads are the ones inside a generated
// region and the header is the one above them.
func TestOnlyGeneratedRowsCount(t *testing.T) {
	page := "| typed | outside |\n|---|---|\n| a row nobody generated | here |\n" +
		benchmarksPage("| Adapter | difference |", "| `driver/example` | 0 |")

	rows := generatedRows(page)
	if len(rows) != 1 {
		t.Fatalf("one row is inside a region, got %d: %v", len(rows), rows)
	}
	if !strings.Contains(rows[0].row, "driver/example") {
		t.Errorf("the generated row should be the one found, got %q", rows[0].row)
	}
	if !strings.Contains(rows[0].header, "difference") {
		t.Errorf("the row should carry its own table's header, got %q", rows[0].header)
	}
}

// Two artefacts from two campaigns are two measurements, and naming one of them
// would let the older half pass on the newer half's date.
func TestARowSetDrawnFromTwoReleasesNamesNeither(t *testing.T) {
	if got := releaseOf([]string{"dev/bench/results/v0.2.0/refbox-amd64", "dev/bench/results/v0.3.0/refbox-amd64"}); got != "" {
		t.Errorf("two releases should name neither, got %q", got)
	}
	if got := releaseOf([]string{"dev/bench/results/v0.3.0/refbox-amd64"}); got != "v0.3.0" {
		t.Errorf("one release should be read from the path, got %q", got)
	}
	if got := releaseOf([]string{"somewhere/else"}); got != "" {
		t.Errorf("a path that is not a results directory names no release, got %q", got)
	}
}

// remove deletes one file of a tree a test owns.
func remove(tb testing.TB, root, path string) {
	tb.Helper()
	if err := os.Remove(filepath.Join(root, filepath.FromSlash(path))); err != nil {
		tb.Fatal(err)
	}
}

// rewrite replaces one file of a tree a test owns.
func rewrite(tb testing.TB, root, path, body string) {
	tb.Helper()
	if err := os.WriteFile(filepath.Join(root, filepath.FromSlash(path)), []byte(body), 0o644); err != nil {
		tb.Fatal(err)
	}
}
