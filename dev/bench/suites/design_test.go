package suites

import (
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"testing"
)

func TestRegisteredCriteriaHaveDesignQuestions(t *testing.T) {
	design, err := os.ReadFile(filepath.Join("..", "..", "..", "docs", "design.md"))
	if err != nil {
		t.Fatal(err)
	}
	// Experiments refer to these rows by number, so a gap can silently
	// detach a benchmark from its question even when the suite still runs.
	rows := regexp.MustCompile(`(?m)^\| ([0-9]+) \| [^|\n]+ \|$`).FindAllSubmatch(design, -1)
	if len(rows) == 0 {
		t.Fatal("design.md has no numbered questions")
	}
	for i, row := range rows {
		if got, want := string(row[1]), strconv.Itoa(i+1); got != want {
			t.Fatalf("design question %d has ID %s, want %s", i+1, got, want)
		}
	}
	for _, suite := range All() {
		for _, id := range suite.Criteria {
			if id < 1 || id > len(rows) {
				t.Errorf("suite %q cites criterion %d outside the design's 1–%d", suite.Name, id, len(rows))
			}
		}
	}
}
