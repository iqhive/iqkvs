// Command register validates experiment records and prints a Markdown summary.
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"

	"github.com/iqhive/iqkvs/internal/sequtil"
	"github.com/iqhive/iqkvs/internal/stringutil"
)

const (
	experimentsDir = "dev/experiments"

	// Repository URLs keep evidence links independent of where the index is rendered.
	recordURL = "https://github.com/iqhive/iqkvs/blob/main/" + experimentsDir + "/"
)

var frontRe = regexp.MustCompile(`(?s)\A---\n(.*?)\n---\n`)

// Cross-references use record IDs so directories can be renamed.
var refRe = regexp.MustCompile(`\bE-[0-9]{4}\b`)

// entry is one experiment's front matter.
type entry struct {
	dir      string
	ID       string
	Title    string
	DP       string
	Date     string
	Machine  string
	Status   string // adopted | rejected | provisional | superseded
	Metric   string
	Baseline string
	Result   string
	Delta    string
	Raw      string
	// refs are the identifiers of other records this one cites, in the order
	// they first appear, so that a refusal names them the way the file does.
	refs []string
}

var validStatus = []string{"adopted", "rejected", "provisional", "superseded"}

func main() {
	check := flag.Bool("check", false, "validate experiment records without printing the summary")
	flag.Parse()

	entries, err := load(experimentsDir)
	if err != nil {
		fatal(err)
	}
	if !*check {
		if _, err := os.Stdout.Write(render(entries)); err != nil {
			fatal(err)
		}
	}
}

func load(dir string) ([]entry, error) {
	dirEntries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}

	var out []entry
	for _, d := range dirEntries {
		if !d.IsDir() {
			continue
		}
		path := filepath.Join(dir, d.Name(), "RESULT.md")
		b, rerr := os.ReadFile(path)
		if rerr != nil {
			if os.IsNotExist(rerr) {
				return nil, fmt.Errorf("%s has no RESULT.md; every experiment records what it measured", filepath.Join(dir, d.Name()))
			}
			return nil, rerr
		}
		m := frontRe.FindSubmatch(b)
		if m == nil {
			return nil, fmt.Errorf("%s: no front matter", path)
		}
		e := parse(string(m[1]))
		e.dir = d.Name()
		if e.Title == "" {
			return nil, fmt.Errorf("%s: front matter has no title", path)
		}
		if !slices.Contains(validStatus, e.Status) {
			return nil, fmt.Errorf("%s: status %q is not one of %s", path, e.Status, strings.Join(validStatus, ", "))
		}
		e.refs = crossReferences(b, e.ID)
		out = append(out, e)
	}
	if err := checkIdentifiers(out); err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].DP != out[j].DP {
			return out[i].DP < out[j].DP
		}
		return out[i].dir < out[j].dir
	})
	return out, nil
}

// crossReferences returns the experiment identifiers a record cites, less its
// own, in first-appearance order.
//
// A record's own identifier appears in its front matter and often again in its
// prose, and neither is a citation, so it is removed rather than resolved
// against itself.
func crossReferences(b []byte, own string) []string {
	var out []string
	seen := map[string]bool{}
	for _, id := range refRe.FindAllString(string(b), -1) {
		if id == own || seen[id] {
			continue
		}
		seen[id] = true
		out = append(out, id)
	}
	return out
}

// checkIdentifiers holds the records' own identifiers to the two things a
// reader needs of them: that an identifier names one record, and that an
// identifier a record cites names a record at all.
//
// Both are silent failures otherwise. Two records sharing an identifier make
// every citation of it ambiguous, and the register renders the pair without
// remarking on it; a citation of an identifier nobody carries sends a reader
// looking for a record that was renamed, withdrawn or never written, which is
// the same dead end as a decision citing a suite that does not exist.
func checkIdentifiers(entries []entry) error {
	byID := map[string]string{}
	for _, e := range entries {
		if e.ID == "" {
			return fmt.Errorf("%s has no id; a record is cited by its identifier and one without it cannot be", e.dir)
		}
		if first, taken := byID[e.ID]; taken {
			return fmt.Errorf("%s and %s both carry id %s; an identifier names one record, or every citation of it is ambiguous",
				first, e.dir, e.ID)
		}
		byID[e.ID] = e.dir
	}
	for _, e := range entries {
		for _, ref := range e.refs {
			if _, known := byID[ref]; !known {
				return fmt.Errorf("%s cites %s and no record carries that id; either the record it means is missing or the citation is stale",
					e.dir, ref)
			}
		}
	}
	return nil
}

func parse(front string) entry {
	var e entry

	advance, finish := sequtil.Pull(stringutil.
		SplitSeq(front, "\n"))
	defer finish()
	for {
		line, available := advance()
		if !available {
			break
		}

		key, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		value = unquote(strings.TrimSpace(value))
		switch key {
		case "id":
			e.ID = value
		case "title":
			e.Title = value
		case "dp":
			e.DP = value
		case "date":
			e.Date = value
		case "machine":
			e.Machine = value
		case "status":
			e.Status = value
		case "metric":
			e.Metric = value
		case "baseline":
			e.Baseline = value
		case "result":
			e.Result = value
		case "delta_pct":
			e.Delta = value
		case "raw":
			e.Raw = value
		}

	}
	finish()

	return e
}

func unquote(s string) string {
	if len(s) >= 2 && (s[0] == '"' && s[len(s)-1] == '"' || s[0] == '\'' && s[len(s)-1] == '\'') {
		return s[1 : len(s)-1]
	}
	return s
}

func render(entries []entry) []byte {
	var b strings.Builder
	b.WriteString("<!-- Generated by dev/tools/cmd/register from dev/experiments/*/RESULT.md. Do not edit. -->\n\n")
	b.WriteString("# Optimization register\n\n")
	b.WriteString("This index summarizes the supplied experiment records.\n")
	b.WriteString("Rejections are listed as carefully as adoptions: knowing that an idea was\n")
	b.WriteString("tried and did not pay is what stops it being tried again by accident, and it\n")
	b.WriteString("is what makes a reconsideration trigger meaningful when hardware or the Go\n")
	b.WriteString("runtime changes.\n\n")

	if len(entries) == 0 {
		b.WriteString("No experiment result files are retained in dev/experiments. No measured optimization outcome is established by this register.\n\n")
		b.WriteString("## Recording an experiment\n\n")
		b.WriteString(recordingHowTo)
		return []byte(b.String())
	}

	counts := map[string]int{}
	for _, e := range entries {
		counts[e.Status]++
	}
	var parts []string
	for _, s := range validStatus {
		if counts[s] > 0 {
			parts = append(parts, fmt.Sprintf("%d %s", counts[s], s))
		}
	}
	fmt.Fprintf(&b, "%d experiments: %s.\n\n", len(entries), strings.Join(parts, ", "))

	b.WriteString("| Experiment | Criterion | Metric | Baseline | Result | Change | Machine | Status |\n")
	b.WriteString("|---|---|---|---|---|---|---|---|\n")
	for _, e := range entries {
		fmt.Fprintf(&b, "| [%s](%s%s/RESULT.md) | %s | %s | %s | %s | %s | %s | %s |\n",
			e.Title, recordURL, e.dir, dash(e.DP), dash(e.Metric), dash(e.Baseline), dash(e.Result),
			dash(e.Delta), dash(e.Machine), e.Status)
	}

	b.WriteString("\n## Recording an experiment\n\n")
	b.WriteString(recordingHowTo)
	return []byte(b.String())
}

const recordingHowTo = "Create `dev/experiments/<slug>/RESULT.md` with front matter:\n\n" +
	"```yaml\n" +
	"---\n" +
	"id: \"0001\"\n" +
	"title: \"SWAR probe instead of byte-at-a-time\"\n" +
	"dp: \"criterion 8\"\n" +
	"date: YYYY-MM-DD\n" +
	"machine: refbox-amd64\n" +
	"status: adopted        # adopted | rejected | provisional | superseded\n" +
	"metric: \"Get p50, 1e6 keys, uniform\"\n" +
	"baseline: \"24.1 ns\"\n" +
	"result: \"19.8 ns\"\n" +
	"delta_pct: \"-17.8\"\n" +
	"raw: \"path/to/measurement.txt\"\n" +
	"---\n" +
	"```\n\n" +
	"Then say, in prose, what was tried, why it might have worked, and what the\n" +
	"measurement actually showed.\n\n" +
	"The status says what the number is worth, not what became of the code: what\n" +
	"shipped is in the record's own prose. A result from a machine\n" +
	"marked provisional is recorded as `provisional`, never as `adopted`, and\n" +
	"there is no exemption to that. A record whose alternatives were eliminated\n" +
	"by a quantity the machine cannot change, which in practice means an\n" +
	"allocation count or a byte count, says so in its prose, because that part of\n" +
	"it survives a quieter machine; the status field still says `provisional`,\n" +
	"because the field is about the machine and the machine is provisional. A\n" +
	"count that settles a rejection does not settle an adoption either: a record\n" +
	"says which comparison chose the shape that shipped, and where that\n" +
	"comparison is a timing, a timing is what the record rests on.\n"

func dash(s string) string {
	if strings.TrimSpace(s) == "" {
		return "—"
	}
	return s
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "register:", err)
	os.Exit(2)
}
