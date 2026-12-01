// Command notes assembles release notes from committed artifacts.
//
// Release notes are the one document where a performance claim is most likely
// to be typed by hand, so they are assembled rather than written: the summary
// comes from the changelog, the comparison from the benchmark artifacts, the
// fuzzing hours from the ledger, the overhead waivers from the register and the
// artefact together, and the version matrix from the compatibility manifest.
// Anything a person adds goes in the changelog, where it is reviewed.
//
// Nothing here asserts that a step of the release happened. Every sentence is
// either read out of a file beside it or says plainly that nothing in the tree
// records the thing it is about. The document is read by people who cannot run
// the checks themselves, which is exactly why a clause in it with nothing
// behind it is worse than the same clause anywhere else.
//
// Usage:
//
//	go run ./dev/release/cmd/notes -tag v0.2.0
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/iqhive/iqkvs/dev/release/internal/gate"
	"github.com/iqhive/iqkvs/dev/release/internal/waiver"
)

func main() {
	var (
		tag    string
		root   string
		commit string
	)
	flag.StringVar(&tag, "tag", "", "tag being released (required)")
	flag.StringVar(&root, "root", ".", "repository root")
	flag.StringVar(&commit, "commit", "",
		"the commit being released, defaulting to the one the tag points at, or to HEAD while the tag does not exist")
	flag.Parse()

	if tag == "" {
		fmt.Fprintln(os.Stderr, "notes: -tag is required")
		os.Exit(2)
	}
	released := releasedCommit(root, tag, commit)

	notes := assemble(root, tag, released)
	if err := fits(notes); err != nil {
		fmt.Fprintln(os.Stderr, "notes:", err)
		os.Exit(1)
	}
	fmt.Print(notes)
}

// The length of a release's body. GitHub refuses one over githubLimit
// characters, and the maintainer keeps the notes to maxNotes so that they fit
// with room to spare; the changelog's section for the version is where they
// are made shorter.
const (
	githubLimit = 125_000
	maxNotes    = 120_000
)

// fits refuses notes longer than maxNotes characters. It is checked here, as
// well as by this package's test of the tree's own notes, because the release
// workflow runs this command after the tag is pushed, and a body GitHub
// refuses then is a release that has to be made again.
func fits(notes string) error {
	if n := utf8.RuneCountInString(notes); n > maxNotes {
		return fmt.Errorf("the notes come to %d characters, over the %d they are kept to (GitHub takes %d); "+
			"shorten this version's section of CHANGELOG.md", n, maxNotes, githubLimit)
	}
	return nil
}

// assemble is the release notes for tag, as the command prints them.
func assemble(root, tag string, released commitSource) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# %s\n\n", tag)

	b.WriteString(section("Changes", changelogSection(root, tag)))
	b.WriteString(section("Incompatible API changes", apiChanges(root)))
	b.WriteString(section("Performance", performance(root, tag, released)))
	b.WriteString(section("Overhead waivers", waivers(root, tag, released.sha)))
	b.WriteString(section("How this tag was made", process(root, tag, released)))
	b.WriteString(section("Reliability", reliability(root)))
	b.WriteString(section("Compatibility", compatibility(root)))
	b.WriteString(section("Contributors", contributors(root, tag, released)))
	b.WriteString(section("Status", status(tag)))
	return b.String()
}

// apiChanges lists the incompatible changes dev/gates/apidiff.txt accepts
// since the release commit it names, which is the list a caller upgrading has
// to read. The gate fails a tree with an incompatible change the file does not
// list, and a listed change that no longer happens, so the list is exactly
// what apidiff found in the tree it was checked in.
func apiChanges(root string) string {
	b, err := os.ReadFile(filepath.Join(root, "dev", "gates", "apidiff.txt"))
	if err != nil {
		return ""
	}
	var rev string
	var changes []string
	for line := range strings.SplitSeq(string(b), "\n") {
		switch {
		case strings.HasPrefix(line, "# baseline "):
			rev = strings.TrimSpace(strings.TrimPrefix(line, "# baseline "))
		case line == "" || strings.HasPrefix(line, "#"):
		default:
			changes = append(changes, line)
		}
	}
	if rev == "" {
		return ""
	}
	if rev == "none" {
		return "This is the first release, so there is no earlier release for apidiff to compare\n" +
			"against and no change can break a caller of one."
	}
	if len(changes) == 0 {
		return fmt.Sprintf("apidiff finds no incompatible change to a released package since `%s`,\n"+
			"the release commit `dev/gates/apidiff.txt` compares against.", rev)
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "Since `%s`, the release commit `dev/gates/apidiff.txt` compares against,\n"+
		"apidiff finds these, and each was accepted in the commit that made it:\n\n", rev)
	for _, c := range changes {
		fmt.Fprintf(&sb, "- %s\n", c)
	}
	return sb.String()
}

// contributors names the authors of the commits since the previous tag of the
// same module, read from git rather than typed, so that the list is the
// history's and nobody's recollection of it.
func contributors(root, tag string, released commitSource) string {
	if released.sha == "" {
		return ""
	}
	out, err := git(root, "tag", "--list")
	if err != nil {
		return ""
	}
	prev := previousTag(tag, strings.Fields(out))
	span, since := released.sha, "in the history up to this release"
	if prev != "" {
		span, since = prev+".."+released.sha, "since `"+prev+"`"
	}
	log, err := git(root, "log", "--format=%aN", span)
	if err != nil || log == "" {
		return ""
	}
	seen := map[string]bool{}
	var names []string
	for name := range strings.SplitSeq(log, "\n") {
		if name = strings.TrimSpace(name); name != "" && !seen[name] {
			seen[name] = true
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return fmt.Sprintf("The commits %s are by %s.", since, strings.Join(names, ", "))
}

// previousTag returns the greatest tag of tag's own module that is older than
// tag, or "" where there is none. A module tag is driver/redis/v0.3.0 and a
// root tag is v0.3.0, so the module is everything before the version.
func previousTag(tag string, tags []string) string {
	prefix, version := "", tag
	if i := strings.LastIndex(tag, "/v"); i >= 0 {
		prefix, version = tag[:i+1], tag[i+1:]
	}
	var best string
	for _, t := range tags {
		if !strings.HasPrefix(t, prefix) || strings.Contains(t[len(prefix):], "/") {
			continue
		}
		v := t[len(prefix):]
		if _, _, ok := parseVersion(v); !ok {
			continue
		}
		if compareVersions(v, version) < 0 && (best == "" || compareVersions(v, best[len(prefix):]) > 0) {
			best = t
		}
	}
	return best
}

// compareVersions orders two vMAJOR.MINOR.PATCH[-PRE] versions the way semantic
// versioning does, closely enough for tags this repository makes: numerically
// by the three numbers, and a pre-release before its release. A version that
// does not parse sorts first; previousTag skips one before comparing.
func compareVersions(a, b string) int {
	pa, preA, okA := parseVersion(a)
	pb, preB, okB := parseVersion(b)
	switch {
	case !okA && !okB:
		return strings.Compare(a, b)
	case !okA:
		return -1
	case !okB:
		return 1
	}
	for i := range pa {
		if pa[i] != pb[i] {
			if pa[i] < pb[i] {
				return -1
			}
			return 1
		}
	}
	switch {
	case preA == preB:
		return 0
	case preA == "":
		return 1
	case preB == "":
		return -1
	}
	return strings.Compare(preA, preB)
}

func parseVersion(v string) ([3]int, string, bool) {
	var out [3]int
	if !strings.HasPrefix(v, "v") {
		return out, "", false
	}
	core, pre, _ := strings.Cut(v[1:], "-")
	parts := strings.Split(core, ".")
	if len(parts) != 3 {
		return out, "", false
	}
	for i, p := range parts {
		n, err := strconv.Atoi(p)
		if err != nil || n < 0 {
			return out, "", false
		}
		out[i] = n
	}
	return out, pre, true
}

// status is the one claim this document makes about the project rather than
// about the release, so it has to be true of the tag being made. It was printed
// unconditionally, which for a v1 tag would have published a paragraph saying
// the release was before v1.
func status(tag string) string {
	if !gate.PreV1(tag) {
		return "The API is frozen at v1 under the compatibility policy in `docs/versioning.md`."
	}
	return "Pre-v1: the API is not frozen, and every default is provisional until its\n" +
		"criterion benchmark has run on a machine whose results may be quoted."
}

// commitSource is the commit a release is being cut at and how that was
// decided, because a document comparing it with an artefact's commit has to say
// which commit it compared.
type commitSource struct {
	// sha is the commit, or empty where none could be decided.
	sha string
	// how names where it came from, so that a reader can tell the tag's own
	// commit from this tree's HEAD.
	how string
}

// releasedCommit decides the commit this tag publishes.
//
// A tag that exists names its own commit. A tag that does not exist yet is
// being prepared, and the commit it would name is HEAD; saying so is better
// than omitting the comparison, because the comparison is how a reader learns
// that an artefact was measured somewhere else. A machine with no git decides
// nothing, and the sentences that rest on it say that rather than guessing.
func releasedCommit(root, tag, given string) commitSource {
	if given != "" {
		return commitSource{given, "named on the command line, which is what the release workflow passes"}
	}
	if out, err := git(root, "rev-list", "-n", "1", tag); err == nil && out != "" {
		return commitSource{out, "the commit `" + tag + "` points at"}
	}
	if out, err := git(root, "rev-parse", "HEAD"); err == nil && out != "" {
		return commitSource{out, "this tree's HEAD, because `" + tag + "` is not a tag here yet"}
	}
	return commitSource{}
}

// git runs one read-only git command and returns its trimmed output.
func git(root string, args ...string) (string, error) {
	cmd := exec.Command("git", args...)
	cmd.Dir = root
	out, err := cmd.Output()
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(out)), nil
}

func section(title, body string) string {
	if strings.TrimSpace(body) == "" {
		return ""
	}
	return "## " + title + "\n\n" + strings.TrimSpace(body) + "\n\n"
}

// changelogSection extracts the entry for this version, or the unreleased
// section if the changelog has not been rolled yet.
//
// The version is the tag's last element: the changelog has one entry for a
// version, which every module released at it shares, so driver/redis/v0.9.1
// reads the entry for 0.9.1. It looked for an entry headed with the whole tag,
// which no changelog has, so a module's notes took the unreleased section,
// and once the changelog was rolled for the release that section was empty.
func changelogSection(root, tag string) string {
	b, err := os.ReadFile(filepath.Join(root, "CHANGELOG.md"))
	if err != nil {
		return ""
	}
	lines := strings.Split(string(b), "\n")
	version := strings.TrimPrefix(tag[strings.LastIndex(tag, "/")+1:], "v")
	want := []string{"## [" + version + "]", "## [Unreleased]"}
	for _, heading := range want {
		start := -1
		for i, l := range lines {
			if strings.HasPrefix(l, heading) {
				start = i + 1
				break
			}
		}
		if start < 0 {
			continue
		}
		end := len(lines)
		for i := start; i < len(lines); i++ {
			if strings.HasPrefix(lines[i], "## ") {
				end = i
				break
			}
		}
		return strings.TrimSpace(strings.Join(lines[start:end], "\n"))
	}
	return ""
}

// performance says what the figures in this release were measured on.
//
// It named the machine directories and stopped there, which is the shortest
// true sentence about an artefact and not the one a reader needs: a directory
// name does not say that the machine may not be quoted, and it does not say
// that the run was made at some other commit. Both are in the manifest beside
// the figures, and a release note that omits them publishes a number as though
// it were a public claim.
func performance(root, tag string, released commitSource) string {
	dir := filepath.Join(root, "dev", "bench", "results", tag)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "No benchmark artifacts accompany this release. Every figure in the\n" +
			"documentation remains `[target]`."
	}
	var sb strings.Builder
	found := 0
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		env, eerr := gate.ReadEnvironment(root, tag, e.Name())
		if eerr != nil {
			continue
		}
		found++
		fmt.Fprintf(&sb, "- `%s`", e.Name())
		switch {
		case env.Mixed():
			// A directory measured across revisions corresponds to none of
			// them, so the gate refuses it whichever commit the tag publishes.
			fmt.Fprintf(&sb, ", measured across %s rather than at one commit", env.Measured())
			if released.sha != "" {
				fmt.Fprintf(&sb, ", so not at the commit this tag publishes (%s, %s)",
					gate.Short(released.sha), released.how)
			}
		case env.Commit != "":
			fmt.Fprintf(&sb, ", measured at %s", env.Measured())
			switch {
			case released.sha == "":
				sb.WriteString(", and nothing here could decide which commit this tag publishes")
			case released.sha != env.Commit:
				fmt.Fprintf(&sb, ", which is not the commit this tag publishes (%s, %s)",
					gate.Short(released.sha), released.how)
			default:
				sb.WriteString(", which is the commit this tag publishes")
			}
		}
		sb.WriteString(".\n")
		if env.Dirty {
			sb.WriteString("  The tree carried uncommitted changes, so the run corresponds to no commit at all.\n")
		}
		switch {
		case env.Machine.Status != "":
			fmt.Fprintf(&sb, "  The machine profile records this machine as %s. %s\n",
				env.Machine.Status, env.Machine.Caveat)
		default:
			if env.Machine.Provisional {
				fmt.Fprintf(&sb, "  The machine is marked provisional in its own profile. %s\n", env.Machine.Caveat)
			}
		}
	}
	if found == 0 {
		return ""
	}
	sb.WriteString("\nRaw data, environment manifests and checksums are in `dev/bench/results/" + tag + "/`.")
	return sb.String()
}

// waivers renders section 39's overhead waivers: the register says which
// cells each waiver is about and what was investigated, and the artefact says
// what those cells cost.
//
// The figures are read rather than written for the reason the whole of this
// command exists. A waiver is the one paragraph of a release note whose numbers
// a reader is most likely to act on, and a waiver quoting a run that has since
// been replaced is a number that outlives its measurement.
func waivers(root, tag, revision string) string {
	reg, err := waiver.ReadAt(root, revision)
	if err != nil {
		return "Waiver evidence is unavailable for this revision."
	}
	overruns, err := waiver.Overruns(root, tag)
	if err != nil {
		return ""
	}
	if len(reg.Waivers) == 0 && len(overruns) == 0 {
		return ""
	}
	cov := waiver.Compare(reg, overruns)

	var sb strings.Builder
	sb.WriteString("Section 39 admits a driver beyond the section 3 overhead budget through an\n")
	sb.WriteString("investigation and a waiver here with a tracking issue. Each waiver names the\n")
	sb.WriteString("cells it is about; what those cells cost is read out of this release's artefact\n")
	sb.WriteString("rather than written into this document.\n")

	var unmeasured []waiver.Waiver
	for _, w := range reg.Waivers {
		groups := cov.Covered[w.ID]
		if len(groups) == 0 {
			unmeasured = append(unmeasured, w)
			continue
		}
		fmt.Fprintf(&sb, "\n### %s\n\n", w.Title)
		fmt.Fprintf(&sb, "%s\n\n", wrap(w.Reason))
		fmt.Fprintf(&sb, "Investigated in %s: %s.\n", w.Record, w.Investigation)
		switch w.Issue {
		case "":
			sb.WriteString("Tracking issue: none has been filed. Section 39 asks for one, and this\n" +
				"waiver is carried here and in the decision until it exists.\n")
		default:
			fmt.Fprintf(&sb, "Tracking issue: %s.\n", w.Issue)
		}
		sb.WriteString("\nThe cells, and what each adds over the raw client per operation:\n\n")
		for _, g := range groups {
			fmt.Fprintf(&sb, "- `%s` on `%s`: %s over a target of %s, across %s.\n",
				g.Cell(), g.Machine, allocations(g.Added), allocations(g.Target), cells(g.Cells))
		}
	}

	// A waiver whose cells this artefact did not measure is still a waiver, and
	// a section that left it out read as a release with none: the release suite
	// measures the memory engines, and both waivers are about drivers.
	if len(unmeasured) > 0 {
		sb.WriteString("\nThese exceptions are unverified because this release's artefact did not measure the cells they\n" +
			"are about, so no figure is quoted for them here:\n\n")
		for _, w := range unmeasured {
			issue := "none has been filed"
			if w.Issue != "" {
				issue = w.Issue
			}
			fmt.Fprintf(&sb, "- %s, investigated in %s: %s. Tracking issue: %s.\n",
				w.Title, w.Record, w.Investigation, issue)
		}
	}

	if len(cov.Uncovered) > 0 {
		sb.WriteString("\nBeyond the budget and waived by nobody, which section 39 does not permit:\n\n")
		for _, g := range cov.Uncovered {
			fmt.Fprintf(&sb, "- `%s` on `%s`: %s over a target of %s.\n",
				g.Cell(), g.Machine, allocations(g.Added), allocations(g.Target))
		}
	}
	if len(cov.MultiKey) > 0 {
		fmt.Fprintf(&sb, "\n%s in this artefact carry the same column on a multi-key path. "+
			"Section 3's sentence is about a single-key read, so this release claims no waiver for them; "+
			"what they cost is in the artefact and in the decisions that discuss them.\n",
			groupsOfCells(len(cov.MultiKey)))
	}
	return sb.String()
}

// wrap breaks a paragraph the register holds as one line, because the rest of
// this document is written to a width a person reads in a terminal and a single
// long line is the one part of a generated page that looks machine-made.
func wrap(text string) string {
	const width = 78
	var out strings.Builder
	column := 0
	for i, word := range strings.Fields(text) {
		switch {
		case i == 0:
			column = len(word)
		case column+1+len(word) > width:
			out.WriteString("\n")
			column = len(word)
		default:
			out.WriteString(" ")
			column += 1 + len(word)
		}
		out.WriteString(word)
	}
	return out.String()
}

// allocations renders a counted figure with its unit, so that a reader meets a
// number that says what it is.
func allocations(n float64) string {
	if n == 1 {
		return "1 allocation"
	}
	return strconv.FormatFloat(n, 'f', -1, 64) + " allocations"
}

func cells(n int) string {
	if n == 1 {
		return "1 cell"
	}
	return strconv.Itoa(n) + " cells"
}

func groupsOfCells(n int) string {
	if n == 1 {
		return "One group of cells"
	}
	return strconv.Itoa(n) + " groups of cells"
}

func reliability(root string) string {
	b, err := os.ReadFile(filepath.Join(root, "dev", "fuzz", "ledger.json"))
	if err != nil {
		return ""
	}
	var ledger struct {
		CPUHours      float64 `json:"cpu_hours_total"`
		CrashersFound int     `json:"crashers_found"`
		CrashersOpen  int     `json:"crashers_open"`
	}
	if err := json.Unmarshal(b, &ledger); err != nil {
		return ""
	}
	if ledger.CPUHours == 0 && ledger.CrashersFound == 0 {
		return ""
	}
	return fmt.Sprintf(
		"Cumulative fuzzing: %.0f CPU-hours. Crashers found: %d, still open: %d.",
		ledger.CPUHours, ledger.CrashersFound, ledger.CrashersOpen)
}

func compatibility(root string) string {
	b, err := os.ReadFile(filepath.Join(root, "compatibility.json"))
	if err != nil {
		return ""
	}
	var m struct {
		Go      []string `json:"go"`
		Root    string   `json:"root"`
		Modules map[string]struct {
			RequiresRoot string `json:"requires_root"`
			Tier         int    `json:"tier"`
			Maturity     string `json:"maturity"`
		} `json:"modules"`
	}
	if err := json.Unmarshal(b, &m); err != nil {
		return ""
	}
	var sb strings.Builder
	if len(m.Go) > 0 {
		fmt.Fprintf(&sb, "Go %s.\n", strings.Join(m.Go, " and "))
	}
	if len(m.Modules) > 0 {
		// Sorted, because release notes are compared between releases and a
		// table whose rows move on every run cannot be read as a diff.
		names := make([]string, 0, len(m.Modules))
		for name := range m.Modules {
			names = append(names, name)
		}
		sort.Strings(names)

		sb.WriteString("\n| Module | Tested against root | Tier | Maturity |\n|---|---|---|---|\n")
		for _, name := range names {
			mod := m.Modules[name]
			fmt.Fprintf(&sb, "| `%s` | %s | %s | %s |\n",
				name, dash(mod.RequiresRoot), tierName(mod.Tier), dash(mod.Maturity))
		}
		sb.WriteString("\nA tier is the maintenance obligation of the driver tier policy. The maturity column is\n")
		sb.WriteString("empty because nothing in the design says what makes a remote driver\n")
		sb.WriteString("stable, and a value there would be a claim with no check behind it.\n")
	}
	return sb.String()
}

func tierName(tier int) string {
	if tier == 0 {
		return "—"
	}
	return "Tier " + strconv.Itoa(tier)
}

// process says how the tag was arrived at, and in particular what the release
// workflow's own benchmark gate makes of it.
//
// The gate requires results from the machines gate.RequiredMachines names,
// which since the benchmark policy's amendment is refbox-amd64 alone. Every other machine
// this repository declares, such as the unprocured refbox-arm64, is listed
// with its status, and its absence is not a refusal. This section used to
// decide the gate's verdict for itself, from one of the gate's inputs: a
// machine directory that was not there. The gate refuses a release for several
// other reasons, an artefact measured at another commit among them, and every
// one of those produced a document describing a release the gate would have
// stopped as one it was content with. The verdict is now the gate's own, so a
// refusal this document does not report cannot exist.
func process(root, tag string, released commitSource) string {
	var sb strings.Builder
	for _, line := range machineLines(root, tag) {
		sb.WriteString(line)
	}

	refusals := gate.Refusals(root, tag, released.sha, gate.PreV1(tag))
	if len(refusals) == 0 {
		if sb.Len() == 0 {
			return ""
		}
		sb.WriteString("\nThe release workflow's benchmark gate has nothing to refuse in this artefact.\n" +
			"That is not the same as the workflow having made this tag, which nothing in\n" +
			"this tree records either way.\n")
		return sb.String()
	}

	sb.WriteString("\nThe release workflow's benchmark gate refuses this release, for every reason\n" +
		"below, and the workflow publishes nothing while it does. A release carrying\n" +
		"these notes were therefore made outside the workflow:\n\n")
	for _, r := range refusals {
		fmt.Fprintf(&sb, "- %s\n", r)
	}
	switch {
	case released.sha != "":
		fmt.Fprintf(&sb, "\nThe commit those reasons compare against is %s, %s.\n",
			gate.Short(released.sha), released.how)
	default:
		sb.WriteString("\nNo commit could be decided for this tag here, so the gate's comparison\n" +
			"against the commit being released is absent from the list rather than passed.\n")
	}
	if gate.PreV1(tag) {
		sb.WriteString("A machine marked provisional may be quoted by a release before v1, which the\n" +
			"workflow opts into for a tag of this shape, so that is not among the reasons;\n" +
			"the machine's own caveat is in the performance section above.\n")
	}

	sb.WriteString("\nWhat the workflow's other steps did is then not something this document may\n" +
		"assert, so each is reported from what this tree says and the rest is reported as\n" +
		"not recorded:\n\n")
	for _, step := range workflowSteps(root, tag) {
		fmt.Fprintf(&sb, "- %s: %s\n", step.name, step.said)
	}
	return sb.String()
}

// machineLines lists the reference machines this repository declares and
// whether this release has results from each, which is the half of the gate a
// reader can check by looking in one directory.
func machineLines(root, tag string) []string {
	entries, err := os.ReadDir(filepath.Join(root, "dev", "bench", "machines"))
	if err != nil {
		return nil
	}
	type ref struct {
		name, status, caveat string
		hasResults           bool
	}
	var refs []ref
	for _, e := range entries {
		if e.IsDir() || filepath.Ext(e.Name()) != ".json" {
			continue
		}
		b, rerr := os.ReadFile(filepath.Join(root, "dev", "bench", "machines", e.Name()))
		if rerr != nil {
			continue
		}
		var profile struct {
			Name   string `json:"name"`
			Status string `json:"status"`
			Caveat string `json:"caveat"`
		}
		if json.Unmarshal(b, &profile) != nil || profile.Name == "" {
			continue
		}
		_, serr := os.Stat(filepath.Join(root, "dev", "bench", "results", tag, profile.Name))
		refs = append(refs, ref{profile.Name, profile.Status, profile.Caveat, serr == nil})
	}
	sort.Slice(refs, func(i, j int) bool { return refs[i].name < refs[j].name })

	var lines []string
	for _, r := range refs {
		switch {
		case r.hasResults:
			lines = append(lines, fmt.Sprintf("- `%s`: results are in this release.\n", r.name))
		case r.status != "":
			lines = append(lines, fmt.Sprintf("- `%s`: no results, and the machine profile records it as %s. %s\n",
				r.name, r.status, r.caveat))
		default:
			lines = append(lines, fmt.Sprintf("- `%s`: no results.\n", r.name))
		}
	}
	return lines
}

// workflowStep is one step of the release workflow with what this tree says
// about it, for a tag the workflow did not make.
type workflowStep struct {
	// name is the step as the workflow names it.
	name string
	// said is what can be said about it here, which is either a fact read out
	// of this tree or a plain statement that nothing records it.
	said string
}

// workflowSteps reports, step by step, what a tag made outside the workflow
// rests on.
//
// It replaces a sentence that asserted every one of them had run. Two of its
// five clauses were false where it was written: the tag validation refuses each
// module tag while the root version those modules require is unpublished, and
// the bill of materials is generated for the module a tag publishes rather than
// for every module, so the other bills wait on that same tag. A release note is
// the document a consumer reads instead of the repository, so a clause in it
// with nothing behind it is worse than the same clause anywhere else.
//
// Two of the steps stay unrecorded, and say so. Whether a person ran the
// repository's checks and the vulnerability scan before cutting a tag by hand
// is not written anywhere this program can read, and the honest report of that
// is the absence rather than a claim either way.
func workflowSteps(root, tag string) []workflowStep {
	man := releaseManifest(root)
	published, known := tagPublished(root, man.root)
	return []workflowStep{
		{"the tag validation", tagValidationStep(tag, man, published, known)},
		{
			"the repository's own checks",
			"the workflow runs `make verify` at the commit being tagged, and nothing in this tree records a run of it, " +
				"so a tag made by hand carries the word of whoever made it",
		},
		{"the compatibility manifest", manifestStep(tag, man)},
		{"the fuzzing gate", fuzzStep(root)},
		{
			"the integration run",
			"the workflow runs `make integration` against the backends pinned in the compose file, at the commit " +
				"being tagged; nothing in this tree records a run of it",
		},
		{
			"the vulnerability scan per module",
			"the workflow runs `make vulncheck`, which scans each released module with the workspace switched off; " +
				"nothing in this tree records a run of it either",
		},
		{"the bill of materials", billOfMaterialsStep(tag, man)},
		{
			"the signed provenance",
			"the workflow is configured to attach Sigstore bundles; verify each release artifact's digest and " +
				"workflow identity from its bundle before treating its provenance as established",
		},
	}
}

// fuzzStep reports what the ledger the fuzzing gate reads says, which unlike a
// run of a check is in the tree.
func fuzzStep(root string) string {
	b, err := os.ReadFile(filepath.Join(root, "dev", "fuzz", "ledger.json"))
	if err != nil {
		return "the workflow refuses a release while `dev/fuzz/ledger.json` counts a crasher open, " +
			"and this tree has no ledger for it to read"
	}
	var ledger struct {
		Open int `json:"crashers_open"`
	}
	if err := json.Unmarshal(b, &ledger); err != nil {
		return "the workflow refuses a release while `dev/fuzz/ledger.json` counts a crasher open, " +
			"and this tree's ledger does not parse"
	}
	return fmt.Sprintf("the workflow refuses a release while `dev/fuzz/ledger.json` counts a crasher open, "+
		"and it counts %s", plural(ledger.Open, "crasher open", "crashers open"))
}

// releaseModules is the part of the compatibility manifest the process section
// reads: what is being released and which modules were tested against it.
type releaseModules struct {
	// root is the root version the manifest releases.
	root string
	// modules are the module directories it lists, in order.
	modules []string
}

// releaseManifest reads the manifest, returning an empty value where there is
// none to read; a tree with no manifest is a tree where compat --check has
// already refused the release.
func releaseManifest(root string) releaseModules {
	b, err := os.ReadFile(filepath.Join(root, "compatibility.json"))
	if err != nil {
		return releaseModules{}
	}
	var m struct {
		Root    string                           `json:"root"`
		Modules map[string]struct{ Path string } `json:"modules"`
	}
	if err := json.Unmarshal(b, &m); err != nil {
		return releaseModules{}
	}
	out := releaseModules{root: m.Root}
	for name := range m.Modules {
		out.modules = append(out.modules, name)
	}
	sort.Strings(out.modules)
	return out
}

// tagValidationStep says what tagcheck does with this tag and with the tags
// that follow it.
//
// The rule that decides it is tagcheck's own: a module whose requirement on the
// root names a version that was never tagged does not resolve for anybody, so
// the tag is refused. Every module in this repository requires the root at the
// version being released, so while that tag is unpublished every module tag is
// refused, and this program can say which state the tree is in rather than
// leaving a reader to assume the comfortable one.
func tagValidationStep(tag string, man releaseModules, published, known bool) string {
	if man.root == "" {
		return "the compatibility manifest could not be read here, so nothing in this document decides what `tagcheck` makes of this tag"
	}
	modules := "the " + plural(len(man.modules), "module the manifest lists", "modules the manifest lists")
	switch {
	case strings.Contains(tag, "/"):
		if known && !published {
			return "`tagcheck` refuses this module tag today, because it requires the root at " + man.root +
				" and that tag is not published; a module tag is valid only once the root tag it names exists"
		}
		return "`tagcheck` accepts a module tag once the root at " + man.root +
			" is published, because a module whose root requirement is not a published tag resolves for nobody"
	case tag != man.root:
		return "`tagcheck` refuses this tag: the compatibility manifest releases the root at " + man.root + " and this tag is " + tag
	case known && !published:
		return "`tagcheck` accepts this tag, which is the root version the manifest releases, and refuses the tags of " + modules +
			" until this one is published, because each of them requires the root at " + man.root +
			"; those tags follow this tag rather than accompany it"
	default:
		return "`tagcheck` accepts this tag, which is the root version the manifest releases, and " + modules +
			" each require the root at " + man.root
	}
}

// manifestStep says what the manifest in this tree records, which is the one
// clause of the five a document can settle by reading a file beside itself.
func manifestStep(tag string, man releaseModules) string {
	if man.root == "" {
		return "there is no compatibility manifest in this tree, which `compat --check` refuses on its own"
	}
	if strings.Contains(tag, "/") || tag == man.root {
		return "the manifest in this tree releases the root at " + man.root + " and records " +
			plural(len(man.modules), "module tested against it", "modules tested against it") +
			", which is the table above"
	}
	return "the manifest in this tree releases the root at " + man.root + ", and this tag is " + tag
}

// billOfMaterialsStep says which bill this tag carries, because the workflow
// generates one per tag rather than one per module.
func billOfMaterialsStep(tag string, man releaseModules) string {
	module := "the root module"
	if dir, _, found := strings.Cut(tag, "/v"); found {
		module = "`" + dir + "`"
	}
	said := "the workflow generates one bill for the module its tag publishes, with the workspace switched off, so this release carries " +
		module + "'s and no other"
	if strings.Contains(tag, "/") {
		return said
	}
	switch len(man.modules) {
	case 0:
	case 1:
		said += "; the one module the manifest lists carries its own when its tag is pushed, and that tag waits on this one"
	default:
		said += "; the " + strconv.Itoa(len(man.modules)) +
			" modules the manifest lists each carry their own when their tags are pushed, and those tags wait on this one"
	}
	return said
}

// plural renders a count with the wording its size needs, so that a release
// note reads as a sentence rather than as a template.
func plural(n int, one, many string) string {
	if n == 1 {
		return "one " + one
	}
	return strconv.Itoa(n) + " " + many
}

// tagPublished reports whether a version is already a tag here, and whether
// that could be decided at all.
//
// A tree that is not a git checkout, or a machine with no git, decides nothing
// rather than reporting the tag as missing: an absent answer must not read as a
// refusal, because the sentence built from it is about what a reader may rely
// on.
func tagPublished(root, version string) (published, known bool) {
	if version == "" {
		return false, false
	}
	cmd := exec.Command("git", "tag", "--list", version)
	cmd.Dir = root
	out, err := cmd.Output()
	if err != nil {
		return false, false
	}
	return strings.TrimSpace(string(out)) == version, true
}

func dash(s string) string {
	if s == "" {
		return "—"
	}
	return s
}
