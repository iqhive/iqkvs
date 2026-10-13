package suites

import (
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// This file is the gate on something that is meant to be impossible to drift
// and was checked by nothing.
//
// An experiment record's raw line names the suite that will settle it, in prose
// rather than as a list, and the check in budget_test.go that holds those names
// to the campaign looks up each word and ignores the ones that are not
// registered suites. That is forgiving by design, and it means a suite renamed
// or withdrawn takes its citations with it: the records go on naming a word
// that resolves to nothing and the check that was meant to catch exactly that
// passes, which its own comment records as the case it cannot separate. The
// tests here close that by asking the opposite question, whether a record that
// says this package settles it names anything this package has.
//
// Every check is a function over its inputs rather than a loop inside a test,
// and each is driven twice: once against the tree, which is the gate, and once
// against fabricated inputs in
// [TestTheCoverageChecksFailOnWhatTheyAreFor], which is what shows the gate
// fires. A gate of this kind that has only ever been run against a tree it
// passes on is indistinguishable from one that is wired to nothing, and this
// phase has shipped two of those.

// TestEveryRecordSettledByThisPackageNamesASuiteItHas is the currency gate on
// the experiment records.
//
// A line that names this package and then names none of its suites is what a
// rename leaves behind: the words are still there and resolve to nothing. A
// record that says "none" is making no citation and is not the subject.
func TestEveryRecordSettledByThisPackageNamesASuiteItHas(t *testing.T) {
	checked := 0
	for _, path := range experimentRecords(t) {
		claim, ok := suitesClause(frontMatterLine(t, path, "raw: "))
		if !ok || strings.HasPrefix(claim, "none") {
			continue
		}
		checked++
		if namesNoSuiteThisPackageHas(claim) {
			t.Errorf("%s says this package settles it and names no suite this package has, on %q; "+
				"a suite renamed or withdrawn takes its citations with it and the record has to be moved with it",
				recordName(path), claim)
		}
	}
	if checked == 0 {
		t.Error("no experiment record claims to be settled by a suite of this package, so this test is checking nothing")
	}
}

// TestARecordNamingAnOnDemandSuiteSaysACampaignDoesNotRunIt holds the records
// to the campaign as it now stands rather than as it stood when they were
// written.
//
// Suites move off the default campaign, and when one does, every record that
// reads its raw files is citing a measurement nobody will take unless they ask
// for it. The check in budget_test.go accepts any mention of the words anywhere
// on the line, which a record would satisfy by saying it about a different
// suite; this one asks for the words beside the name, so that the line says
// which of the suites it names is the one a campaign has stopped running.
func TestARecordNamingAnOnDemandSuiteSaysACampaignDoesNotRunIt(t *testing.T) {
	onDemand := map[string]bool{}
	for _, s := range All() {
		onDemand[s.Name] = s.OnDemand
	}
	for _, path := range experimentRecords(t) {
		claim, ok := suitesClause(frontMatterLine(t, path, "raw: "))
		if !ok {
			continue
		}
		for _, name := range unflaggedOnDemandSuites(claim, onDemand) {
			t.Errorf("%s reads the %s suite, which is on demand, and does not say so beside the name; write %q on the "+
				"raw line, so that a reader following the citation knows a campaign does not take it",
				recordName(path), name, name+" on demand")
		}
	}
}

// TestEveryRecordSaysWhereItsFigureWouldComeFrom fails a record that names no
// source at all.
//
// The raw line is how a record says which measurement would settle it, and a
// record without one is unfalsifiable: there is nothing to check it against and
// nothing for a later reader to run. The exception is a record whose metric
// line already says the thing was not measured, which is a statement about the
// tree rather than an omission, and such a record says so in the field a reader
// looks at first.
func TestEveryRecordSaysWhereItsFigureWouldComeFrom(t *testing.T) {
	for _, path := range experimentRecords(t) {
		raw := frontMatterLine(t, path, "raw: ")
		metric := frontMatterLine(t, path, "metric: ")
		if !saysWhereItsFigureWouldComeFrom(raw, metric) {
			t.Errorf("%s has no raw line and its metric does not begin \"not measured\"; a record either names the "+
				"measurement that would settle it or says in the metric that there is none", recordName(path))
		}
	}
}

// namesNoSuiteThisPackageHas reports whether a claim on a raw line resolves to
// nothing, which is a citation whose suite has been renamed or withdrawn.
func namesNoSuiteThisPackageHas(claim string) bool { return len(suitesNamedBy(claim)) == 0 }

// unflaggedOnDemandSuites returns the suites a claim names that a campaign does
// not run and that the claim does not say so about, in the order it names them.
//
// The flag is asked for beside the name rather than anywhere on the line,
// because a record naming several suites has to say which of them a campaign
// has stopped running, and a record naming one has nothing to lose by it.
func unflaggedOnDemandSuites(claim string, onDemand map[string]bool) []string {
	var out []string
	for _, name := range suitesNamedBy(claim) {
		if onDemand[name] && !strings.Contains(claim, name+" on demand") {
			out = append(out, name)
		}
	}
	return out
}

// saysWhereItsFigureWouldComeFrom reports whether a record's raw and metric
// lines between them say where the number is to come from, counting a metric
// that opens by saying it was not measured as an answer.
func saysWhereItsFigureWouldComeFrom(raw, metric string) bool {
	if strings.TrimSpace(strings.Trim(strings.TrimSpace(raw), `"`)) != "" {
		return true
	}
	return strings.HasPrefix(strings.Trim(strings.TrimSpace(metric), `"`), "not measured")
}

// Citation checks need recorded experiments; absence is a skipped check,
// not evidence that the citation requirements were satisfied.
func experimentRecords(t *testing.T) []string {
	t.Helper()
	records, err := filepath.Glob(filepath.Join("..", "..", "experiments", "*", "RESULT.md"))
	if err != nil {
		t.Fatal(err)
	}
	if len(records) == 0 {
		t.Skip("no experiment records are retained; citation checks require recorded experiments")
	}
	return records
}

// recordName is the directory an experiment record lives in, which is what the
// register and the rest of this package call it.
func recordName(path string) string { return filepath.Base(filepath.Dir(path)) }

// suitesClause returns the part of a raw line that claims this package settles
// the record, and reports whether the line makes that claim.
//
// A raw line names its source by package first, so a record settled elsewhere,
// such as one of the API prototypes in dev/apilab, is separated from one
// settled here by the prefix rather than by guessing at the prose. The quotes
// the front matter puts round the value are stripped, because they belong to
// the file format and not to the claim.
func suitesClause(raw string) (string, bool) {
	const prefix = "dev/bench/suites:"
	value := strings.Trim(strings.TrimSpace(raw), `"`)
	rest, ok := strings.CutPrefix(value, prefix)
	return strings.TrimSpace(rest), ok
}

// TestTheCoverageChecksFailOnWhatTheyAreFor drives every check in this file
// with inputs it is supposed to refuse.
//
// The gate above passes on the tree as it stands, which is the point of it and
// is also why it cannot be trusted on that alone: a check wired to nothing
// passes a clean tree exactly as a working one does. Each case here is a
// failure that has either happened in this phase or is the next one of its
// kind, and each names the identifier or the line it fires on, so that a
// message which stopped saying which is caught here rather than by whoever
// reads a failing run.
func TestTheCoverageChecksFailOnWhatTheyAreFor(t *testing.T) {
	// A raw line that names this package and resolves to nothing is a suite
	// renamed out from under a record, which is the case budget_test.go says
	// it cannot separate from a record citing nothing.
	renameCases := []struct {
		raw   string
		claim string
		is    bool
		want  bool
	}{
		{`"dev/bench/suites: rmshards"`, "rmshards", true, false},
		{`"dev/bench/suites: rmshardsweep"`, "rmshardsweep", true, true},
		{`"dev/bench/suites: none; no cell sweeps it"`, "none; no cell sweeps it", true, true},
		{`"dev/apilab (BenchmarkMiss)"`, "", false, false},
	}
	for _, c := range renameCases {
		claim, ok := suitesClause(c.raw)
		if ok != c.is || (ok && claim != c.claim) {
			t.Errorf("suitesClause(%s) = %q, %v; want %q, %v", c.raw, claim, ok, c.claim, c.is)
		}
		if ok && namesNoSuiteThisPackageHas(claim) != c.want {
			t.Errorf("namesNoSuiteThisPackageHas(%q) = %v, want %v", claim, !c.want, c.want)
		}
	}

	// An on-demand suite named without the words beside it, and the same
	// suite named with them, which is what the one record in this position
	// says today.
	onDemand := map[string]bool{"writes": true, "rm": false}
	if got := unflaggedOnDemandSuites("rm and writes for the write classes", onDemand); !slices.Equal(got, []string{"writes"}) {
		t.Errorf("an unflagged on-demand suite gave %v, want [writes]", got)
	}
	if got := unflaggedOnDemandSuites("rm, with writes on demand for the write classes", onDemand); len(got) != 0 {
		t.Errorf("a flagged on-demand suite gave %v, want none", got)
	}
	if got := unflaggedOnDemandSuites("rm alone, and the sweep is on demand", onDemand); len(got) != 0 {
		t.Errorf("a line naming no on-demand suite gave %v, want none", got)
	}

	// A record with no source at all, against one whose metric says there is
	// none, which is what the two records in this position say today.
	sourceCases := []struct {
		raw, metric string
		want        bool
	}{
		{`"dev/bench/suites: sweeper"`, `"reclaimed entries per pass"`, true},
		{"", `"not measured: nothing in the tree implements it"`, true},
		{"", `"reclaimed entries per pass"`, false},
		{`   `, `"ns per operation"`, false},
	}
	for _, c := range sourceCases {
		if got := saysWhereItsFigureWouldComeFrom(c.raw, c.metric); got != c.want {
			t.Errorf("saysWhereItsFigureWouldComeFrom(%q, %q) = %v, want %v", c.raw, c.metric, got, c.want)
		}
	}
}
