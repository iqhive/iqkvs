package kvtest

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// Tier is a driver's maintenance tier, which decides what the project promises
// about it rather than what it can do.
//
// It is here because the driver report's eleventh item is defined by tier and by
// nothing else: the same benchmark is owed on every release by one driver and
// on a schedule by another, so a report that did not know the tier could not
// say what the item asks of this driver. See section 6 and the driver tier policy.
type Tier uint8

// The maintenance tiers.
const (
	// TierUnstated means the driver did not say, which is itself a failure of
	// item 15: a driver with no tier has no stated obligations.
	TierUnstated Tier = iota
	// Tier1 is maintained by the project and gated on every release.
	Tier1
	// Tier2 is maintained by the project and gated on conformance, with
	// benchmarks on a schedule.
	Tier2
	// TierCommunity is maintained outside the project and listed only while it
	// passes the public conformance suite.
	TierCommunity
)

// String returns the tier's name.
func (t Tier) String() string {
	switch t {
	case Tier1:
		return "Tier 1"
	case Tier2:
		return "Tier 2"
	case TierCommunity:
		return "Community"
	case TierUnstated:
		return "tier unstated"
	default:
		return "tier(" + itoa(uint64(t)) + ")"
	}
}

// BenchmarkCadence returns what item 11 obliges at this tier, in words a report
// can print beside the item.
func (t Tier) BenchmarkCadence() string {
	switch t {
	case Tier1:
		return "the raw-client-versus-adapter benchmark is owed on every release"
	case Tier2:
		return "the raw-client-versus-adapter benchmark is owed on a schedule rather than per release"
	case TierCommunity:
		return "no benchmark is owed, and the listing lasts only while conformance passes"
	case TierUnstated:
		return "the obligation cannot be stated because the driver declares no tier"
	default:
		return "the obligation cannot be stated because the tier is not one this toolkit knows"
	}
}

// ItemStatus is what the report says about one of the driver report's fifteen items.
//
// The distinction that matters is between [ItemPassed] and [ItemUnchecked]. A
// checklist that reports fifteen passes when it ran nine checks is worse than
// no checklist, because it converts ignorance into a claim, so an item nobody
// mechanised is never reported as passing.
type ItemStatus uint8

// The item statuses.
const (
	// ItemUnchecked means no program decided this item here. It is not a pass
	// and it is not a failure: it is an item somebody still has to settle.
	ItemUnchecked ItemStatus = iota
	// ItemPassed means every clause of the item that this toolkit mechanises
	// ran and held.
	ItemPassed
	// ItemPassedInPart means what ran held, and a named clause of the item did
	// not run, either because it needs a backend or because no program decides
	// it.
	ItemPassedInPart
	// ItemFailed means a mechanised clause of the item did not hold.
	ItemFailed
)

// String returns the status as it is printed in the report.
func (s ItemStatus) String() string {
	switch s {
	case ItemPassed:
		return "pass"
	case ItemPassedInPart:
		return "pass in part"
	case ItemFailed:
		return "FAIL"
	case ItemUnchecked:
		return "unchecked"
	default:
		return "status(" + itoa(uint64(s)) + ")"
	}
}

// Item is one of the driver report's fifteen items as one run of the report saw it.
type Item struct {
	// Number is the item's position in the driver report, from one to fifteen.
	Number int
	// Title is the item in a line, in the driver report's own terms.
	Title string
	// Status is what this run can say about the item.
	Status ItemStatus
	// DecidedBy names the checks that ran, so that a reader of the report can
	// go and read the check rather than trust the word "pass".
	DecidedBy []string
	// Undecided names the clauses nothing decided here, each with who or what
	// would decide it. An item with an entry here is never a plain pass.
	Undecided []string
}

// Report is one driver's driver report.
//
// It is a value rather than printed output so that a caller can assert on it,
// and it renders itself through [Report.WriteTo] so that a test can log it and
// a run can keep it as a file. Both halves matter: the assertion is what fails
// a build, and the rendering is what a person reads when deciding whether a
// driver is done.
type Report struct {
	// Driver is the name the store's descriptor gives, not the name the caller
	// passed, because the descriptor is what a user of the driver reads.
	Driver string
	// Tier is the maintenance tier the driver declares.
	Tier Tier
	// Connected records whether a live backend was available, because the
	// same report means different things with and without one.
	Connected bool
	// Items is all fifteen, in the driver report's order, whether or not anything
	// decided them.
	Items []Item
}

// ItemNumber returns the item with that number, and whether there is one.
func (r Report) ItemNumber(n int) (Item, bool) {
	for _, item := range r.Items {
		if item.Number == n {
			return item, true
		}
	}
	return Item{}, false
}

// Failed reports whether any mechanised item failed. It is the condition that
// fails a build, and an unchecked item is deliberately not part of it.
func (r Report) Failed() bool {
	for _, item := range r.Items {
		if item.Status == ItemFailed {
			return true
		}
	}
	return false
}

// Counts returns how many items hold each status, in the order passed, passed
// in part, failed, unchecked.
func (r Report) Counts() (passed, inPart, failed, unchecked int) {
	for _, item := range r.Items {
		switch item.Status {
		case ItemPassed:
			passed++
		case ItemPassedInPart:
			inPart++
		case ItemFailed:
			failed++
		case ItemUnchecked:
			unchecked++
		}
	}
	return passed, inPart, failed, unchecked
}

// WriteTo renders the report as text.
//
// Every one of the fifteen items is printed whatever happened to it, because
// the value of the report is in the items nobody checked rather than in the
// ones that passed.
func (r Report) WriteTo(w io.Writer) (int64, error) {
	var b strings.Builder

	backend := "no backend connection, so the checks that need one did not run"
	if r.Connected {
		backend = "a backend connection was available"
	}
	fmt.Fprintf(&b, "the driver report, the definition of done for a production driver\n")
	fmt.Fprintf(&b, "driver %q, %s, %s\n\n", r.Driver, r.Tier, backend)

	for _, item := range r.Items {
		fmt.Fprintf(&b, "%2d  %-12s %s\n", item.Number, item.Status, item.Title)
		for _, by := range item.DecidedBy {
			fmt.Fprintf(&b, "      decided by  %s\n", by)
		}
		for _, un := range item.Undecided {
			fmt.Fprintf(&b, "      undecided   %s\n", un)
		}
	}

	passed, inPart, failed, unchecked := r.Counts()
	fmt.Fprintf(&b, "\n%d passed, %d passed in part, %d failed, %d unchecked, of 15.\n",
		passed, inPart, failed, unchecked)
	b.WriteString("An unchecked item is not a passed one. It is an item a person still has to judge,\n")
	b.WriteString("or one another checkpoint owes, and the driver is not done until somebody settles it.\n")

	n, err := io.WriteString(w, b.String())
	return int64(n), err
}

// String renders the report as text.
func (r Report) String() string {
	var b strings.Builder
	// WriteTo fails only when the writer does, and a strings.Builder does not.
	_, _ = r.WriteTo(&b)
	return b.String()
}

// Evidence is one item decided by a suite outside this report.
//
// Two of the driver report's items are settled by apparatus that is not a store check
// at all: the fault table decides the eighth and the overhead benchmark decides
// the eleventh. A driver whose suites have decided one of them hands the result
// in here, naming the suite that produced it, so that the report can print
// which program decided the item rather than either claiming it or ignoring it.
type Evidence struct {
	// Item is the driver report item this settles, from one to fifteen.
	Item int
	// By names the suite that decided it, in enough detail to run it again.
	By string
	// Passed is what that suite concluded.
	Passed bool
	// Note carries anything a reader needs beside the verdict.
	Note string
}

// Subject is the driver a report is about, and everything the checks need to
// reach it.
//
// Every field beyond Name and Factory is optional, and each one that is left
// out turns an item unchecked rather than failing it. That is deliberate: a
// driver early in its life should be able to run the report and read which
// items it has not yet supplied evidence for.
type Subject struct {
	// Name is the driver's name, compared with the descriptor's.
	Name string

	// Tier is the maintenance tier the driver claims.
	Tier Tier

	// Factory builds a store for one check. It is the same shape the
	// conformance suite takes, so a driver passes the factory it already has.
	Factory Factory

	// Conformance are the options the nested conformance runs of item 4 are
	// given, which is where a controllable clock is handed over.
	Conformance []Option

	// Connected says whether a live backend is available. Checks that declare
	// they need one are skipped when it is false and the items they belong to
	// report what did not run.
	Connected bool

	// Construction is how item 1 reaches the driver's constructor.
	Construction *Construction

	// Borrowed builds a store over a client the caller owns, and returns a
	// predicate that reports whether that client is still usable. It is the
	// mechanisable half of the ownership rule of item 3.
	Borrowed func(tb testing.TB) (store iqkvs.Store, clientUsable func() bool)

	// OpenConnections, when set, returns how many connections to the backend
	// this driver currently holds, counted at the client seam the driver owns.
	// Item 3 asks a leak check to count connections and nothing portable can
	// see a driver's pool, so the driver supplies the count or the report says
	// that connections were not counted. Leaving it out never fails the item.
	OpenConnections func() int

	// Withheld, when set, says what the store this report was run against does
	// not do that the driver's own store does, and why. A subject that
	// withholds a capability is reporting on something other than the driver a
	// caller gets, so the report prints this beside item 4 rather than letting
	// the narrowed run read as a full one.
	Withheld string

	// Package is the directory holding the driver's package, for the checks
	// that read its source rather than its behaviour. Leaving it empty reports
	// those checks as not run rather than pointing them at whatever directory
	// the test happens to be in, because a suite that read the wrong package
	// would report the wrong driver's fuzz targets as this one's. Doc and
	// Mapping are resolved against it, and against the current directory when
	// it is empty, which is what a test in the driver's own package wants.
	Package string

	// Doc is the path to the file carrying the package documentation, for item
	// 14. It is resolved against Package.
	Doc string

	// Mapping is the path to the conformance mapping document, for item 15 and
	// for section 6. It is resolved against Package.
	Mapping string

	// FuzzedElsewhere names fuzz targets outside the driver's package that
	// cover something item 12 asks of it, which is how a driver whose
	// connection string is parsed by the shared parser accounts for that
	// parsing without fuzzing it twice. Each entry is checked to exist, so a
	// claim here is a claim a program verifies rather than one it repeats.
	FuzzedElsewhere []FuzzedElsewhere

	// Evidence carries items decided elsewhere.
	Evidence []Evidence

	// ReportPath, when set, is a file the rendered report is written to, so
	// that a run keeps the report rather than leaving it in a log. Its
	// directory is created when it is not there.
	ReportPath string
}

// FuzzedElsewhere is a fuzz target in another package that covers part of what
// item 12 asks of this driver.
type FuzzedElsewhere struct {
	// Package is the directory holding the target, resolved against the
	// subject's own package.
	Package string
	// Target is the name of the fuzz function.
	Target string
	// Covers says what of this driver it reaches, for the report to print.
	Covers string
}

// ConnectionNeed says whether a check can run without a backend.
//
// It is declared per check rather than inferred by whoever runs the suite,
// because the person writing the check is the only one who knows, and a runner
// that guessed would either skip checks that work or run checks that hang.
type ConnectionNeed uint8

// The connection needs.
const (
	// NoConnection means the check runs against any store, including one with
	// no backend at all.
	NoConnection ConnectionNeed = iota
	// NeedsBackend means the check needs a live backend and is skipped without
	// one.
	NeedsBackend
)

// Check is one mechanised the driver report clause.
//
// A check names the item it belongs to, the capability a store must advertise
// for it to mean anything, and whether it needs a backend. The first two gate
// it the way the conformance suite already gates on capability bits, and the
// third is what lets the same suite run in a unit test and in an integration
// run without the runner having to know which is which.
type Check struct {
	// Item is the driver report item this check contributes to.
	Item int
	// Name is the subtest's name and the name the report prints.
	Name string
	// Clause says what the check decides, in the item's own terms.
	Clause string
	// Needs is the capability the store must advertise. Zero means the check
	// applies to every store.
	Needs iqkvs.Capability
	// Connection says whether a backend is needed.
	Connection ConnectionNeed
	// applies says why this check cannot decide anything about this subject,
	// or nothing when it can. It is given the descriptor as well as the
	// subject, because whether a check applies is usually a question about
	// what the store advertises rather than about what the caller passed.
	applies func(s Subject, d iqkvs.Descriptor) string
	// run performs the check. It is unexported because a check run outside the
	// runner would not be gated, and an ungated check is how a suite starts
	// reporting passes for stores it never tested.
	run func(t *testing.T, s Subject)
}

// DriverReport runs every mechanised check against a driver and returns the
// fifteen-item report.
//
// The report's medium is this: it is a value, it renders itself as text, the
// run logs it whatever happens, and a caller that sets [Subject.ReportPath]
// also keeps it as a file for a release gate to collect. So the command that
// produces one is the ordinary one for the package holding the test that calls
// this. The reports in this tree are called from the toolkit's own tests,
// because the drivers that have one are in the root module and this package
// imports them rather than the other way about, so the command is
//
//	go test -run TestDriverReportOverDriverFile -v ./kvtest/
//
// and a driver in a module of its own calls DriverReport from its own package,
// where the command is that package's. The file, where one was asked for, is
// the same text without the test harness's indentation.
//
// The test fails when a mechanised item fails. It does not fail for an unchecked item: an item nobody
// mechanised is a fact about the toolkit rather than a defect in the driver,
// and hiding it behind a failure would make people mechanise the check badly
// to make the failure go away.
func DriverReport(t *testing.T, s Subject) Report {
	t.Helper()

	if s.Factory == nil {
		t.Fatal("the driver report needs a factory, because most of its checks need a store")
	}

	report := Report{Driver: s.Name, Tier: s.Tier, Connected: s.Connected}

	probe := s.Factory(t)
	desc := iqkvs.Inspect(probe)
	if desc.Driver != "" {
		report.Driver = desc.Driver
	}
	// The subject says which driver it is about and the store says what it is.
	// A subject copied from another driver and half edited is the failure this
	// catches, and it is the one whose report would otherwise be believed.
	if s.Name != "" && desc.Driver != "" && s.Name != desc.Driver {
		t.Errorf("the subject is about %q and the store says it is %q", s.Name, desc.Driver)
	}
	closeStore(t, probe)

	outcomes := make(map[int]*itemOutcome, 15)
	for _, item := range notesGItems() {
		outcomes[item.Number] = &itemOutcome{title: item.Title}
	}

	for _, c := range Checks() {
		out := outcomes[c.Item]
		if out == nil {
			t.Fatalf("check %q names item %d, which the driver report does not have", c.Name, c.Item)
		}
		switch {
		case c.Connection == NeedsBackend && !s.Connected:
			out.skip(c.Name + " needs a live backend and none was available")
			continue
		case c.Needs != 0 && !desc.Capabilities.Has(c.Needs):
			out.skip(c.Name + " applies to a store claiming " + c.Needs.String() + ", which this one does not")
			continue
		}
		if c.applies != nil {
			if why := c.applies(s, desc); why != "" {
				out.skip(c.Name + " did not run: " + why)
				continue
			}
		}
		ran := false
		passed := t.Run(c.Name, func(t *testing.T) {
			ran = true
			c.run(t, s)
		})
		if !ran {
			// A subtest the -run filter excluded is never entered, and t.Run
			// still returns true for it. Recording that as a check that held
			// would make the report claim a pass for a check nothing ran, which
			// is the one failure this report exists to prevent, and it is
			// reachable with an ordinary filtered command rather than by
			// contrivance.
			out.skip(c.Name + " did not run: the test filter excluded it, so nothing here decides " + c.Clause)
			continue
		}
		out.record(c.Name+", which decides "+c.Clause, passed)
	}

	for _, e := range s.Evidence {
		out := outcomes[e.Item]
		if out == nil {
			t.Fatalf("evidence names item %d, which the driver report does not have", e.Item)
		}
		note := e.By
		if e.Note != "" {
			note += " (" + e.Note + ")"
		}
		out.record(note, e.Passed)
	}

	for item, clauses := range undecidedClauses(s) {
		out := outcomes[item]
		if out == nil {
			t.Fatalf("an undecided clause names item %d, which the driver report does not have", item)
		}
		for _, clause := range clauses {
			out.undecided(clause)
		}
	}
	// Item 7's check leaves out a half it cannot afford to run here, and a
	// half left out is a clause nothing decided rather than one that passed.
	if why := valueBeyondTheLimitIsUnaffordable(desc); why != "" {
		outcomes[7].undecided(why)
	}

	for _, item := range notesGItems() {
		out := outcomes[item.Number]
		report.Items = append(report.Items, Item{
			Number:    item.Number,
			Title:     item.Title,
			Status:    out.status(),
			DecidedBy: out.decidedBy,
			Undecided: out.pending,
		})
	}

	rendered := report.String()
	t.Log("\n" + rendered)
	if s.ReportPath != "" {
		// A report kept only in a test log is read once by whoever ran the
		// test. One written to a file can be collected by a release gate.
		if err := writeReport(s.ReportPath, rendered); err != nil {
			t.Errorf("writing the report to %s: %v", s.ReportPath, err)
		}
	}
	if report.Failed() {
		t.Errorf("the driver report has a failing item, so this driver is not done")
	}
	return report
}

// writeReport writes the rendered report, creating the directory it goes in.
//
// The directory is usually a testdata holding nothing else. Where the report
// itself is ignored by version control, a fresh checkout does not have it.
func writeReport(path, rendered string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return err
	}
	return os.WriteFile(path, []byte(rendered), 0o600)
}

// itemOutcome accumulates what happened to one item while the checks run.
type itemOutcome struct {
	title     string
	decidedBy []string
	pending   []string
	ran       int
	failed    int
}

// record notes that a check decided this item.
func (o *itemOutcome) record(name string, passed bool) {
	o.ran++
	if !passed {
		o.failed++
		name += " [failed]"
	}
	o.decidedBy = append(o.decidedBy, name)
}

// skip notes that a check that would have decided part of this item did not
// run, which is why an item can pass in part.
func (o *itemOutcome) skip(reason string) { o.pending = append(o.pending, reason) }

// undecided notes a clause of the item that no program here decides.
func (o *itemOutcome) undecided(clause string) { o.pending = append(o.pending, clause) }

// status turns what happened into the one word the report prints.
func (o *itemOutcome) status() ItemStatus {
	switch {
	case o.failed > 0:
		return ItemFailed
	case o.ran == 0:
		return ItemUnchecked
	case len(o.pending) > 0:
		return ItemPassedInPart
	default:
		return ItemPassed
	}
}

// notesGItem is one line of the checklist itself.
type notesGItem struct {
	Number int
	Title  string
}

// notesGItems returns all fifteen items of the driver report.
//
// It is a function rather than a package-level table because the restriction on mutable package state
// forbids package-level state, and because a checklist that something could
// modify at run time would be a checklist nobody could trust.
func notesGItems() []notesGItem {
	return []notesGItem{
		{1, "Constructor validates, errors are structured, never a nil pair, never provisions, one bounded health check, Config.String redacts."},
		{2, "Cancellation and deadlines are honoured on every potentially blocking operation, and a cancelled call never executes."},
		{3, "Close is idempotent, concurrency-safe, leak-tested, and closes only owned clients."},
		{4, "Core conformance and every claimed capability suite pass, nested under Prefix, Typed, emulate and Faulty."},
		{5, "Miss, expiry, delete, ownership, counter-encoding and error-classification semantics match the portable store contract, and misses are never *OpError."},
		{6, "The descriptor is complete, constant, and reports every server-dependent field as probed or as unknown."},
		{7, "Limits are validated before avoidable input or output, and key rules are enforced client-side."},
		{8, "Native errors survive errors.As, ambiguous writes are classified, and nothing is retried behind the caller's back."},
		{9, "A secure production configuration and runnable examples exist, with transport security, timeouts, Require and bounded scans."},
		{10, "Integration tests against pinned backend versions and fault-injection tests exist and run in continuous integration, with randomised namespaces and cleanup."},
		{11, "A raw-client-versus-adapter benchmark exists and is published, within the section 3 budget or with the delta documented."},
		{12, "The fuzz corpus covers configuration and connection-string parsing and every parser or state machine the driver owns."},
		{13, "The dependency set matches the committed allowlist, govulncheck is clean, and the build passes with cgo disabled."},
		{14, "The documentation states the backend version window, the unsupported capabilities, the backend-configuration dependencies and the native escape hatch."},
		{15, "A named maintainer, a security-update plan and a conformance mapping document exist, and the capability matrix and release notes are updated."},
	}
}

// undecidedClauses returns the clauses of each item that no program in this
// toolkit decides, and who decides them instead.
//
// This is the honest half of the report and the reason it is worth printing.
// Each entry is a clause of the driver report that a person judges at driver
// acceptance, or that another part of the apparatus owes, and naming it beside
// the item stops a reader taking "pass" for "done".
func undecidedClauses(s Subject) map[int][]string {
	m := map[int][]string{
		1: {
			"that the constructor provisions nothing is a person's judgement, and no check here decides it: a constructor that creates what it needs and one that creates nothing are the same constructor from outside",
			"three paths through package fmt reach a value's fields with every method turned off and nothing decides them: a value reached through somebody else's unexported field, which is why a driver names the values it must survive being walked; %p applied to an operand that has no address; and %w applied to an operand that is not an error, which go vet refuses in a literal format string and nothing refuses in one it cannot read. Package fmt settles all three before it looks for a method, and on each it reports the operand and restarts the walk, so a configuration whose credential is an ordinary exported field is printed in full whatever methods it has",
		},
		3: {"nothing here counts pending timers: the runtime publishes no live count of them, so a timer left behind that holds neither a goroutine nor a descriptor passes this item"},
		5: {"the error-classification half of this item is decided by the fault table of item 8, which reports its own result; nothing here classifies a failure"},
		6: {
			"whether the published limits are this backend's real limits is not decided here: a zero means no known limit, and no program can tell that from a limit nobody stated",
			"what an enumeration really guarantees is only partly decided here: the scan descriptor is checked for agreement with the capabilities and the ordering, a store claiming a snapshot or a resumable enumeration is held to that claim by the conformance cases a revision buys, and the duplicate and miss claims are taken on trust",
		},
		7: {
			"that validation happened before the round trip rather than after it needs the client-seam request count, which the raw-client-versus-adapter shape owns",
			"whether an insecure transport mode is conspicuously enough named is a judgement a reviewer makes at driver acceptance, and it is recorded here as one because no program can make it: a field called InsecureSkipVerify and one called Relaxed compile the same way and read differently, and what a reader of a configuration notices is not a property a checker has access to",
		},
		8: {"the fault table decides this item, at the store surface and on the wire, and it reports its own result"},
		9: {
			"whether the example is one a person should copy is a judgement, and no program makes it",
		},
		10: {
			"that the integration environment pins the backend version and runs in continuous integration is read from the workflow, not from this suite",
			"that an integration test exists and randomises its namespace is decided by the integration harness, which reports its own result",
		},
		13: {"govulncheck and the build with cgo disabled are run per module by the release gate rather than by this report"},
		15: {"the capability matrix and the release notes are owed by the checkpoint that generates them, and are not read here"},
	}
	// A driver whose example is read by a source checker says so with evidence
	// for item 9; without it, nothing has read the example.
	if !hasEvidence(s, 9) {
		m[9] = append(m[9], "that an example compiles with a timeout, transport security, Require and a bounded scan is visible to a source checker, and this driver supplies none")
	}
	// What the printing check drives is a list the driver wrote, and the
	// report said "no value this driver builds" for seven drivers while the
	// list held eight values each. The sentence is narrowed in the clause and
	// the gap is named here, because a reader who believed the wider sentence
	// would have believed it about the one value that was leaking.
	//
	// The opening of it is held in a variable because the clause a declared
	// leak adds below points back at this one by name. It used to say "the
	// clause above", the next clause written here was inserted between the
	// two, and the back-reference moved to it without a word of either
	// changing. A reference that depends on where in a list a clause lands is
	// a reference the next insertion breaks again.
	const drivenValues = "the printing check drives the values the driver names and no others"
	m[1] = append(m[1], drivenValues+": unless the driver put them in that list, the native client its escape hatch returns, its retry policy, a batch result, an iterator and every error it returns are printed by nothing here, and a credential in one of them is a leak this report is silent about")
	// The other half of the same narrowing, and it is about the search rather
	// than the list of values. What a rendering is searched for is a list of
	// forms derived from the credential, and the derivation is only as wide as
	// the renderers it was run through. A reader showed what that costs:
	// encoding/json writes <, > and & as escapes, no form held any of the
	// three, and a credential carrying one was written in full into a rendering
	// the check read as clean. Both encoders are now run over the credential
	// beside the verbs, so that shape is searched for, and what is left is the
	// shape nothing here can derive.
	m[1] = append(m[1], "what a rendering is searched for is the list of forms package fmt's verbs and both JSON encoders give the credential, taken as text and as the bytes behind it, and not the credential itself: a value whose own String, Format, GoString, LogValue or MarshalJSON method writes the credential transformed into some further shape, encrypted, encoded or broken across fields, is read here as clean. Two properties beside the check hold the derived list to every verb and to both encoders, and neither of them can hold it to a shape a driver invented")
	if s.Construction != nil {
		for _, leak := range s.Construction.PrintsASecret {
			m[1] = append(m[1], "the clause that begins \""+drivenValues+"\" is not claimed for "+leak.Name+
				", which this driver declares it cannot stop printing a credential: "+leak.Why+
				". Item01/AValueNothingCanStopPrintingStillPrintsIt holds it to still printing one, so that the day it stops, somebody is sent back to this line")
		}
	}
	m[2] = append(m[2], "that a cancelled call sent nothing is decided here by reading the store back, which sees a write that happened and not a request that was sent; the client-seam request count the raw-client-versus-adapter shape owns is what decides the stronger claim")
	// What item 11 asks of a driver depends on its tier, and one tier's
	// obligation is decidable here. A benchmark owed on every release is owed
	// for the release the compatibility manifest names, and the check compares
	// the artefact the published rows came from with that version, so for a
	// Tier 1 driver it is decided rather than pending. A cadence measured in
	// weeks, and a tier that owes no benchmark at all, are read from a calendar
	// nobody here has, and so is any tier's obligation where the check itself
	// could not run.
	if s.Tier != Tier1 || overheadUndecidable(s) != "" {
		m[11] = append(m[11], "at this tier, "+s.Tier.BenchmarkCadence()+", which nothing here decides")
	}
	if s.OpenConnections == nil {
		m[3] = append(m[3], "nothing here counts connections either: the driver supplied no count of what it holds at its client seam, so a connection still open after Close passes this item")
	}
	if !descriptorsCounted() {
		m[3] = append(m[3], "this platform publishes no file descriptor count, so the descriptor half of the leak check compares nothing with nothing here")
	}
	if s.Withheld != "" {
		m[4] = append(m[4], "the store this report ran against is not the one a caller gets: "+s.Withheld)
	}
	m[14] = append(m[14], "which wording states each of the four facts is a reviewer's call: the check asks for a heading carrying one of a fixed list of phrases, and a driver may state the same fact in a heading that list does not have")
	m[12] = append(m[12], "whether every parser the driver owns has a target of its own is a judgement; a program sees the targets that exist and not the parsers that have none")
	if s.Tier == TierUnstated {
		m[15] = append(m[15], "the driver states no maintenance tier, so its obligations cannot be stated either")
	}
	return m
}

// itoa renders a small unsigned number without pulling in a formatter, matching
// the core package's own helper so that a status name costs nothing.
func itoa(v uint64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}

// waitFor polls until the condition holds or the budget runs out, and reports
// whether it held.
//
// Leak checks need it: a goroutine that is on its way out is not a leak, and a
// single reading taken the instant after Close would report every orderly
// shutdown as one.
func waitFor(budget time.Duration, ok func() bool) bool {
	deadline := time.Now().Add(budget)
	for {
		if ok() {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(time.Millisecond)
	}
}

// hasEvidence reports whether s carries evidence for item.
func hasEvidence(s Subject, item int) bool {
	for _, e := range s.Evidence {
		if e.Item == item {
			return true
		}
	}
	return false
}
