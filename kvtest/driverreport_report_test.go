package kvtest

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/stringutil"
	"github.com/iqhive/iqkvs/memory"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"
)

// The report's whole value is that it distinguishes an item nobody checked
// from an item that passed, so that is what is checked first.
func TestAnUncheckedItemIsNotAPass(t *testing.T) {
	report := Report{
		Driver: "example",
		Tier:   Tier1,
		Items: []Item{
			{Number: 1, Title: "checked and held", Status: ItemPassed, DecidedBy: []string{"Item01/Something"}},
			{Number: 2, Title: "nobody mechanised it", Status: ItemUnchecked, Undecided: []string{"a person judges it"}},
		},
	}

	rendered := report.String()
	for line := range stringutil.SplitSeq(rendered, "\n") {
		if strings.Contains(line, "nobody mechanised it") && strings.Contains(line, "pass") {
			t.Errorf("an unchecked item rendered as a pass: %q", line)
		}
	}
	if !strings.Contains(rendered, "unchecked") {
		t.Error("the rendering does not say that an item was unchecked")
	}
	if report.Failed() {
		t.Error("a report with an unchecked item reported a failure, which would make people mechanise checks badly to silence it")
	}

	passed, inPart, failed, unchecked := report.Counts()
	if passed != 1 || inPart != 0 || failed != 0 || unchecked != 1 {
		t.Errorf("the counts are %d passed, %d in part, %d failed, %d unchecked", passed, inPart, failed, unchecked)
	}
}

// The other half of the same rule: a mechanised item that failed must fail the
// report, which is the one line of the runner that fails a build.
func TestAFailedItemFailsTheReport(t *testing.T) {
	report := Report{Items: []Item{{Number: 4, Status: ItemFailed}}}
	if !report.Failed() {
		t.Error("a report with a failed item did not report a failure")
	}
	if !strings.Contains(report.String(), "FAIL") {
		t.Error("a failed item does not render as a failure")
	}
}

// The status of an item follows from what happened to its checks, and the
// combinations are few enough to state.
func TestItemStatusFollowsWhatHappened(t *testing.T) {
	cases := []struct {
		name     string
		build    func(*itemOutcome)
		want     ItemStatus
		rendered string
	}{
		{
			name:  "NothingRan",
			build: func(o *itemOutcome) {},
			want:  ItemUnchecked, rendered: "unchecked",
		},
		{
			name:  "NothingRanAndSomethingWasSkipped",
			build: func(o *itemOutcome) { o.skip("it needs a backend") },
			want:  ItemUnchecked, rendered: "unchecked",
		},
		{
			name:  "EverythingRanAndHeld",
			build: func(o *itemOutcome) { o.record("a check", true) },
			want:  ItemPassed, rendered: "pass",
		},
		{
			name: "SomethingHeldAndSomethingWasSkipped",
			build: func(o *itemOutcome) {
				o.record("a check", true)
				o.skip("another needs a backend")
			},
			want: ItemPassedInPart, rendered: "pass in part",
		},
		{
			name: "SomethingFailed",
			build: func(o *itemOutcome) {
				o.record("a check", true)
				o.record("another check", false)
			},
			want: ItemFailed, rendered: "FAIL",
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			out := &itemOutcome{}
			c.build(out)
			if got := out.status(); got != c.want {
				t.Errorf("the status is %v and should be %v", got, c.want)
			}
			if got := c.want.String(); got != c.rendered {
				t.Errorf("the status renders as %q and should render as %q", got, c.rendered)
			}
		})
	}
}

// A check that failed says so beside the name of the check, because a reader
// who cannot tell which check failed has to run the suite again to find out.
func TestAFailedCheckIsNamedAsSuch(t *testing.T) {
	out := &itemOutcome{}
	out.record("Item04/NestedConformance", false)
	if len(out.decidedBy) != 1 || !strings.Contains(out.decidedBy[0], "failed") {
		t.Errorf("the record of a failed check is %v", out.decidedBy)
	}
}

// the driver report has fifteen items and the report prints fifteen, whatever ran.
func TestTheChecklistIsDriverReport(t *testing.T) {
	items := notesGItems()
	if len(items) != 15 {
		t.Fatalf("the checklist has %d items and the driver report has fifteen", len(items))
	}
	for i, item := range items {
		if item.Number != i+1 {
			t.Errorf("item %d of the checklist is numbered %d", i+1, item.Number)
		}
		if strings.TrimSpace(item.Title) == "" {
			t.Errorf("item %d has no title", item.Number)
		}
	}
}

// Every check belongs to an item, names itself and says what it decides, since
// the report prints all three.
func TestEveryCheckIsWellFormed(t *testing.T) {
	seen := map[string]bool{}
	for _, c := range Checks() {
		switch {
		case c.Item < 1 || c.Item > 15:
			t.Errorf("the check %q names item %d", c.Name, c.Item)
		case c.Name == "":
			t.Error("a check has no name")
		case c.Clause == "":
			t.Errorf("the check %q says nothing about what it decides", c.Name)
		case c.run == nil:
			t.Errorf("the check %q does nothing", c.Name)
		case seen[c.Name]:
			t.Errorf("two checks are named %q, so the report cannot tell them apart", c.Name)
		}
		seen[c.Name] = true
	}
}

// Every clause the report says nothing decided belongs to an item that exists,
// or the report would silently drop it.
func TestUndecidedClausesBelongToItems(t *testing.T) {
	for item, clauses := range undecidedClauses(Subject{Tier: Tier1}) {
		if item < 1 || item > 15 {
			t.Errorf("an undecided clause names item %d", item)
		}
		for _, clause := range clauses {
			if strings.TrimSpace(clause) == "" {
				t.Errorf("item %d has an empty undecided clause", item)
			}
		}
	}
}

// The tier decides what item 11 asks of a driver, and a driver that states no
// tier is told that its obligations cannot be stated either.
func TestTheTierDecidesTheBenchmarkObligation(t *testing.T) {
	if Tier1.BenchmarkCadence() == Tier2.BenchmarkCadence() {
		t.Error("the two maintained tiers owe the same benchmark cadence, and section 6 says they do not")
	}
	if !strings.Contains(TierUnstated.BenchmarkCadence(), "cannot be stated") {
		t.Error("a driver with no tier is not told that its obligation cannot be stated")
	}
	clauses := undecidedClauses(Subject{Tier: TierUnstated})
	if len(clauses[15]) < 2 {
		t.Error("a driver with no tier is not told that item 15 is short of a tier")
	}
}

// The report can be kept rather than logged, which is what lets a release gate
// collect it.
func TestTheReportCanBeWrittenToAFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "report.txt")
	report := Report{Driver: "example", Items: []Item{{Number: 1, Title: "something", Status: ItemPassed}}}

	if err := os.WriteFile(path, []byte(report.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "example") {
		t.Error("the written report does not name the driver")
	}
}

// The typed nesting of item 4 is only honest if its descriptor agrees with the
// methods it forwards, and that agreement is what the core's own check makes.
func TestTheTypedNestingIsConsistent(t *testing.T) {
	store := newTypedBytes(NewFake(FakeOptions{Clock: NewClock()}))
	if err := iqkvs.CheckDescriptorConsistency(store); err != nil {
		t.Errorf("the typed nesting's descriptor disagrees with its methods: %v", err)
	}
	if err := iqkvs.Close(store); err != nil {
		t.Errorf("closing: %v", err)
	}
}

// The nesting's second rebuild once dropped fourteen capabilities the typed
// store advertised and had no method for, which kept every driver's item 4
// green while the wrapper itself was wrong. The typed store now has a method
// for every capability a method set can imply, so the rebuild must remove
// nothing, over a store with every capability and over one with each
// withheld. A drop that is not zero means the wrapper has lost a method again
// and this nesting is hiding it.
func TestTheTypedNestingDropsNothing(t *testing.T) {
	withheld := []iqkvs.Capability{0}
	for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
		switch {
		case methodSetCapabilities()&bit == 0, bit == iqkvs.CapBytes:
		case bit == iqkvs.CapLen:
			// One interface, Sizer, carries both, so they are withheld together.
			withheld = append(withheld, iqkvs.CapLen|iqkvs.CapBytes)
		default:
			withheld = append(withheld, bit)
		}
	}

	for _, w := range withheld {
		t.Run("Without_"+w.String(), func(t *testing.T) {
			inner := NewFake(FakeOptions{Withhold: w})
			t.Cleanup(func() { _ = inner.Close() })
			typed := iqkvs.Typed(inner, byteCodec{})
			if drop := typedBytesDrop(typed); drop != 0 {
				t.Errorf("the typed nesting drops %v, which the typed store advertises and has no method for", drop)
			}
			nested := newTypedBytes(inner)
			if got, want := iqkvs.Inspect(nested).Capabilities, typed.Descriptor().Capabilities; got != want {
				t.Errorf("the nesting advertises %v and the typed store beneath it %v", got, want)
			}
		})
	}
}

// A row of a mapping document names a descriptor field, and a row naming a
// field that does not exist is a row nobody can follow.
func TestDescriptorFieldsAreCheckedAgainstTheDescriptor(t *testing.T) {
	for _, path := range []string{"TTL.Resolution", "Limits.MaxValueBytes", "Support[scan]", "Watch.Tier", "Notes"} {
		if !descriptorFieldExists(path) {
			t.Errorf("%q is a descriptor field and the checker says it is not", path)
		}
	}
	for _, path := range []string{"", "Nonsense", "TTL.Nonsense", "Support[nonsense]", "Limits.MaxValueBytes.Deeper"} {
		if descriptorFieldExists(path) {
			t.Errorf("%q is not a descriptor field and the checker accepted it", path)
		}
	}
}

// The leak check of item 3 counts file descriptors where the platform
// publishes them, and a count that is silently zero would pass every leak, so
// the counter is shown to move.
func TestTheDescriptorCountIsReal(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("this platform publishes no descriptor count, and the check reports that rather than guessing")
	}

	before := openDescriptors()
	if before <= 0 {
		t.Fatalf("the process holds %d descriptors, which cannot be right", before)
	}

	f, err := os.CreateTemp(t.TempDir(), "count")
	if err != nil {
		t.Fatal(err)
	}
	if held := openDescriptors(); held <= before {
		t.Errorf("an open file did not change the count: %d before, %d while held", before, held)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if after := openDescriptors(); after != before {
		t.Errorf("the count did not return to %d after the file was closed: %d", before, after)
	}
}

// The table of item 2 is built from the store's feature set, and the reason it
// is built that way is that a list written out by hand goes stale. This is the
// check that it did not: every method of every optional interface the store
// implements that takes a context is a method a cancelled context has to reach,
// and a surface missing from the table is an item 2 that passes without having
// asked about it.
//
// It found five: Append, GetString, SetString, Revision, Txn and the two image
// methods were all absent while the item reported an unqualified pass.
func TestEveryBlockingSurfaceIsInTheTable(t *testing.T) {
	store := NewFake(FakeOptions{Clock: NewClock()})
	defer func() {
		if err := iqkvs.Close(store); err != nil {
			t.Errorf("closing: %v", err)
		}
	}()

	inTable := map[string]bool{}
	for _, op := range blockingOperations(store) {
		inTable[op.name] = true
	}

	features := reflect.ValueOf(iqkvs.FeaturesOf(store))
	set := features.Type()
	context := reflect.TypeFor[context.Context]()
	asked := 0
	for i := range set.NumMethod() {
		accessor := set.Method(i)
		// An accessor is the no-argument method that returns an interface and
		// whether the store implements it. Anything else on the feature set is
		// not a surface.
		if accessor.Type.NumIn() != 1 || accessor.Type.NumOut() != 2 {
			continue
		}
		surface := accessor.Type.Out(0)
		if surface.Kind() != reflect.Interface || accessor.Type.Out(1).Kind() != reflect.Bool {
			continue
		}
		out := features.Method(i).Call(nil)
		if !out[1].Bool() {
			continue
		}
		for methodIndex := 0; methodIndex < surface.NumMethod(); methodIndex++ {
			method := surface.Method(methodIndex)
			if method.Type.NumIn() == 0 || method.Type.In(0) != context {
				continue
			}
			asked++
			if !inTable[method.Name] {
				t.Errorf("%s.%s takes a context and the item 2 table never calls it, so the item passes without asking about it",
					surface.Name(), method.Name)
			}
		}
	}
	// A reflection walk that found nothing would report no gaps for the same
	// reason a broken one would.
	if asked < 20 {
		t.Errorf("the walk found only %d operations taking a context, so it is not walking the feature set", asked)
	}
}

// The leak check of item 3 counts three things and each of the three has to be
// able to fail the check on its own, or the count is decoration.
func TestEachLeakCountFailsOnItsOwn(t *testing.T) {
	before := resources{goroutines: 10, descriptors: 20, connections: 2}
	cases := []struct {
		name  string
		after resources
		want  string
	}{
		{name: "NothingLeaked", after: before, want: ""},
		{name: "AGoroutine", after: resources{goroutines: 11, descriptors: 20, connections: 2}, want: "goroutines"},
		{name: "ADescriptor", after: resources{goroutines: 10, descriptors: 21, connections: 2}, want: "file descriptors"},
		{name: "AConnection", after: resources{goroutines: 10, descriptors: 20, connections: 3}, want: "open connections"},
		{name: "FewerThanBefore", after: resources{goroutines: 9, descriptors: 19, connections: 1}, want: ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := describeLeak(before, c.after)
			switch {
			case c.want == "" && got != "":
				t.Errorf("nothing leaked and the check complained: %s", got)
			case c.want != "" && !strings.Contains(got, c.want):
				t.Errorf("a leak of %s was described as %q", c.want, got)
			}
		})
	}
}

// A driver that supplies no connection count gets the item's connection clause
// printed as undecided, and one that supplies a count does not, because the
// difference between a count nobody took and a count that held is the whole
// distinction this report is for.
func TestTheConnectionCountIsReportedAsTakenOrNotTaken(t *testing.T) {
	without := undecidedClauses(Subject{Tier: Tier1})
	if !containsPhrase(without[3], "counts connections") {
		t.Error("a driver that supplied no connection count is not told that connections went uncounted")
	}
	with := undecidedClauses(Subject{Tier: Tier1, OpenConnections: func() int { return 0 }})
	if containsPhrase(with[3], "counts connections") {
		t.Error("a driver that supplied a connection count is still told that connections went uncounted")
	}
	if !containsPhrase(without[3], "timers") {
		t.Error("no report says that pending timers are not counted, and none of them are")
	}
}

// The two judgements the report makes on the subject's behalf are printed
// beside their item, because a judgement nobody sees is one nobody makes.
func TestTheJudgementsArePrintedBesideTheirItem(t *testing.T) {
	clauses := undecidedClauses(Subject{Tier: Tier1, Withheld: "transactions, while a wrapper is repaired"})
	if !containsPhrase(clauses[14], "reviewer's call") {
		t.Error("item 14 accepts a fixed list of phrases and the report does not say that the list is a judgement")
	}
	if !containsPhrase(clauses[4], "transactions, while a wrapper is repaired") {
		t.Error("a subject that withheld a capability is reported as a plain run of item 4")
	}
	if containsPhrase(undecidedClauses(Subject{Tier: Tier1})[4], "not the one a caller gets") {
		t.Error("a subject that withheld nothing is reported as having withheld something")
	}
}

// The item 1 clause about provisioning is about constructors in general, and a
// report over any driver prints it, so it must not be a fact about one of them.
func TestTheProvisioningClauseIsNotAboutOneDriver(t *testing.T) {
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	root, err := workspaceRoot(cwd)
	if err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(filepath.Join(root, "driver"))
	if err != nil {
		t.Fatal(err)
	}
	driverNames := []string{"memory"}
	for _, entry := range entries {
		if entry.IsDir() && !strings.HasPrefix(entry.Name(), ".") {
			driverNames = append(driverNames, entry.Name())
		}
	}

	for _, clause := range undecidedClauses(Subject{Tier: Tier1})[1] {
		for _, name := range driverNames {
			if strings.Contains(clause, " "+name) {
				t.Errorf("the clause every report prints under item 1 names the driver %q: %q", name, clause)
			}
		}
	}
}

// A declared leak adds a clause that points back at another clause of the same
// item, and this decides that the reference names one rather than assuming
// where it sits.
//
// The reference used to read "the clause above". A clause was then written
// between the two, and the report went out pointing at the new neighbour with
// no word of either sentence changing, which is a wrong statement no reader of
// the source could see. So the reference now quotes the opening of the clause
// it means, and this fails if that opening ever names nothing.
func TestTheClauseADeclaredLeakPointsBackAtIsOneOfTheClausesPrinted(t *testing.T) {
	clauses := undecidedClauses(Subject{
		Tier: Tier1,
		Construction: &Construction{PrintsASecret: []KnownLeak{{
			Name: "TheValueSomethingElseOwns",
			Why:  "the library behind it keeps the credential in an exported field",
		}}},
	})[1]

	var reference string
	for _, clause := range clauses {
		if strings.Contains(clause, "is not claimed for TheValueSomethingElseOwns") {
			reference = clause
		}
	}
	if reference == "" {
		t.Fatal("a declared leak added no clause, so nothing tells a reader which claim is not made for it")
	}
	if strings.Contains(reference, "the clause above") {
		t.Error("the reference points at a position, and the clause in that position changes whenever one is inserted before it")
	}

	quoted := strings.Split(reference, `"`)
	if len(quoted) < 3 {
		t.Fatalf("the reference quotes nothing, so it names no clause: %q", reference)
	}
	opening := quoted[1]
	for _, clause := range clauses {
		if clause != reference && strings.HasPrefix(clause, opening) {
			return
		}
	}
	t.Errorf("the reference quotes %q and no other clause of item 1 begins with it, so it points at nothing", opening)
}

// containsPhrase reports whether any of the clauses carries the phrase.
func containsPhrase(clauses []string, phrase string) bool {
	for _, clause := range clauses {
		if strings.Contains(clause, phrase) {
			return true
		}
	}
	return false
}

// TestEveryRenderingOfACredentialIsAFormTheCheckSearchesFor is the property
// that keeps the printing check from being a search for the wrong thing.
//
// The check drives a list of verbs over a driver's values and searches each
// rendering for a list of forms. If a verb writes a credential in a shape no
// form has, the check reads that rendering as clean and reports a leak as a
// pass. That has happened twice, once with the base64 an encoder writes and
// once with the unbroken hexadecimal %x and %X give, and both times the verb was
// already being driven.
//
// So the two lists are held to each other here: every verb the check drives,
// applied to a credential as text and as the bytes behind it, must produce
// something the form list matches. It fails when a verb is added to the driven
// list and not to the derived one, which is the way the hole was opened both
// times.
func TestEveryRenderingOfACredentialIsAFormTheCheckSearchesFor(t *testing.T) {
	// Long enough that no rendering of it is a run of characters that occurs
	// in anything else, and shaped like a credential somebody would really
	// choose, because a one-character secret renders as text that is in
	// everything.
	const secret = "correct-horse-battery-staple"
	forms := printedForms([]string{secret})

	for _, holder := range []struct {
		what  string
		value any
	}{
		{what: "as text", value: secret},
		{what: "as the bytes behind it", value: []byte(secret)},
	} {
		for _, verb := range printingVerbs() {
			rendered := fmt.Sprintf(verb, holder.value)
			if strings.ContainsRune(verb, 'T') {
				// The one exclusion, and it is not a hole: %T renders any
				// string as "string" and any byte slice as "[]uint8", neither
				// of which is the credential. A form for it would match
				// almost every rendering of anything.
				if strings.Contains(rendered, secret) {
					t.Errorf("%s of a credential held %s carries it after all, in a rendering of %d bytes that is not printed here, so it can no longer be excluded from the forms",
						verb, holder.what, len(rendered))
				}
				continue
			}
			found := false
			for _, form := range forms {
				if strings.Contains(rendered, form.text) {
					found = true
					break
				}
			}
			if !found {
				// The rendering is described rather than quoted, for the
				// reason [assertNoPrintedSecret] gives: this failure fires
				// exactly when the rendering carries the credential, so
				// quoting it writes the credential into a test log, and a test
				// log is read by more people than a production log. The verb
				// and the holder are what a reader needs, because the
				// credential itself is the constant above and reproducing the
				// rendering is one line.
				t.Errorf("%s writes a credential held %s in a shape no form searches for, so the printing check would read it as clean; the rendering is %d bytes and is not printed here",
					verb, holder.what, len(rendered))
			}
		}
	}
}

// TestTheEncodersFormIsSearchedForToo holds the one form no verb produces.
//
// Package encoding/json writes bytes as base64 and consults none of the
// printing methods, so a value with no MarshalJSON writes key material in a
// shape every verb-derived form misses. That is how the hole was found the
// first time, and this is what would find it again.
func TestTheEncodersFormIsSearchedForToo(t *testing.T) {
	const secret = "correct-horse-battery-staple"
	encoded, err := json.Marshal([]byte(secret))
	if err != nil {
		t.Fatalf("encoding a credential as JSON: %v", err)
	}
	forms := printedForms([]string{secret})
	for _, form := range forms {
		if strings.Contains(string(encoded), form.text) {
			return
		}
	}
	t.Errorf("a credential encoded as JSON is in a shape no form searches for; the %d bytes it wrote are not printed here, because they are the credential",
		len(encoded))
}

// leakyString holds a credential the way a configuration with no MarshalJSON
// holds one, which is an ordinary exported field.
//
// The encoders are the renderers with no method to consult: package
// encoding/json asks a value nothing unless it has MarshalJSON, and log/slog's
// JSON handler hands an arbitrary value to an encoder of its own. So the only
// way to see what either writes a credential as is to give one to a type that
// does nothing to protect it, which is the type a driver's configuration was
// before somebody wrote the method.
type leakyString struct{ Password string }

// leakyBytes is the same for key material, which the encoders write as base64
// rather than as text.
type leakyBytes struct{ PrivateKey []byte }

// escapableSecrets returns credentials that hold the characters a JSON encoder
// does not write as themselves.
//
// The first carries all three of the characters the reader demonstrated this
// with: [json.Marshal] replaces each of them with a \u escape, they are
// characters of ordinary passwords, and they were in no form the check searched
// for. The rest are the other escapes
// the encoders make, and the last has nothing to escape at all, so that the
// ordinary case is driven beside the awkward ones and a form list that somehow
// only matched escaped text would fail too.
func escapableSecrets() []string {
	return []string{
		"pa<ss&word>horse-battery",
		"pa\"ss\\word-horse-battery",
		"pa\x01ss\x1fword-horse-battery",
		"pa ss word-horse-battery",
		"correct-horse-battery-staple",
	}
}

// TestEveryEncodingOfACredentialIsAFormTheCheckSearchesFor is the property
// above for the renderers that are not package fmt.
//
// The check's clause says it decides printing through either standard log/slog
// handler and as JSON, and the form list was derived from the verbs alone. A
// reader showed what that costs: encoding/json writes < > and & as <,
// > and &, no form held any of those, and a credential carrying one
// of the three was written in full into a rendering the check read as clean.
// It was not reachable through the four drivers only because every Config here
// happens to have a redacting MarshalJSON, which is a fact about those types
// rather than anything this check enforces.
//
// So the encoders are driven the way the verbs are: over a value that protects
// nothing, for credentials holding each character they escape, and every
// rendering has to carry the credential in a shape the form list matches.
func TestEveryEncodingOfACredentialIsAFormTheCheckSearchesFor(t *testing.T) {
	for _, secret := range escapableSecrets() {
		forms := printedForms([]string{secret})
		for _, holder := range []struct {
			what  string
			value any
		}{
			{what: "as text", value: leakyString{Password: secret}},
			{what: "as the bytes behind it", value: leakyBytes{PrivateKey: []byte(secret)}},
		} {
			encoded, ok := marshalledForm(holder.value)
			if !ok {
				t.Fatalf("encoding/json refused a value holding a credential %s, so nothing is decided here", holder.what)
			}
			driven := append([]rendering{{what: "encoding/json", text: encoded}}, loggedForms(holder.value)...)
			for _, r := range driven {
				if anyFormMatches(r.text, forms) {
					continue
				}
				// Described and not quoted, for the reason the failure above
				// is: this fires exactly when the rendering carries the
				// credential.
				t.Errorf("%s writes a credential held %s in a shape no form searches for, so the printing check would read it as clean; the rendering is %d bytes and is not printed here",
					r.what, holder.what, len(r.text))
			}
		}
	}
}

// anyFormMatches reports whether a rendering carries a credential in one of the
// forms the check searches for.
//
// It is the question [assertNoPrintedSecret] answers, asked in the other
// direction: that function fails when a form is found and these properties fail
// when none is.
func anyFormMatches(text string, forms []printedForm) bool {
	for _, form := range forms {
		if strings.Contains(text, form.text) {
			return true
		}
	}
	return false
}

// checkRecorder collects what a check fails with instead of failing, so that a
// test can prove the check refuses what it must. The embedded interface is the
// real test, which supplies Cleanup and anything else the check calls without
// failing.
type checkRecorder struct {
	testing.TB
	failures []string
}

func (r *checkRecorder) Helper() {}

func (r *checkRecorder) Error(args ...any) {
	r.failures = append(r.failures, fmt.Sprint(args...))
}

func (r *checkRecorder) Errorf(format string, args ...any) {
	r.failures = append(r.failures, fmt.Sprintf(format, args...))
}

// redescribed is a live store published under a descriptor the test changed,
// which is how a store making a false claim is built without writing a store.
type redescribed struct {
	iqkvs.Store
	desc iqkvs.Descriptor
}

func (r redescribed) Descriptor() iqkvs.Descriptor { return r.desc }

// the driver report's sixth item checked only that a store advertising CapTTL states a
// model and a precision. Nothing checked the converse, so
// iqkvs.IntersectDescriptors could combine a store that expires nothing with
// one that expires exactly into a descriptor without CapTTL claiming that
// expiry happens near the requested time, and every check passed it. Each
// store here is a live memory store with its expiry disabled, published as it
// is or with one expiry claim put back, and the fake with expiry withheld, which
// used to keep its model's claim.
func TestItemSixRefusesAnExpiryClaimWithoutTTL(t *testing.T) {
	cases := []struct {
		name  string
		claim func(*iqkvs.Descriptor)
		fake  bool
		want  string
	}{
		{name: "MemoryWithExpiryDisabled"},
		{
			name:  "TheModelTheIntersectionUsedToPublish",
			claim: func(d *iqkvs.Descriptor) { d.Expiration = iqkvs.ApproximateExpiration },
			want:  "the expiration model is approximate",
		},
		{
			name:  "APrecision",
			claim: func(d *iqkvs.Descriptor) { d.TTL.Resolution = time.Millisecond },
			want:  "states a minimum, a maximum or a resolution",
		},
		{name: "TheFakeWithExpiryWithheld", fake: true},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			factory := func(tb testing.TB) iqkvs.Store {
				if c.fake {
					return NewFake(FakeOptions{Clock: NewClock(), Withhold: iqkvs.CapTTL})
				}
				st := memory.NewBalanced(memory.Config{Expiration: memory.ExpirationConfig{Disabled: true}})
				tb.Cleanup(func() { _ = st.Close() })
				d := st.Descriptor()
				if d.Capabilities.Has(iqkvs.CapTTL) {
					tb.Fatalf("memory with expiry disabled advertises CapTTL")
				}
				if c.claim != nil {
					c.claim(&d)
				}
				return redescribed{Store: st, desc: d}
			}

			rec := &checkRecorder{TB: t}
			item6Complete(rec, Subject{Factory: factory})

			if c.want == "" {
				for _, f := range rec.failures {
					t.Errorf("a store making no claim about expiry failed item 6: %s", f)
				}
				return
			}
			found := false
			for _, f := range rec.failures {
				found = found || strings.Contains(f, c.want)
			}
			if !found {
				t.Errorf("item 6 passed a store without CapTTL that %s; it failed with %q", c.want, rec.failures)
			}
		})
	}
}
