package kvtest

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
)

// completeMapping is a document with nothing wrong with it, which each case
// below then breaks in exactly one way.
func completeMapping() string {
	return strings.Join([]string{
		"---",
		"driver: example",
		"tier: 1",
		"backend: an imaginary backend",
		"backend_versions: 1.0 to 1.2",
		`maintainer: "@someone"`,
		"security_plan: ../SECURITY.md",
		"---",
		"",
		"# Conformance mapping: example",
		"",
		"| Capability | Operation | Native | Support | Descriptor |",
		"|---|---|---|---|---|",
		"| ttl | SetTTL | SET PX | native | TTL.Resolution |",
		"| scan | Scan | SCAN MATCH COUNT | emulated-weak | Scan.MayDuplicate |",
		"",
		"| Capability | Why |",
		"|---|---|",
		"| txn | the backend has no transaction and emulating one would not be isolation |",
		"",
	}, "\n")
}

func TestParseMappingReadsTheDocument(t *testing.T) {
	m, err := ParseMapping([]byte(completeMapping()))
	if err != nil {
		t.Fatal(err)
	}
	if m.Driver != "example" || m.Tier != Tier1 || m.Maintainer != "@someone" {
		t.Errorf("the front matter parsed as %+v", m)
	}
	if len(m.Operations) != 2 {
		t.Fatalf("the document has two operation rows and %d parsed", len(m.Operations))
	}
	if m.Operations[1].Support != iqkvs.EmulatedWeak {
		t.Errorf("the second row's support level parsed as %v", m.Operations[1].Support)
	}
	if m.Operations[1].Also != nil {
		t.Errorf("a single level parsed with alternatives %v", m.Operations[1].Also)
	}
	choice, err := ParseMapping([]byte(strings.Replace(completeMapping(), "| native |",
		"| native (1.2) or emulated-strong (1.0 and 1.1) |", 1)))
	if err != nil {
		t.Fatal(err)
	}
	if row := choice.Operations[0]; row.Support != iqkvs.Native || len(row.Also) != 1 || row.Also[0] != iqkvs.EmulatedStrong {
		t.Errorf("a version-dependent level parsed as %v, also %v", row.Support, row.Also)
	}
	if len(m.Refusals) != 1 || m.Refusals[0].Capability != "txn" {
		t.Errorf("the refusals parsed as %+v", m.Refusals)
	}
	if problems := m.Problems(); len(problems) != 0 {
		t.Errorf("a complete document was complained about: %v", problems)
	}
}

// A document a checker cannot read is a document that cannot be a gate, so
// every way of being unreadable is a parse failure rather than a silent pass.
func TestMalformedDocumentsAreRefused(t *testing.T) {
	cases := map[string]string{
		"NoFrontMatter":       "# Just a heading\n",
		"UnclosedFrontMatter": "---\ndriver: example\n",
		"UnknownTier":         strings.Replace(completeMapping(), "tier: 1", "tier: platinum", 1),
		"NoOperationsTable":   "---\ndriver: example\ntier: 1\n---\n\nnothing here\n",
		"UnknownSupport":      strings.Replace(completeMapping(), "| native |", "| brilliant |", 1),
		"AnUnqualifiedChoice": strings.Replace(completeMapping(), "| native |", "| native or emulated-strong |", 1),
		"AnUnknownChoice":     strings.Replace(completeMapping(), "| native |", "| native (2) or brilliant (1) |", 1),
		"NotAKeyAndValue":     strings.Replace(completeMapping(), "driver: example", "driver", 1),
	}

	for name, document := range cases {
		t.Run(name, func(t *testing.T) {
			switch _, err := ParseMapping([]byte(document)); {
			case err != nil:
				if !errors.Is(err, ErrMalformedMapping) {
					t.Errorf("the refusal does not wrap ErrMalformedMapping: %v", err)
				}
			default:
				t.Fatal("the document was accepted")
			}
		})
	}
}

// The document's own defects are reported without a store, because the command
// that walks every driver has no store to compare against.
func TestProblemsFindsWhatTheDocumentItselfGetsWrong(t *testing.T) {
	cases := map[string]struct {
		document string
		mentions string
	}{
		"DuplicateRow": {
			document: strings.Replace(completeMapping(),
				"| scan | Scan | SCAN MATCH COUNT | emulated-weak | Scan.MayDuplicate |",
				"| ttl | Touch | EXPIRE | native | TTL.Min |", 1),
			mentions: "more than one row",
		},
		"UnknownCapability": {
			document: strings.Replace(completeMapping(), "| ttl |", "| telepathy |", 1),
			mentions: "does not have",
		},
		"ClaimedAndRefused": {
			document: strings.Replace(completeMapping(), "| txn | the backend", "| ttl | the backend", 1),
			mentions: "both claimed and refused",
		},
		"RefusalWithNoReason": {
			document: strings.Replace(completeMapping(),
				"| txn | the backend has no transaction and emulating one would not be isolation |",
				"| txn |  |", 1),
			mentions: "no reason",
		},
		"DescriptorFieldThatDoesNotExist": {
			document: strings.Replace(completeMapping(), "TTL.Resolution", "TTL.Nonsense", 1),
			mentions: "which the descriptor does not have",
		},
		"NoMaintainer": {
			document: strings.Replace(completeMapping(), `maintainer: "@someone"`, "maintainer:", 1),
			mentions: "names no maintainer",
		},
		"NoSecurityPlan": {
			document: strings.Replace(completeMapping(), "security_plan: ../SECURITY.md", "security_plan:", 1),
			mentions: "no security-update plan",
		},
		"NoVersionWindow": {
			document: strings.Replace(completeMapping(), "backend_versions: 1.0 to 1.2", "backend_versions:", 1),
			mentions: "no backend version window",
		},
	}

	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			m, err := ParseMapping([]byte(c.document))
			if err != nil {
				t.Fatalf("the fabricated document did not parse: %v", err)
			}
			problems := strings.Join(m.Problems(), "\n")
			if !strings.Contains(problems, c.mentions) {
				t.Errorf("the complaints do not mention %q:\n%s", c.mentions, problems)
			}
		})
	}
}

// documentFor renders a document that agrees with a store exactly, so that each
// case below can break it in one way and see one complaint.
//
// It is generated from the descriptor rather than written out because the point
// of the cases is the difference each one introduces, and a hand-written
// document would carry differences nobody intended as well.
func documentFor(t *testing.T, d iqkvs.Descriptor, plan string) string {
	t.Helper()

	lines := []string{
		"---",
		"driver: " + d.Driver,
		"tier: 1",
		"backend: a store that is running in this test",
		"backend_versions: this process",
		`maintainer: "@someone"`,
		"security_plan: " + plan,
		"probed: " + strconv.FormatBool(d.Probed),
		"---",
		"",
		"| Capability | Operation | Native | Support | Descriptor |",
		"|---|---|---|---|---|",
	}
	for _, e := range capabilityNames() {
		if !d.Capabilities.Has(e.capability) {
			continue
		}
		lines = append(lines, "| "+e.name+" | the portable method | the native call | "+
			d.SupportFor(e.capability).String()+" | Notes |")
	}
	lines = append(lines, "", "| Capability | Why |", "|---|---|")
	lines = append(lines, "| "+unadvertised(t, d)+" | the store does not do it, and this is the reason |", "")
	return strings.Join(lines, "\n")
}

// unadvertised returns a capability the store does not claim, for the refusals
// table and for the cases that need a name the store will disagree with.
func unadvertised(t *testing.T, d iqkvs.Descriptor) string {
	t.Helper()
	for _, e := range capabilityNames() {
		if !d.Capabilities.Has(e.capability) {
			return e.name
		}
	}
	t.Fatal("the store advertises every capability there is, so no case here can name one it refuses")
	return ""
}

// The gate is the agreement between the document and the running store, and a
// gate is worth what its ability to fail is worth. Every way the two can
// disagree is driven here against a real store, because the alternative is a
// happy path that would pass just as well if the comparison had been deleted.
func TestTheGateComparesTheDocumentWithTheStore(t *testing.T) {
	store := NewFake(FakeOptions{Clock: NewClock()})
	defer func() { _ = iqkvs.Close(store) }()
	d := iqkvs.Inspect(store)

	// The document is given a path, and the plan is named relative to it, so
	// that the plan resolves the way it does for a driver.
	dir := t.TempDir()
	const plan = "SECURITY.md"
	if err := os.WriteFile(filepath.Join(dir, plan), []byte("the plan"), 0o600); err != nil {
		t.Fatal(err)
	}
	document := filepath.Join(dir, "MAPPING.md")
	agreeing := documentFor(t, d, plan)

	parsed, err := ParseMapping([]byte(agreeing))
	if err != nil {
		t.Fatalf("the generated document did not parse: %v", err)
	}
	if problems := parsed.Problems(); len(problems) != 0 {
		t.Fatalf("the generated document is not a well formed one: %v", problems)
	}
	if disagreements := parsed.Disagreements(document, d); len(disagreements) != 0 {
		t.Fatalf("a document generated from the store disagrees with it: %v", disagreements)
	}

	advertised := capabilityNames()[0].name
	if !d.Capabilities.Has(capabilityNames()[0].capability) {
		t.Fatalf("the first capability is not one the fake advertises, so these cases name the wrong one")
	}
	missing := unadvertised(t, d)

	cases := map[string]struct {
		document string
		mentions string
	}{
		"TheDriverIsAnother": {
			document: strings.Replace(agreeing, "driver: "+d.Driver, "driver: somebody-else", 1),
			mentions: "the store says it is",
		},
		"TheSupportLevelDiffers": {
			document: strings.Replace(agreeing,
				"| "+advertised+" | the portable method | the native call | "+d.SupportFor(capabilityNames()[0].capability).String(),
				"| "+advertised+" | the portable method | the native call | emulated-weak", 1),
			mentions: "the store reports it as",
		},
		"NoneOfTheVersionsLevelsIsTheStores": {
			document: strings.Replace(agreeing,
				"| "+advertised+" | the portable method | the native call | "+d.SupportFor(capabilityNames()[0].capability).String(),
				"| "+advertised+" | the portable method | the native call | emulated-weak (2) or unknown (1)", 1),
			mentions: "the store reports it as",
		},
		"ARowForSomethingTheStoreDoesNotDo": {
			document: strings.Replace(agreeing, "| "+advertised+" |", "| "+missing+" |", 1),
			mentions: "the store does not advertise it",
		},
		"ACapabilityWithNoRow": {
			document: strings.Replace(agreeing,
				"| "+advertised+" | the portable method | the native call | "+
					d.SupportFor(capabilityNames()[0].capability).String()+" | Notes |\n", "", 1),
			mentions: "the document has no row for it",
		},
		"ARefusalOfSomethingTheStoreDoes": {
			document: strings.Replace(agreeing, "| "+missing+" | the store does not do it",
				"| "+advertised+" | the store does not do it", 1),
			mentions: "and the store advertises it",
		},
		"TheSecurityPlanIsNotThere": {
			document: strings.Replace(agreeing, "security_plan: "+plan, "security_plan: nowhere/SECURITY.md", 1),
			mentions: "security-update plan the document names is not there",
		},
		"TheProbedClaimDiffers": {
			document: strings.Replace(agreeing, "probed: "+strconv.FormatBool(d.Probed),
				"probed: "+strconv.FormatBool(!d.Probed), 1),
			mentions: "the store reports probed=",
		},
	}

	// A level the store reaches on another version of the backend, named
	// second, is still the store's level.
	level := d.SupportFor(capabilityNames()[0].capability).String()
	either := strings.Replace(agreeing, "| the native call | "+level+" |",
		"| the native call | emulated-weak (2) or "+level+" (1) |", 1)
	if either == agreeing {
		t.Fatal("the alternative case changed nothing")
	}
	switch m, err := ParseMapping([]byte(either)); {
	case err != nil:
		t.Fatal(err)
	default:
		if disagreements := m.Disagreements(document, d); len(disagreements) != 0 {
			t.Errorf("a document naming the store's level as one version's disagrees with it: %v", disagreements)
		}
	}

	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			if c.document == agreeing {
				t.Fatal("this case changed nothing, so it would pass whatever the gate did")
			}
			m, err := ParseMapping([]byte(c.document))
			if err != nil {
				t.Fatalf("the fabricated document did not parse: %v", err)
			}
			complaints := strings.Join(append(m.Problems(), m.Disagreements(document, d)...), "\n")
			if !strings.Contains(complaints, c.mentions) {
				t.Errorf("the complaints do not mention %q:\n%s", c.mentions, complaints)
			}
		})
	}
}

// A front-matter key nothing reads would be a fact a driver author believes is
// checked, so the parser refuses one rather than discarding it.
func TestAFrontMatterKeyNobodyReadsIsRefused(t *testing.T) {
	document := strings.Replace(completeMapping(), "tier: 1", "tier: 1\nprobed_recently: true", 1)
	switch _, err := ParseMapping([]byte(document)); {
	case err != nil:
		if !errors.Is(err, ErrMalformedMapping) {
			t.Errorf("the refusal does not wrap ErrMalformedMapping: %v", err)
		}
	default:
		t.Fatal("a front-matter key no checker reads was accepted")
	}

	// Every key the parser does read is accepted, or the list and the parser
	// have drifted apart.
	for _, key := range frontMatterKeys() {
		if !strings.Contains(completeMapping(), key+":") && key != "probed" {
			t.Errorf("the complete document does not carry the front-matter key %q", key)
		}
	}
	with := strings.Replace(completeMapping(), "tier: 1", "tier: 1\nprobed: false", 1)
	m, err := ParseMapping([]byte(with))
	if err != nil {
		t.Fatalf("a document stating probed was refused: %v", err)
	}
	if m.Probed == nil || *m.Probed {
		t.Errorf("the probed claim parsed as %v", m.Probed)
	}
}

// The security-update plan is resolved against the document rather than against
// the working directory, so that a checker and a test look at one file.
func TestTheSecurityPlanIsResolvedAgainstTheDocument(t *testing.T) {
	m := Mapping{SecurityPlan: "../../SECURITY.md"}
	got := SecurityPlanPath("driver/file/MAPPING.md", m)
	if got != "SECURITY.md" {
		t.Errorf("the plan resolved to %q", got)
	}
}
