package redis

import (
	"os"
	"slices"
	"strings"
	"testing"
	"unicode"

	"github.com/iqhive/iqkvs"
)

// casRow is one row of the mapping document's compare-and-swap table.
type casRow struct {
	mode       CASMode
	versioning bool
	capability string
	native     string
	support    iqkvs.SupportLevel
}

// casTable reads the compare-and-swap table out of the mapping document.
//
// It is read here rather than in kvtest for the same reason the native column
// is: a toolkit that knows no backend cannot check a sentence about commands,
// and this table is one row per strategy rather than one per capability, which
// is a shape the portable gate does not have.
func casTable(tb testing.TB) []casRow {
	tb.Helper()
	data, err := os.ReadFile("MAPPING.md")
	if err != nil {
		tb.Fatalf("reading the mapping document: %v", err)
	}
	var rows []casRow
	for line := range strings.SplitSeq(string(data), "\n") {
		if !strings.HasPrefix(line, "|") {
			continue
		}
		cells := strings.Split(strings.Trim(line, "|"), "|")
		if len(cells) != 5 {
			continue
		}
		for i := range cells {
			cells[i] = strings.TrimSpace(cells[i])
		}
		mode, known := casModeByName(cells[0])
		if !known {
			continue
		}
		level, ok := supportLevelByName(cells[4])
		if !ok {
			tb.Fatalf("the row for %s gives the support level as %q", cells[0], cells[4])
		}
		rows = append(rows, casRow{
			mode:       mode,
			versioning: cells[1] == "versions",
			capability: cells[2],
			native:     cells[3],
			support:    level,
		})
	}
	if len(rows) == 0 {
		tb.Fatal("the mapping document has no compare-and-swap table, so this test decides nothing")
	}
	return rows
}

// casModeByName is the document's spelling of a mode read back as one.
func casModeByName(name string) (CASMode, bool) {
	for _, mode := range CASModes() {
		if mode.String() == name {
			return mode, true
		}
	}
	return CASOff, false
}

// supportLevelByName is the document's spelling of a support level read back as
// one.
func supportLevelByName(name string) (iqkvs.SupportLevel, bool) {
	for _, level := range []iqkvs.SupportLevel{
		iqkvs.Native, iqkvs.EmulatedStrong, iqkvs.EmulatedWeak, iqkvs.Unknown, iqkvs.Unsupported,
	} {
		if level.String() == name {
			return level, true
		}
	}
	return iqkvs.Unsupported, false
}

// casShape builds the store shape a subject produces, without the readiness
// check that decides whether the backend can run it.
//
// The two are different questions and only one of them needs a server. What a
// strategy stores, which capabilities it keeps and what it says a swap becomes
// are properties of this code, so the document can be held to all five
// candidates here; whether this server can run one is what [OpenCAS] refuses on
// and what the record beside the table says.
func casShape(tb testing.TB, base *Store, subject casSubject) *casBase {
	tb.Helper()
	cfg := base.cfg
	cfg.CAS, cfg.Versioning = subject.mode, subject.versioning
	// A store value rather than a copy of the one the harness opened: a Store
	// carries the flag that makes it closed and the lock that guards closing
	// it, and copying those would be copying a lock. What the description needs
	// is the configuration and the descriptor, which are values.
	described := &Store{cfg: cfg, client: base.client, desc: base.desc, own: base.own}

	var strategy casStrategy
	switch subject.mode {
	case CASNative:
		strategy = newNativeCAS(described)
	case CASTransaction:
		strategy = newWatchCAS(described, subject.versioning)
	default:
		strategy = newScriptCAS(described, subject.mode, subject.versioning)
	}
	shape := &casBase{base: described, strategy: strategy, counters: strategy.counters()}
	shape.desc = shape.describe()
	return shape
}

// TestTheMappingDocumentDescribesAllFiveCandidates is the gate over the table
// the compare-and-swap modes added.
//
// It holds the document to the code in both directions, which is what stops a
// table like this from becoming a description of what somebody meant. Every row
// names a capability the mode's descriptor advertises at the level the row
// states, the row's sentence about commands is the one the strategy itself
// gives, and every capability a mode advertises has a row.
func TestTheMappingDocumentDescribesAllFiveCandidates(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	base := h.open(t)
	rows := casTable(t)

	covered := map[string]bool{}
	for _, row := range rows {
		subject := casSubject{mode: row.mode, versioning: row.versioning}
		t.Run(subject.name()+"/"+row.capability, func(t *testing.T) {
			shape := casShape(t, base, subject)
			capability, known := capabilityByDocumentName(row.capability)
			if !known {
				t.Fatalf("the row names the capability %q, which this library does not have", row.capability)
			}
			desc := shape.Descriptor()
			if !desc.Capabilities.Has(capability) {
				t.Fatalf("the document gives %s a row and the store does not advertise it", row.capability)
			}
			if level := desc.SupportFor(capability); level != row.support {
				t.Errorf("the document says %s is %v and the store reports %v", row.capability, row.support, level)
			}
			if row.native != shape.strategy.native() {
				t.Errorf("the document says a swap is %q and the strategy says %q", row.native, shape.strategy.native())
			}
			covered[subject.name()+"/"+row.capability] = true
		})
	}

	for _, subject := range casSubjects() {
		shape := casShape(t, base, subject)
		for _, capability := range []struct {
			name string
			bit  iqkvs.Capability
		}{
			{"value_cas", iqkvs.CapValueCAS},
			{"version", iqkvs.CapVersion},
		} {
			if !shape.Descriptor().Capabilities.Has(capability.bit) {
				continue
			}
			if !covered[subject.name()+"/"+capability.name] {
				t.Errorf("%s advertises %s and the document has no row for it", subject.name(), capability.name)
			}
		}
	}
}

// capabilityByDocumentName reads the document's spelling of a capability.
//
// Only the two the compare-and-swap table can name are here, because a row that
// named anything else would be describing a capability no strategy decides.
func capabilityByDocumentName(name string) (iqkvs.Capability, bool) {
	switch name {
	case "value_cas":
		return iqkvs.CapValueCAS, true
	case "version":
		return iqkvs.CapVersion, true
	default:
		return 0, false
	}
}

// TestTheNativeColumnOfTheCASTableIsWhatArrives holds the sentence about
// commands to the commands.
//
// The support level and the capability are the descriptor's and a gate can
// compare them. What a swap becomes is prose, and prose is what drifts, so for
// every candidate a swap is performed and the row is held to it in both
// directions: every command that characterises a strategy and arrived must be
// named in the row, and every such command the row names must have arrived.
//
// One direction alone is the weaker half. A row that said FCALL, WATCH and EXEC
// of a strategy that sends one EVALSHA would pass a check that only looked at
// what arrived, because everything that arrived was named; it is the other
// direction that refuses it.
//
// Two calls rather than one, because a row may name a command that is sent only
// when the server has forgotten the program. The second call is made after a
// SCRIPT FLUSH, which is the one condition that produces it, and the two
// windows together are what the row is held to.
func TestTheNativeColumnOfTheCASTableIsWhatArrives(t *testing.T) {
	rows := casTable(t)

	for _, subject := range casSubjects() {
		t.Run(subject.name(), func(t *testing.T) {
			h := newHarness(t, configAnswers, defaultSettings())
			doubled := subject.drive(t, h)
			store := subject.openCAS(t, h)
			ctx := t.Context()
			if err := store.Set(ctx, "mapped", []byte("before")); err != nil {
				t.Fatal(err)
			}
			// A first swap warms the script cache, so that what is recorded is
			// the steady state rather than the loading of a program.
			if _, err := store.CompareAndSwapValue(ctx, "mapped", []byte("before"), []byte("between"), iqkvs.WriteOptions{}); err != nil {
				t.Fatal(err)
			}

			sent := casRecord(t, h, doubled)
			if _, err := store.CompareAndSwapValue(ctx, "mapped", []byte("between"), []byte("after"), iqkvs.WriteOptions{}); err != nil {
				t.Fatal(err)
			}
			arrived := tokensIn(sent.take())
			steady := len(arrived)

			if err := store.Client().Do(ctx, store.Client().B().ScriptFlush().Build()).Error(); err != nil {
				t.Fatalf("flushing the script cache: %v", err)
			}
			if _, err := store.CompareAndSwapValue(ctx, "mapped", []byte("after"), []byte("last"), iqkvs.WriteOptions{}); err != nil {
				t.Fatal(err)
			}
			arrived = append(arrived, tokensIn(sent.take())...)

			var cell string
			for _, row := range rows {
				if row.mode == subject.mode && row.versioning == subject.versioning && row.capability == "value_cas" {
					cell = row.native
				}
			}
			if cell == "" {
				t.Fatalf("the document has no value_cas row for %s", subject.name())
			}

			for _, token := range arrived {
				if !namesCommand(cell, token) {
					t.Errorf("the swap sent %s and the row does not name it: %q", token, cell)
				}
			}
			if len(arrived) == 0 {
				t.Error("the swap sent nothing that tells one strategy from another, so this row decides nothing")
			}
			for _, token := range casTokens() {
				if !namesCommand(cell, token) {
					continue
				}
				if !slices.Contains(arrived, token) {
					t.Errorf("the row names %s and no swap sent it, in the steady state or after a script flush: %q sent %v",
						token, cell, arrived)
				}
			}
			if steady == 0 {
				t.Error("the steady-state swap sent nothing at all, so the window recorded the wrong call")
			}
		})
	}
}

// casRecord is the record of what arrived, from whichever of the two hooks this
// candidate is running behind.
//
// A candidate driven against the double has the double's hook installed and one
// server takes one hook, so a second recorder would replace it and the
// candidate would stop being answered halfway through the test.
func casRecord(tb testing.TB, h *harness, doubled *casDouble) interface{ take() [][]string } {
	tb.Helper()
	if doubled != nil {
		return doubled.record(tb)
	}
	return h.record(tb)
}

// casTokens are the words that tell one candidate's traffic from another's.
//
// They are the commands only one delivery sends, and the modifier that is the
// whole of the native comparison: a swap that is one SET is told apart from
// every other write this driver makes by IFEQ rather than by the command's
// name. Nothing a program issues from inside itself is here, because the
// in-process server dispatches those as though they had arrived, and a check
// that counted them would be reading a script's body off the wire and calling
// it the mapping.
func casTokens() []string {
	return []string{"EVALSHA", "EVAL", "FCALL", "WATCH", "MULTI", "EXEC", "IFEQ"}
}

// tokensIn reduces a record to the words that characterise a strategy, in the
// order they arrived.
func tokensIn(recorded [][]string) []string {
	var out []string
	for _, cmd := range recorded {
		for _, word := range cmd {
			for _, token := range casTokens() {
				if strings.EqualFold(word, token) {
					out = append(out, token)
				}
			}
		}
	}
	return out
}

// namesCommand reports whether a cell of the document names a command.
//
// It compares words rather than substrings, because every cell that names
// EVALSHA contains EVAL: a row that claimed only the hash-cached form would
// otherwise appear to name the source form as well, and the direction that
// holds the document to sending what it names would pass on a cell that never
// mentioned it.
func namesCommand(cell, command string) bool {
	words := strings.FieldsFunc(cell, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
	for _, word := range words {
		if strings.EqualFold(word, command) {
			return true
		}
	}
	return false
}
