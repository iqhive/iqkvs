package memcached

import (
	"os"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// mappingPath is the conformance mapping document this driver is held to.
const mappingPath = "MAPPING.md"

// TestMappingAgreesWithTheDefaultStore runs the toolkit's gate.
//
// It opens the store the front matter describes, which is the meta protocol's,
// and holds every row of the first table to the descriptor that store reports.
func TestMappingAgreesWithTheDefaultStore(t *testing.T) {
	h := newHarness(t, ProtocolMeta)
	kvtest.CheckMapping(t, h.open(t), mappingPath)
}

// TestMappingAgreesWithEveryProtocol is the half of the gate the toolkit cannot
// run.
//
// A mapping document describes one store, and this driver has four. The second
// table in MAPPING.md states a level per Config.Protocol, and this opens a store
// per variant and holds that column to it in both directions: a cell that names
// a level must be a capability the store advertises at that level, a dash must
// be one it does not advertise, and a capability the store advertises must have
// a cell.
func TestMappingAgreesWithEveryProtocol(t *testing.T) {
	table := readProtocolTable(t)

	data, err := os.ReadFile(mappingPath)
	if err != nil {
		t.Fatalf("reading the mapping document: %v", err)
	}
	document, err := kvtest.ParseMapping(data)
	if err != nil {
		t.Fatalf("%v", err)
	}
	for _, problem := range document.Problems() {
		t.Error(problem)
	}

	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			desc := h.open(t).Descriptor()

			claimed := map[iqkvs.Capability]bool{}
			for name, cells := range table {
				capability, known := capabilityByName(name)
				if !known {
					t.Fatalf("the per-protocol table names %q, which is not a capability", name)
				}
				cell, ok := cells[protocol]
				if !ok {
					t.Fatalf("the per-protocol table has no column for %s", protocol)
				}
				if cell == "–" || cell == "-" {
					if desc.Capabilities.Has(capability) {
						t.Errorf("the document says %s does not advertise %s and the store advertises it", protocol, name)
					}
					continue
				}
				claimed[capability] = true
				if !desc.Capabilities.Has(capability) {
					t.Errorf("the document gives %s a level for %s and the store does not advertise it", protocol, name)
					continue
				}
				if got := desc.SupportFor(capability).String(); got != cell {
					t.Errorf("the document says %s is %s on %s and the store reports %s", name, cell, protocol, got)
				}
			}

			for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
				if desc.Capabilities.Has(bit) && !claimed[bit] {
					t.Errorf("the store on %s advertises %v and the per-protocol table has no cell for it", protocol, bit)
				}
			}

			// A refusal is a claim about the driver rather than about one
			// variant, so every variant is held to it. This is the half of the
			// toolkit's gate that the per-protocol table does not carry, and
			// without it a variant could quietly advertise something the
			// document says this driver does not do.
			for _, refusal := range document.Refusals {
				capability, known := capabilityByName(refusal.Capability)
				if !known {
					continue
				}
				if desc.Capabilities.Has(capability) {
					t.Errorf("the document refuses %s and the store on %s advertises it", refusal.Capability, protocol)
				}
			}
		})
	}
}

// readProtocolTable reads the second table of MAPPING.md, the one with a column
// per protocol.
//
// It is found by its heading row rather than by its position, which is what
// lets the document carry as much prose as its author likes without the checker
// reading a different table.
func readProtocolTable(t *testing.T) map[string]map[Protocol]string {
	t.Helper()
	data, err := os.ReadFile(mappingPath)
	if err != nil {
		t.Fatalf("reading the mapping document: %v", err)
	}

	want := []string{"capability", "adapter", "text", "binary", "meta"}
	lines := strings.Split(string(data), "\n")
	for i, line := range lines {
		if !sameCells(cellsOf(line), want) {
			continue
		}
		table := map[string]map[Protocol]string{}
		for _, row := range lines[i+2:] {
			cells := cellsOf(row)
			if len(cells) != len(want) {
				break
			}
			table[cells[0]] = map[Protocol]string{
				ProtocolAdapter: cells[1],
				ProtocolText:    cells[2],
				ProtocolBinary:  cells[3],
				ProtocolMeta:    cells[4],
			}
		}
		if len(table) == 0 {
			t.Fatal("the per-protocol table has a heading and no rows")
		}
		return table
	}
	t.Fatalf("the mapping document has no table headed %v", want)
	return nil
}

// cellsOf splits one markdown table row.
func cellsOf(line string) []string {
	trimmed := strings.TrimSpace(line)
	if !strings.HasPrefix(trimmed, "|") {
		return nil
	}
	parts := strings.Split(strings.Trim(trimmed, "|"), "|")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		out = append(out, strings.TrimSpace(part))
	}
	return out
}

// sameCells reports whether a row is exactly these headings.
func sameCells(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if !strings.EqualFold(got[i], want[i]) {
			return false
		}
	}
	return true
}

// capabilityByName resolves a capability from the name the core package spells
// it with.
//
// The toolkit has one of these and does not export it, and a table of names
// here would be a second spelling that could drift from the first. Walking the
// bits and comparing what the capability itself prints cannot drift.
func capabilityByName(name string) (iqkvs.Capability, bool) {
	for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
		if bit.String() == name {
			return bit, true
		}
	}
	return 0, false
}
