package kvtest

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
)

// Mapping is a driver's conformance mapping document, parsed.
//
// the driver contract accepts a driver only with one of these, the driver tier policy repeats it and
// the driver report's fifteenth item requires it, and until now nothing said what one
// is. It is a document a person reads and a checker parses: the front matter
// carries the facts a gate compares against the running store, the rows say
// what each portable operation becomes at the backend, and the refusals say
// what the driver will not do and why. The gate is the agreement between the
// document and the store, not the quality of the prose.
type Mapping struct {
	// Driver is the name the descriptor must also give.
	Driver string
	// Tier is the maintenance tier the driver claims.
	Tier Tier
	// Backend names the backend in a phrase.
	Backend string
	// BackendVersions is the version window the driver is tested against.
	BackendVersions string
	// Maintainer is the named person or team item 15 requires.
	Maintainer string
	// SecurityPlan is the path, relative to the document, of the
	// security-update plan item 15 requires.
	SecurityPlan string
	// Probed is what the front matter says about whether the descriptor was
	// settled by a probe, and is nil when the document does not say. It is a
	// pointer because the absence of the statement and a statement of false
	// are different documents: the first says nothing and the second makes a
	// claim the gate holds to the running store.
	Probed *bool
	// Operations is one row per portable operation the driver claims.
	Operations []MappingRow
	// Refusals is what the driver does not do, and why.
	Refusals []MappingRefusal
}

// MappingRow is one portable operation and what it becomes at the backend.
type MappingRow struct {
	// Capability is the name of the capability bit the row is about, spelled
	// as [iqkvs.Capability.String] spells it.
	Capability string
	// Operation is the portable method the caller uses.
	Operation string
	// Native is the backend command or system call the driver issues.
	Native string
	// Support is the level the descriptor must report for this capability.
	Support iqkvs.SupportLevel
	// Also is any other level the descriptor may report instead, for a
	// capability whose level depends on the backend's version. The cell
	// then names each level with the versions it holds for in parentheses,
	// "native (18 and later) or emulated-strong (15 to 17)", and Support is
	// the first.
	Also []iqkvs.SupportLevel
	// Descriptor is the dotted path of the descriptor field that follows from
	// this row, so that a reader can check the claim against the store.
	Descriptor string
}

// MappingRefusal is one capability the driver does not claim, and the reason.
type MappingRefusal struct {
	// Capability is the name of the capability bit that is refused.
	Capability string
	// Why is the reason, which is the part of the document a person reads.
	Why string
}

// ErrMalformedMapping is returned when a mapping document cannot be parsed.
var ErrMalformedMapping = errors.New("kvtest: malformed conformance mapping document")

// ParseMapping reads a conformance mapping document.
//
// The format is deliberately small: front matter of plain key and value lines
// between two rules, then two markdown tables found by their heading row. It
// parses with the standard library alone because the root module has no
// dependencies, and a document format that needed one would push the dependency
// on to every driver author.
func ParseMapping(data []byte) (Mapping, error) {
	lines := strings.Split(strings.ReplaceAll(string(data), "\r\n", "\n"), "\n")

	front, rest, err := splitFrontMatter(lines)
	if err != nil {
		return Mapping{}, err
	}

	// A front-matter key nothing reads is worse than no key at all: it reads
	// like a fact a checker holds the driver to, and it is discarded. So an
	// unknown one is a malformed document rather than a silent omission.
	for key := range front {
		if !slices.Contains(frontMatterKeys(), key) {
			return Mapping{}, fmt.Errorf("%w: the front matter carries %q, which no checker reads, so it would state a fact nothing holds this driver to",
				ErrMalformedMapping, key)
		}
	}

	m := Mapping{
		Driver:          front["driver"],
		Backend:         front["backend"],
		BackendVersions: front["backend_versions"],
		Maintainer:      front["maintainer"],
		SecurityPlan:    front["security_plan"],
	}
	tier, ok := parseTier(front["tier"])
	if !ok {
		return Mapping{}, fmt.Errorf("%w: the front matter's tier is %q, which is not 1, 2 or community",
			ErrMalformedMapping, front["tier"])
	}
	m.Tier = tier
	if stated, present := front["probed"]; present {
		probed, ok := parseBool(stated)
		if !ok {
			return Mapping{}, fmt.Errorf("%w: the front matter says probed is %q, which is neither true nor false",
				ErrMalformedMapping, stated)
		}
		m.Probed = &probed
	}

	rows, err := tableRows(rest, []string{"capability", "operation", "native", "support", "descriptor"})
	if err != nil {
		return Mapping{}, err
	}
	for _, cells := range rows {
		level, also, ok := parseSupportCell(cells[3])
		if !ok {
			return Mapping{}, fmt.Errorf("%w: the row for %q gives the support level as %q",
				ErrMalformedMapping, cells[0], cells[3])
		}
		m.Operations = append(m.Operations, MappingRow{
			Capability: cells[0],
			Operation:  cells[1],
			Native:     cells[2],
			Support:    level,
			Also:       also,
			Descriptor: cells[4],
		})
	}

	refusals, err := tableRows(rest, []string{"capability", "why"})
	if err != nil {
		return Mapping{}, err
	}
	for _, cells := range refusals {
		m.Refusals = append(m.Refusals, MappingRefusal{Capability: cells[0], Why: cells[1]})
	}

	return m, nil
}

// splitFrontMatter separates the leading key and value block from the rest.
func splitFrontMatter(lines []string) (map[string]string, []string, error) {
	start := -1
	for i, line := range lines {
		if strings.TrimSpace(line) == "" {
			continue
		}
		if strings.TrimSpace(line) == "---" {
			start = i
		}
		break
	}
	if start < 0 {
		return nil, nil, fmt.Errorf("%w: it begins with no front matter, and a checker reads the front matter", ErrMalformedMapping)
	}

	front := map[string]string{}
	for i := start + 1; i < len(lines); i++ {
		line := strings.TrimSpace(lines[i])
		if line == "---" {
			return front, lines[i+1:], nil
		}
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, found := strings.Cut(line, ":")
		if !found {
			// The line is named by its position rather than quoted. A parser
			// that echoes the input it could not read is how a credential
			// reaches a log, and a line number takes a reader to the same
			// place.
			return nil, nil, fmt.Errorf("%w: front matter line %d is not a key and a value", ErrMalformedMapping, i+1)
		}
		front[strings.TrimSpace(strings.ToLower(key))] = strings.Trim(strings.TrimSpace(value), `"`)
	}
	return nil, nil, fmt.Errorf("%w: the front matter is not closed", ErrMalformedMapping)
}

// tableRows returns the body rows of the first markdown table whose heading row
// is exactly the given columns.
//
// Finding the table by its columns rather than by its position means a document
// can carry as much prose as its author likes, in whatever order, and the
// checker still reads the same two tables.
func tableRows(lines, columns []string) ([][]string, error) {
	for i, line := range lines {
		cells := splitTableRow(line)
		if len(cells) != len(columns) {
			continue
		}
		match := true
		for j, want := range columns {
			if !strings.EqualFold(strings.TrimSpace(cells[j]), want) {
				match = false
				break
			}
		}
		if !match {
			continue
		}

		var rows [][]string
		for _, body := range lines[i+1:] {
			cells := splitTableRow(body)
			if len(cells) == 0 {
				break
			}
			if len(cells) != len(columns) {
				return nil, fmt.Errorf("%w: the row %q has %d cells where the heading has %d",
					ErrMalformedMapping, strings.TrimSpace(body), len(cells), len(columns))
			}
			if isTableRule(cells) {
				continue
			}
			for k := range cells {
				cells[k] = strings.TrimSpace(cells[k])
			}
			rows = append(rows, cells)
		}
		return rows, nil
	}
	return nil, fmt.Errorf("%w: it has no table with the columns %s",
		ErrMalformedMapping, strings.Join(columns, ", "))
}

// splitTableRow splits a markdown table row into its cells, or returns nothing
// when the line is not one.
func splitTableRow(line string) []string {
	trimmed := strings.TrimSpace(line)
	if !strings.HasPrefix(trimmed, "|") || !strings.HasSuffix(trimmed, "|") {
		return nil
	}
	cells := strings.Split(strings.Trim(trimmed, "|"), "|")
	for i := range cells {
		cells[i] = strings.TrimSpace(cells[i])
	}
	return cells
}

// isTableRule reports whether a row is the dashed rule under the heading.
func isTableRule(cells []string) bool {
	for _, cell := range cells {
		if strings.Trim(strings.TrimSpace(cell), "-: ") != "" {
			return false
		}
	}
	return true
}

// frontMatterKeys returns every front-matter key a checker reads.
//
// It is a function rather than a table because the restriction on mutable package state forbids
// package-level state, and it is the single list both the parser and a driver
// author work from, so a key that appears here is one something acts on.
func frontMatterKeys() []string {
	return []string{"driver", "tier", "backend", "backend_versions", "maintainer", "security_plan", "probed"}
}

// parseBool reads the spellings a front matter may use for a yes or a no.
func parseBool(s string) (bool, bool) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "true", "yes":
		return true, true
	case "false", "no":
		return false, true
	default:
		return false, false
	}
}

// parseTier reads a tier from the front matter.
func parseTier(s string) (Tier, bool) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "1", "tier 1", "tier1":
		return Tier1, true
	case "2", "tier 2", "tier2":
		return Tier2, true
	case "community":
		return TierCommunity, true
	default:
		return TierUnstated, false
	}
}

// parseSupportCell reads a row's support cell: one level, or several joined
// by " or ", each qualified in parentheses by the versions it holds for. A
// list without a qualifier on every level is refused, because a reader could
// not tell which level a given backend reaches.
func parseSupportCell(cell string) (iqkvs.SupportLevel, []iqkvs.SupportLevel, bool) {
	parts := strings.Split(cell, " or ")
	if len(parts) == 1 {
		level, ok := parseSupportLevel(cell)
		return level, nil, ok
	}
	levels := make([]iqkvs.SupportLevel, 0, len(parts))
	for _, part := range parts {
		name, qualifier, found := strings.Cut(strings.TrimSpace(part), " (")
		if !found || !strings.HasSuffix(qualifier, ")") || len(qualifier) < 2 {
			return iqkvs.Unsupported, nil, false
		}
		level, ok := parseSupportLevel(name)
		if !ok {
			return iqkvs.Unsupported, nil, false
		}
		levels = append(levels, level)
	}
	return levels[0], levels[1:], true
}

// allows reports whether the row lets the descriptor report level.
func (r MappingRow) allows(level iqkvs.SupportLevel) bool {
	return level == r.Support || slices.Contains(r.Also, level)
}

// parseSupportLevel reads a support level spelled as the core package spells
// it, so that a document and a descriptor cannot differ over wording.
func parseSupportLevel(s string) (iqkvs.SupportLevel, bool) {
	for _, level := range []iqkvs.SupportLevel{
		iqkvs.Unsupported, iqkvs.Unknown, iqkvs.EmulatedWeak, iqkvs.EmulatedStrong, iqkvs.Native,
	} {
		if strings.EqualFold(strings.TrimSpace(s), level.String()) {
			return level, true
		}
	}
	return iqkvs.Unsupported, false
}

// Problems returns everything wrong with the document itself, without a store.
//
// It is the half of the gate that a command-line checker can run over every
// driver in the tree, where there is no running store to compare against. The
// other half, the agreement with the store, is [CheckMapping], and the two are
// one function split rather than two rules, so a document cannot pass one
// reader and fail the other.
func (m Mapping) Problems() []string {
	var problems []string
	if m.Driver == "" {
		problems = append(problems, "the front matter names no driver")
	}
	if m.Tier == TierUnstated {
		problems = append(problems, "the front matter states no maintenance tier")
	}
	if m.Maintainer == "" {
		problems = append(problems, "the document names no maintainer, which item 15 requires")
	}
	if m.BackendVersions == "" {
		problems = append(problems, "the document states no backend version window")
	}
	if m.SecurityPlan == "" {
		problems = append(problems, "the document names no security-update plan, which item 15 requires")
	}
	if len(m.Operations) == 0 {
		problems = append(problems, "the document has no operation rows, so it maps nothing")
	}

	claimed := map[string]bool{}
	for _, row := range m.Operations {
		if _, known := capabilityByName(row.Capability); !known {
			problems = append(problems, "the row for "+row.Capability+" names a capability this library does not have")
			continue
		}
		if claimed[row.Capability] {
			problems = append(problems, row.Capability+" has more than one row, so the document gives two answers for one capability")
		}
		claimed[row.Capability] = true
		if row.Native == "" {
			problems = append(problems, "the row for "+row.Capability+" names no native command, which is the whole point of the row")
		}
		if row.Operation == "" {
			problems = append(problems, "the row for "+row.Capability+" names no portable operation")
		}
		if !descriptorFieldExists(row.Descriptor) {
			problems = append(problems, "the row for "+row.Capability+" names the descriptor field "+
				strconv.Quote(row.Descriptor)+", which the descriptor does not have")
		}
	}

	for _, refusal := range m.Refusals {
		if _, known := capabilityByName(refusal.Capability); !known {
			problems = append(problems, "the refusal of "+refusal.Capability+" names a capability this library does not have")
			continue
		}
		if claimed[refusal.Capability] {
			problems = append(problems, refusal.Capability+" is both claimed and refused by the same document")
		}
		if strings.TrimSpace(refusal.Why) == "" {
			problems = append(problems, "the refusal of "+refusal.Capability+" gives no reason, and the reason is what a caller needs")
		}
	}
	return problems
}

// SecurityPlanPath resolves the security-update plan against the document, so
// that a checker and a test look for the same file.
func SecurityPlanPath(document string, m Mapping) string {
	return filepath.Join(filepath.Dir(document), filepath.FromSlash(m.SecurityPlan))
}

// Disagreements returns everything on which the document and a running store
// differ.
//
// It is a function of a document and a descriptor rather than a body of
// assertions inside [CheckMapping] so that its failure paths can be driven by a
// test: a gate is worth exactly what its ability to fail is worth, and the only
// way to know a comparison still fires is to hand it a document that should
// make it fire. The document argument is the path the document was read from,
// because the security-update plan is resolved against it.
func (m Mapping) Disagreements(document string, d iqkvs.Descriptor) []string {
	var out []string
	if m.Driver != d.Driver {
		out = append(out, fmt.Sprintf("the document is about driver %q and the store says it is %q", m.Driver, d.Driver))
	}
	if m.SecurityPlan != "" {
		if _, err := os.Stat(SecurityPlanPath(document, m)); err != nil {
			out = append(out, "the security-update plan the document names is not there: "+err.Error())
		}
	}
	if m.Probed != nil && *m.Probed != d.Probed {
		out = append(out, fmt.Sprintf("the document says the descriptor is probed=%v and the store reports probed=%v",
			*m.Probed, d.Probed))
	}

	claimed := map[string]bool{}
	for _, row := range m.Operations {
		capability, known := capabilityByName(row.Capability)
		if !known {
			// Problems has already reported it, and one complaint per defect
			// is what makes a failure readable.
			continue
		}
		claimed[row.Capability] = true

		if !d.Capabilities.Has(capability) {
			out = append(out, "the document gives "+row.Capability+" a row and the store does not advertise it")
			continue
		}
		if level := d.SupportFor(capability); !row.allows(level) {
			out = append(out, fmt.Sprintf("the document says %s is %v and the store reports it as %v",
				row.Capability, append([]iqkvs.SupportLevel{row.Support}, row.Also...), level))
		}
	}

	for _, e := range capabilityNames() {
		if d.Capabilities.Has(e.capability) && !claimed[e.name] {
			out = append(out, "the store advertises "+e.name+" and the document has no row for it")
		}
	}

	for _, refusal := range m.Refusals {
		capability, known := capabilityByName(refusal.Capability)
		if !known {
			continue
		}
		if d.Capabilities.Has(capability) {
			out = append(out, "the document refuses "+refusal.Capability+" and the store advertises it")
		}
	}
	return out
}

// CheckMapping holds a driver's conformance mapping document to the store that
// is running.
//
// Everything here compares the document with the descriptor rather than reading
// the prose, because prose is what a driver writes once and a descriptor is
// what it produces every time. A document that agrees with the store is worth
// reading; one that is merely well written is worth nothing.
func CheckMapping(t *testing.T, store iqkvs.Store, path string) Mapping {
	t.Helper()

	//nolint:gosec // the path is the one the driver's own test passed in
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the conformance mapping document: %v", err)
	}
	m, err := ParseMapping(data)
	if err != nil {
		t.Fatalf("%v", err)
	}

	for _, problem := range m.Problems() {
		t.Error(problem)
	}
	for _, problem := range m.Disagreements(path, iqkvs.Inspect(store)) {
		t.Error(problem)
	}
	return m
}
