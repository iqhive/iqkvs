package main

import (
	"strings"
	"unicode"
)

// cell is one generated square of the matrix, in the shape the comparison with
// the conformance criteria needs rather than only as the text a reader sees.
//
// The parts are carried rather than parsed back out of the text, because a
// comparison that had to read "✓ 1 ms, native-coarse" again would be a second
// implementation of what the row already knows, and the two would drift. What
// a row puts here is exactly what it means to be held to: a row that states a
// word it does not want compared with the design's prose does not put
// the word here, and says so where it is built.
type cell struct {
	// Text is what the table prints.
	Text string
	// Present says, for each operation the cell names, whether the store
	// performs it. the conformance criteria's cells name the same operations in the same
	// order, which is what makes the two comparable at all.
	Present []bool
	// Figure is the one value in the cell that is not a word about the store,
	// such as a resolution or a tier, in the form a person writes it.
	Figure string
	// Words are the descriptive terms the cell states, each of which must
	// appear in the conformance criteria's target for the two to agree.
	Words []string
}

// matrixRow is one line of the capability matrix.
//
// Label is what the README calls it and ConformanceCriteria is what the design
// calls it. They are two fields, and the same text today, so that the test
// lining the two tables up can report a row with no counterpart rather than
// silently matching nothing.
type matrixRow struct {
	Label               string
	ConformanceCriteria string
	Cell                func(c column) cell
}

// matrixRows is the matrix, row by row, in the order the conformance criteria sets.
//
// It is a function rather than a package-level table for the reason the rest
// of this repository gives: a table another file can append to is state, and a
// generated document assembled from mutable state is a document whose contents
// depend on what ran first.
func matrixRows() []matrixRow {
	return []matrixRow{
		{
			Label: "TTL (resolution)", ConformanceCriteria: "TTL (resolution)",
			// The resolution and the model are both compared, because between
			// them they are the row: a store that accepts an expiry and rounds
			// it to the next minute, and one that honours it to the
			// millisecond, are not the same store to a caller with a cache.
			Cell: func(c column) cell {
				if !c.Doc.Has("ttl") {
					return missing()
				}
				figure := spaced(c.Doc.TTL.Resolution)
				return cell{
					Text:    mark(c.Doc.Level("ttl")) + " " + figure + ", " + c.Doc.Expiration,
					Present: []bool{true},
					Figure:  figure,
					Words:   []string{c.Doc.Expiration},
				}
			},
		},
		{
			Label: "Exists / Batch / AtomicBatch", ConformanceCriteria: "Exists / Batch / AtomicBatch",
			Cell: func(c column) cell {
				return levels(c.Doc, "exists", "batch", "atomic_batch")
			},
		},
		{
			Label: "Create/Replace / CAS / Version", ConformanceCriteria: "Create/Replace / CAS / Version",
			Cell: func(c column) cell {
				return levels(c.Doc, "conditional", "value_cas", "version")
			},
		},
		{
			Label: "Counter (encoding)", ConformanceCriteria: "Counter (encoding)",
			Cell: func(c column) cell {
				if !c.Doc.Has("counter") {
					return missing()
				}
				return cell{
					Text:    mark(c.Doc.Level("counter")) + " " + c.Doc.CounterEncoding,
					Present: []bool{true},
					Words:   []string{c.Doc.CounterEncoding},
				}
			},
		},
		{
			Label: "Swap", ConformanceCriteria: "Swap",
			Cell: func(c column) cell { return levels(c.Doc, "swap") },
		},
		{
			Label: "View / Append / GetString", ConformanceCriteria: "View / Append / GetString",
			// Two of the three are optional interfaces rather than
			// capabilities, so this row is the one place the matrix reads
			// something other than the descriptor. It reads it from the same
			// store all the same.
			Cell: func(c column) cell {
				present := []bool{c.Doc.Has("view"), c.Optional.Append, c.Optional.GetString}
				return cell{Text: marks(present), Present: present}
			},
		},
		{
			Label: "Scan (ordered / snapshot)", ConformanceCriteria: "Scan (ordered / snapshot)",
			// The two qualifiers sit inside the one operation's brackets, as
			// they do in the conformance criteria, so the row names one operation and not
			// three.
			Cell: func(c column) cell {
				if !c.Doc.Has("scan") {
					return missing()
				}
				return cell{
					Text: mark(c.Doc.Level("scan")) +
						" (ordered " + tick(c.Doc.Scan.Ordered) + ", snapshot " + tick(c.Doc.Scan.Snapshot) + ")",
					Present: []bool{true},
				}
			},
		},
		{
			Label: "Watch tier (Prev)", ConformanceCriteria: "Watch tier (Prev)",
			Cell: func(c column) cell {
				if c.Doc.Watch.Tier == "unsupported" {
					return missing()
				}
				return cell{
					Text:    c.Doc.Watch.Tier + " (" + tick(c.Doc.Watch.PrevBearing) + ")",
					Present: []bool{true},
					Words:   []string{c.Doc.Watch.Tier},
				}
			},
		},
		{
			Label: "Snapshot / Image", ConformanceCriteria: "Snapshot / Image",
			Cell: func(c column) cell {
				return levels(c.Doc, "snapshot", "image")
			},
		},
		{
			Label: "Txn", ConformanceCriteria: "Txn",
			Cell: func(c column) cell {
				if !c.Doc.Has("txn") {
					return missing()
				}
				return cell{
					Text:    mark(c.Doc.Level("txn")) + " " + c.Doc.TxnIsolation,
					Present: []bool{true},
					Words:   []string{c.Doc.TxnIsolation},
				}
			},
		},
		{
			Label: "Len / Bytes / Clear / Flush", ConformanceCriteria: "Len / Bytes / Clear / Flush",
			// A store that reports a number and a store that reports the
			// number are not the same store, and the descriptor keeps them
			// apart with a second capability, so the estimate is marked. The
			// word is not compared: the conformance criteria writes the qualification into
			// prose that differs per column.
			Cell: func(c column) cell {
				present := []bool{c.Doc.Has("len"), c.Doc.Has("bytes"), c.Doc.Has("clear"), c.Doc.Has("flush")}
				text := parts(
					counted(c.Doc, "len", "exact_len"),
					counted(c.Doc, "bytes", "exact_bytes"),
					mark(c.Doc.Level("clear")),
					mark(c.Doc.Level("flush")))
				return cell{Text: text, Present: present}
			},
		},
		{
			Label: "Retention / Durability", ConformanceCriteria: "Retention / Durability",
			Cell: func(c column) cell {
				return cell{
					Text:    parts(c.Doc.Retention, c.Doc.Durability),
					Present: []bool{true, true},
					Words:   []string{c.Doc.Retention, c.Doc.Durability},
				}
			},
		},
		{
			Label: "Consistency", ConformanceCriteria: "Consistency",
			Cell: func(c column) cell {
				return cell{
					Text:    c.Doc.Consistency,
					Present: []bool{true},
					Words:   []string{c.Doc.Consistency},
				}
			},
		},
		{
			Label: "Tier", ConformanceCriteria: "Tier",
			// The one row that is not a descriptor field. A tier is a
			// maintenance obligation rather than a capability, so it is read
			// from the compatibility manifest, which is the committed place
			// that decides it.
			Cell: func(c column) cell {
				return cell{Text: c.Module, Present: []bool{true}, Figure: c.Module}
			},
		},
	}
}

// absent is what a cell says when the store does not perform the operation. It
// is the en dash the conformance criteria uses, so that the two tables read alike.
const absent = "–"

// missing is a cell for a store that does not perform the row's operation at
// all.
func missing() cell { return cell{Text: absent, Present: []bool{false}} }

// levels renders one cell per named capability, at the level the descriptor
// gives it.
func levels(d descriptorDoc, names ...string) cell {
	out := cell{}
	texts := make([]string, 0, len(names))
	for _, n := range names {
		out.Present = append(out.Present, d.Has(n))
		texts = append(texts, mark(d.Level(n)))
	}
	out.Text = parts(texts...)
	return out
}

// mark renders a support level.
//
// The level is kept rather than reduced to a tick, because the difference
// between an operation the backend performs and one this library composes from
// several is what a caller reads the table for. An unknown is printed as a
// question rather than as a tick: section 4 makes it the answer of a field
// nobody could verify, and a strict requirement refuses it.
func mark(level string) string {
	switch level {
	case "native":
		return "✓"
	case "emulated-strong":
		return "✓ strong"
	case "emulated-weak":
		return "✓ weak"
	case "unknown":
		return "?"
	default:
		return absent
	}
}

// marks renders a row of plain yes-or-no facts.
func marks(present []bool) string {
	out := make([]string, 0, len(present))
	for _, p := range present {
		out = append(out, tick(p))
	}
	return parts(out...)
}

// tick renders a plain yes or no, for the facts that have no level.
func tick(yes bool) string {
	if yes {
		return "✓"
	}
	return absent
}

// counted renders a count that may be an estimate.
func counted(d descriptorDoc, present, exact string) string {
	out := mark(d.Level(present))
	if d.Has(present) && !d.Has(exact) {
		out += " approx"
	}
	return out
}

// parts joins the sub-cells of a row that names several operations.
func parts(cells ...string) string { return strings.Join(cells, " / ") }

// spaced puts a space between a figure and its unit, so that a duration
// written by a machine reads as a person would write it.
func spaced(d string) string {
	for i, r := range d {
		if i > 0 && unicode.IsLetter(r) && unicode.IsDigit(rune(d[i-1])) {
			return d[:i] + " " + d[i:]
		}
	}
	return d
}

// agrees reports whether a generated cell and the conformance criteria's target say the same
// thing about the store.
//
// Three things are compared and the rest of the prose is not.
//
// Which operations the store performs is compared on every row, because that is
// what both tables are for. A target that names one thing where the row names
// several is read as saying it of all of them: the conformance criteria writes "✓" in the
// create-replace row for the memory engines and means all three of the
// operations the row names, and reading that as one operation would report a
// divergence on the punctuation of the design.
//
// The figure and the descriptive words are compared where the row put them in
// the cell, which is where the row said it meant to be held to them, and only
// where the conformance criteria says something of that kind at all. A target of "✓ 1 s" has
// no view on how the expiry is enforced, and a cell that states one is not
// disagreeing with it. A word matches on any of its hyphen-separated parts,
// because the descriptor's vocabulary is finer than the design's: the
// target writes "decimal" where a descriptor says "decimal-ascii" and "coarse"
// where it says "native-coarse".
//
// Everything the conformance criteria says beyond those three is read by a person, and every
// difference this leaves is written down in matrix_test.go with its reason.
func agrees(got cell, target string) bool {
	want := presence(target)
	if len(want) == 1 && len(got.Present) > 1 {
		for len(want) < len(got.Present) {
			want = append(want, want[0])
		}
	}
	if len(want) > 1 && len(got.Present) == 1 {
		// The other way round: a row that states one value against a target
		// that lists the cases it can take. the conformance criteria's consistency cell for
		// Redis names what a single server gives and what a replica gives, and
		// a descriptor states the one this store has. They agree when the
		// store performs the operation at all and its word is among the cases,
		// which the word comparison below decides.
		want = []bool{want[0]}
	}
	if len(got.Present) != len(want) {
		return false
	}
	for i := range got.Present {
		if got.Present[i] != want[i] {
			return false
		}
	}

	flat := normalise(target)
	if got.Figure != "" && statesAFigure(target) && !strings.Contains(flat, normalise(got.Figure)) {
		return false
	}
	if !statesAWord(target) {
		return true
	}
	for _, w := range got.Words {
		if !mentions(flat, w) {
			return false
		}
	}
	return true
}

// mentions reports whether a target names a descriptor's word, in any of the
// parts that word is built from.
//
// A part of fewer than three letters is not looked for. "no-eviction" would
// otherwise be found in every cell with the word "node" in it, and a match that
// loose would report agreement where there is none, which is the direction a
// check must never fail in.
func mentions(flat, word string) bool {
	for part := range strings.SplitSeq(normalise(word), "-") {
		if len(part) >= 3 && strings.Contains(flat, part) {
			return true
		}
	}
	return false
}

// statesAFigure reports whether one of the conformance criteria's cells carries a number.
// A target that carries none has no view on a resolution, so a cell that
// states one is not contradicting it.
func statesAFigure(target string) bool {
	return strings.IndexFunc(target, unicode.IsDigit) >= 0
}

// statesAWord reports whether one of the conformance criteria's cells says anything beyond
// which operations are present.
//
// A cell of ticks and dashes states no view on how an operation is performed,
// so there is nothing for a descriptor's word to disagree with. Units are not
// words for this purpose: "✓ 1 s" is a figure with its unit and no more.
func statesAWord(target string) bool {
	for f := range strings.FieldsSeq(normalise(target)) {
		f = strings.Trim(f, "(),;/✓?-–—")
		if len(f) < 2 || isUnit(f) {
			continue
		}
		if strings.IndexFunc(f, unicode.IsLetter) >= 0 {
			return true
		}
	}
	return false
}

// isUnit reports whether a token is the unit of a figure rather than a word
// about the store.
func isUnit(token string) bool {
	switch token {
	case "s", "ms", "ns", "us", "µs", "b", "kib", "mib", "gib", "kb", "mb", "gb":
		return true
	default:
		return false
	}
}

// presence reports, for each part of one of the conformance criteria's cells, whether the
// store it describes performs that part.
func presence(cell string) []bool {
	parts := segments(cell)
	out := make([]bool, 0, len(parts))
	for _, s := range parts {
		out = append(out, !isAbsent(s))
	}
	return out
}

// segments splits a cell on the slashes that separate the operations it names,
// leaving alone the ones inside a parenthesis, which qualify an operation
// rather than naming another.
func segments(cell string) []string {
	var out []string
	depth, start := 0, 0
	for i, r := range cell {
		switch r {
		case '(':
			depth++
		case ')':
			depth--
		case '/':
			if depth == 0 {
				out = append(out, strings.TrimSpace(cell[start:i]))
				start = i + 1
			}
		}
	}
	return append(out, strings.TrimSpace(cell[start:]))
}

// isAbsent reports whether a part of a cell names no operation.
func isAbsent(segment string) bool {
	switch strings.ToLower(strings.TrimSpace(segment)) {
	case "", "-", "–", "—", "n/a":
		return true
	default:
		return false
	}
}

// normalise makes two pieces of prose comparable: the design writes
// non-breaking hyphens and narrow spaces that a generated table does not.
func normalise(s string) string {
	replacer := strings.NewReplacer(
		"‑", "-", "‐", "-", "–", "-", "—", "-",
		" ", " ", " ", " ", " ", " ",
	)
	return strings.ToLower(strings.Join(strings.Fields(replacer.Replace(s)), " "))
}
