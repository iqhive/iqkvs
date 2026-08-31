package lincheck

import (
	"sort"
	"strconv"
	"strings"
)

// Report renders a matrix as text.
//
// It exists because the matrix is a result rather than a test fixture. A run
// that only failed or did not is a run whose refusals are invisible, and the
// refusals are half of what this apparatus produces: a reader has to be able to
// see that an engine was not checked for a consistent range, and why, without
// running anything. Every cell therefore appears, with its reason, including
// the ones nothing was searched in.
func Report(cells []Cell) string {
	rows := make([][]string, 0, len(cells)+1)
	rows = append(rows, []string{"engine", "role", "shards", "property", "outcome", "ops", "why"})
	for _, c := range cells {
		rows = append(rows, []string{
			c.Subject.Engine.String(),
			c.Subject.Role.String(),
			strconv.Itoa(c.Subject.Shards),
			c.Property.String(),
			c.Outcome.String(),
			strconv.Itoa(c.Ops),
			reasonOf(c),
		})
	}

	widths := make([]int, len(rows[0]))
	for _, r := range rows {
		for i, f := range r {
			// The last column is prose and is left ragged, because padding it
			// would put the width of the longest explanation into every line.
			if i < len(widths)-1 {
				widths[i] = max(widths[i], len(f))
			}
		}
	}

	var b strings.Builder
	for _, r := range rows {
		for i, f := range r {
			if i > 0 {
				b.WriteString("  ")
			}
			b.WriteString(f)
			if i < len(widths)-1 {
				b.WriteString(strings.Repeat(" ", widths[i]-len(f)))
			}
		}
		b.WriteString("\n")
	}
	b.WriteString(Summary(cells))
	return b.String()
}

// reasonOf is the sentence a row carries.
//
// A cell that was not checked carries the refusal and what was checked instead,
// because those two are the result. A cell that was checked carries what the
// check actually looked at, because "held" on its own is a claim the next
// reader has no way to audit.
func reasonOf(c Cell) string {
	if c.Outcome != NotPromised {
		return c.Detail
	}
	reason := "not promised: " + c.Claim.Because
	if c.Claim.Instead != "" {
		reason += "; checked instead: " + c.Claim.Instead
	}
	return reason
}

// Summary counts the outcomes, so that a long report has a line a reader can
// start from.
func Summary(cells []Cell) string {
	counts := map[string]int{}
	for _, c := range cells {
		counts[c.Outcome.String()]++
	}
	names := make([]string, 0, len(counts))
	for name := range counts {
		names = append(names, name)
	}
	sort.Strings(names)

	parts := make([]string, 0, len(names))
	for _, name := range names {
		parts = append(parts, name+"="+strconv.Itoa(counts[name]))
	}
	return strconv.Itoa(len(cells)) + " cells: " + strings.Join(parts, " ") + "\n"
}

// Violations returns the cells that found an ordering nothing can explain.
func Violations(cells []Cell) []Cell {
	var out []Cell
	for _, c := range cells {
		if c.Outcome == Violated {
			out = append(out, c)
		}
	}
	return out
}
