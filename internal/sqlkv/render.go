package sqlkv

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/iqhive/iqkvs"
)

// QuoteStyle is how an engine quotes an identifier.
type QuoteStyle uint8

// The quote styles.
const (
	// QuoteDouble writes "name", as PostgreSQL and SQLite do.
	QuoteDouble QuoteStyle = iota + 1
	// QuoteBacktick writes `name`, as MySQL and MariaDB do. Under it a
	// double quote delimits a string literal, unless the session sets
	// ANSI_QUOTES, which the MySQL driver never depends on.
	QuoteBacktick
)

// Dialect is what the renderer needs to know of an engine: how it writes a
// placeholder and an identifier, how many placeholders one statement may
// carry, and the row counts a row-group statement is rendered at.
type Dialect struct {
	// Bind is the placeholder style.
	Bind BindStyle
	// Quote is the identifier style.
	Quote QuoteStyle
	// MaxParams is the most placeholders one statement may carry; 0 means
	// the renderer's own bound of 65,535, which is also MySQL's.
	MaxParams int
	// RowBuckets are the row counts a row-group statement is rendered at,
	// ascending and distinct. Empty means the engine has no row-group
	// statements.
	RowBuckets []int
}

// maxPlaceholders bounds the placeholders of one rendering, so that a
// placeholder's index fits a uint16. It is MySQL's protocol limit and
// PostgreSQL's too.
const maxPlaceholders = 65535

// Rendered is one statement ready to run: its catalogue entry, the text the
// engine receives and where each parameter's placeholders are.
//
// A parameter may occupy several placeholders. Under the numbered styles a
// parameter written twice is one placeholder, numbered by its first
// appearance; under [BindQuestionPositional] every appearance is a
// placeholder of its own, numbered by its position in the text, and an
// executor fills each one. A row-group statement is rendered once per row
// count the dialect names, and a parameter inside the group has placeholders
// of its own in every row.
type Rendered struct {
	CatalogEntry
	// Text is the statement with identifiers quoted and parameters replaced
	// by the engine's placeholders.
	Text string

	// nparams is how many placeholders the text carries: the length of
	// the argument list an executor binds.
	nparams int
	// rows is how many rows of the row group this rendering has, 0 for a
	// statement without one.
	rows int
	// pos is each parameter's first placeholder outside a row group, 0
	// when it has none there.
	pos [paramCount]uint16
	// all is each parameter's every placeholder, outside the group and in
	// every row, as a span of allIdx.
	all    [paramCount]span
	allIdx []uint16
	// perRow is each parameter's placeholders in each row of the group, as
	// spans of rowIdx at perRow[row*paramCount+param].
	perRow []span
	rowIdx []uint16
}

// span is a run of a placeholder list.
type span struct{ lo, hi uint32 }

// Pos returns a parameter's placeholder outside a row group: under the
// numbered styles its number, under [BindQuestionPositional] its first
// appearance. It returns 0 when the statement does not use the parameter
// outside a row group. An executor binds through [Rendered.Occurrences] and
// [Rendered.Positions], which give every placeholder; Pos is for a test or a
// tool that reads one argument back.
func (r *Rendered) Pos(p Param) int {
	if r == nil || p == 0 || p >= paramCount {
		return 0
	}
	return int(r.pos[p])
}

// Occurrences returns every placeholder a parameter occupies, 1-based and in
// ascending order: outside the row group and in each of its rows. Binding a
// parameter fills them all. It allocates nothing; the slice is the
// statement's own and is not to be changed.
func (r *Rendered) Occurrences(p Param) []uint16 {
	if r == nil || p == 0 || p >= paramCount {
		return nil
	}
	s := r.all[p]
	return r.allIdx[s.lo:s.hi:s.hi]
}

// Positions returns the 1-based placeholders a parameter occupies in one row
// of the statement's row group. For a statement without a row group, row 0
// is the whole statement and is [Rendered.Occurrences]. A row past the
// rendering's rows, or a parameter the row does not use, has none. It
// allocates nothing.
func (r *Rendered) Positions(p Param, row int) []uint16 {
	if r == nil || p == 0 || p >= paramCount || row < 0 {
		return nil
	}
	if r.rows == 0 {
		if row != 0 {
			return nil
		}
		return r.Occurrences(p)
	}
	if row >= r.rows {
		return nil
	}
	s := r.perRow[row*int(paramCount)+int(p)]
	return r.rowIdx[s.lo:s.hi:s.hi]
}

// NumParams returns how many placeholders the text carries: the length of
// the argument list an executor binds.
func (r *Rendered) NumParams() int {
	if r == nil {
		return 0
	}
	return r.nparams
}

// GroupRows returns how many rows of its row group this rendering has, or 0
// for a statement without a row group. (It is not called Rows: the catalogue
// entry's Rows field, promoted into Rendered, says whether the statement
// returns rows.)
func (r *Rendered) GroupRows() int {
	if r == nil {
		return 0
	}
	return r.rows
}

// Table is an engine's statements, rendered, indexed by identifier.
type Table struct {
	// byID holds each statement's rendering, the smallest for a row-group
	// statement.
	byID []*Rendered
	// buckets holds a row-group statement's renderings, one per row count,
	// ascending.
	buckets [][]*Rendered
}

// Lookup returns a statement, or nil when the engine supplies no text for it,
// which withdraws whatever operation needs it. For a row-group statement it
// returns the rendering with the fewest rows; [Table.LookupRows] chooses.
func (t Table) Lookup(id StmtID) *Rendered {
	if int(id) >= len(t.byID) {
		return nil
	}
	return t.byID[id]
}

// LookupRows returns a row-group statement's rendering with exactly rows
// rows, or nil when the statement has no row group, the engine supplies no
// text for it, or rows is not one of the dialect's row buckets.
func (t Table) LookupRows(id StmtID, rows int) *Rendered {
	if int(id) >= len(t.buckets) {
		return nil
	}
	for _, r := range t.buckets[id] {
		if r.rows == rows {
			return r
		}
	}
	return nil
}

// Buckets returns every rendering of a row-group statement, by ascending row
// count, for a plan check or an audit that must see each. It is nil for a
// statement without a row group.
func (t Table) Buckets(id StmtID) []*Rendered {
	if int(id) >= len(t.buckets) {
		return nil
	}
	return t.buckets[id]
}

// All returns every rendered statement in identifier order, for golden
// files, plan checks and the audit: one rendering per statement, the
// smallest for a row-group statement.
func (t Table) All() []*Rendered {
	var out []*Rendered
	for _, r := range t.byID {
		if r != nil {
			out = append(out, r)
		}
	}
	return out
}

// validate refuses a dialect the renderer cannot render with.
func (d Dialect) validate() error {
	switch {
	case d.Bind != BindDollar && d.Bind != BindQuestion && d.Bind != BindQuestionPositional:
		return fmt.Errorf("%w: sqlkv: no bind style to render with", iqkvs.ErrInvalidArgument)
	case d.Quote != QuoteDouble && d.Quote != QuoteBacktick:
		return fmt.Errorf("%w: sqlkv: no quote style to render with", iqkvs.ErrInvalidArgument)
	case d.MaxParams < 0 || d.MaxParams > maxPlaceholders:
		return fmt.Errorf("%w: sqlkv: MaxParams %d is outside 0 to %d", iqkvs.ErrInvalidArgument, d.MaxParams, maxPlaceholders)
	}
	for i, n := range d.RowBuckets {
		if n < 1 || n > maxPlaceholders || (i > 0 && n <= d.RowBuckets[i-1]) {
			return fmt.Errorf("%w: sqlkv: the row buckets %v are not ascending, distinct and positive",
				iqkvs.ErrInvalidArgument, d.RowBuckets)
		}
	}
	return nil
}

// maxParams is the placeholder bound the dialect sets.
func (d Dialect) maxParams() int {
	if d.MaxParams == 0 {
		return maxPlaceholders
	}
	return d.MaxParams
}

// Render turns an engine's slot SQL into the statements a store runs.
//
// It refuses, naming the statement: text for an identifier the catalogue
// does not have, two texts for one identifier, empty text, and anything the
// text scanner refuses. The scanner reads quoted literals and quoted
// identifiers as such, so what is inside them is left alone, and refuses
// outside them what has no business in a constant statement: a comment (--,
// /*, */ or MySQL's #), a statement separator, a dollar sign (dollar quoting
// and positional placeholders), a question mark, a backslash, a NUL byte, an
// unknown slot or parameter, a bare @ and a stray brace; a backtick anywhere,
// because identifiers come only from the slots; under backtick quoting a
// double-quoted run, which MySQL reads as a string; and inside a literal a
// backslash or a NUL, an E'...' or U&'...' escape string, and a quote left
// open. A row group, {rows}...{/rows}, is refused in a statement whose
// catalogue entry declares none, missing from one that declares one, empty,
// nested or doubled, and in a dialect with no row buckets; and a rendering
// with more placeholders than the dialect allows is refused.
// A refusal is a defect in the engine's text, so it surfaces at construction
// and never at a call.
func Render(d Dialect, names Names, sql []Statement) (Table, error) {
	return renderCatalog(d, names, sql, Catalog())
}

// renderCatalog is Render against a given catalogue, so that a test can
// render a row-group entry before any group has declared one.
func renderCatalog(d Dialect, names Names, sql []Statement, catalog []CatalogEntry) (Table, error) {
	if err := d.validate(); err != nil {
		return Table{}, err
	}
	if err := names.ValidateFor(d.Quote); err != nil {
		return Table{}, err
	}

	entries := make([]*CatalogEntry, maxStmtID+1)
	for i := range catalog {
		e := &catalog[i]
		if int(e.ID) > maxStmtID {
			return Table{}, fmt.Errorf("%w: sqlkv: the catalogue names identifier %d, past %d",
				iqkvs.ErrInvalidArgument, e.ID, maxStmtID)
		}
		if entries[e.ID] != nil {
			return Table{}, fmt.Errorf("%w: sqlkv: the catalogue names identifier %d twice",
				iqkvs.ErrInvalidArgument, e.ID)
		}
		entries[e.ID] = e
	}

	sl := slotTexts(d.Quote, names)
	t := Table{byID: make([]*Rendered, maxStmtID+1), buckets: make([][]*Rendered, maxStmtID+1)}
	for _, s := range sql {
		if int(s.ID) >= len(entries) || entries[s.ID] == nil {
			return Table{}, fmt.Errorf("%w: sqlkv: text supplied for statement %d, which the catalogue does not have",
				iqkvs.ErrInvalidArgument, s.ID)
		}
		entry := entries[s.ID]
		if t.byID[s.ID] != nil {
			return Table{}, fmt.Errorf("%w: sqlkv: statement %q has two texts", iqkvs.ErrInvalidArgument, entry.Name)
		}
		renderings, err := renderStatement(d, sl, *entry, s.SQL)
		if err != nil {
			return Table{}, fmt.Errorf("%w: sqlkv: statement %q: %w", iqkvs.ErrInvalidArgument, entry.Name, err)
		}
		t.byID[s.ID] = renderings[0]
		if entry.RowGroup {
			t.buckets[s.ID] = renderings
		}
	}
	return t, nil
}

// slots are the quoted identifiers the slot names render to, and the session
// variable {lapsed} renders to where the dialect has one.
type slots struct {
	table, meta, expIndex string
	lapsed                string
}

// slotTexts quotes the names. Names.ValidateFor has already confined them to
// ASCII letters, digits and underscores, so quoting cannot be escaped from;
// it is there so that the engine keeps the case the caller wrote. Under
// backticks the schema is MySQL's database, which may hold any character
// MySQL allows in one but a backtick and a control character, so the
// backticks around it cannot be escaped from either; and the expiry index is
// named bare, because MySQL's index names belong to their table.
//
// {lapsed} is a user variable, and only MySQL's dialect has one an
// expression can assign. A statement that judges a row in several
// assignments of one ON DUPLICATE KEY UPDATE assigns its judgement to it in
// the first and reads it in the rest, which MySQL and MariaDB evaluate left to
// right for each row, so that the row is judged by one reading of the clock.
// The name is the driver's own, and a statement assigns it before it reads it.
func slotTexts(q QuoteStyle, n Names) slots {
	open, closing := `"`, `"`
	if q == QuoteBacktick {
		open, closing = "`", "`"
	}
	ident := func(name string) string { return open + name + closing }
	qualified := func(name string) string {
		if n.Schema == "" {
			return ident(name)
		}
		return ident(n.Schema) + "." + ident(name)
	}
	sl := slots{
		table:    qualified(n.Table),
		meta:     qualified(n.Table + "_meta"),
		expIndex: qualified(n.Table + "_exp"),
	}
	if q == QuoteBacktick {
		sl.expIndex = ident(n.Table + "_exp")
		sl.lapsed = "@iqkvs_lapsed"
	}
	return sl
}

// piece is one piece of a scanned statement: text, or a parameter.
type piece struct {
	text  string
	param Param
}

// scanned is a statement's text cut into pieces: those before the row
// group, the group's own and those after it. A statement without a group
// has every piece in before.
type scanned struct {
	before, group, after []piece
	hasGroup             bool
}

// renderStatement scans a statement once and renders it: once, or once per
// row bucket for a row-group statement.
func renderStatement(d Dialect, sl slots, entry CatalogEntry, src string) ([]*Rendered, error) {
	if strings.TrimSpace(src) == "" {
		return nil, errors.New("it has no text")
	}
	sc, err := scan(d.Quote, sl, src)
	if err != nil {
		return nil, err
	}
	switch {
	case sc.hasGroup && !entry.RowGroup:
		return nil, errors.New("it has a row group and its catalogue entry declares none")
	case !sc.hasGroup && entry.RowGroup:
		return nil, errors.New("its catalogue entry declares a row group and the text has none")
	case sc.hasGroup && len(d.RowBuckets) == 0:
		return nil, errors.New("it has a row group and the engine names no row buckets to render it at")
	}
	if !sc.hasGroup {
		r, err := emit(d, entry, sc, 0)
		if err != nil {
			return nil, err
		}
		return []*Rendered{r}, nil
	}
	out := make([]*Rendered, 0, len(d.RowBuckets))
	for _, rows := range d.RowBuckets {
		r, err := emit(d, entry, sc, rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}

// scan is the text scanner. It cuts the slot SQL into pieces, substituting
// the slots and refusing what a constant statement never holds.
func scan(q QuoteStyle, sl slots, src string) (scanned, error) {
	var sc scanned
	if i := strings.IndexByte(src, '`'); i >= 0 {
		return sc, fmt.Errorf("a backtick at byte %d; identifiers come only from the slots", i)
	}
	cur := &sc.before
	var text strings.Builder
	flush := func() {
		if text.Len() > 0 {
			*cur = append(*cur, piece{text: text.String()})
			text.Reset()
		}
	}
	groupOpen, groupDone, groupAt := false, false, 0
	for i := 0; i < len(src); {
		c := src[i]
		var next byte
		if i+1 < len(src) {
			next = src[i+1]
		}
		switch {
		case c == '\'':
			if err := refuseStringPrefix(src, i); err != nil {
				return sc, err
			}
			end, err := quoted(src, i, '\'', "literal")
			if err != nil {
				return sc, err
			}
			text.WriteString(src[i:end])
			i = end
		case c == '"':
			if q == QuoteBacktick {
				return sc, fmt.Errorf("a double quote at byte %d; under backtick quoting it opens a string literal", i)
			}
			end, err := quoted(src, i, '"', "quoted identifier")
			if err != nil {
				return sc, err
			}
			text.WriteString(src[i:end])
			i = end
		case c == '-' && next == '-', c == '/' && next == '*', c == '*' && next == '/':
			return sc, fmt.Errorf("a comment marker %q at byte %d; constant statements carry no comments", src[i:i+2], i)
		case c == '#':
			return sc, fmt.Errorf("a hash sign at byte %d; MySQL reads it as a comment, and constant statements carry none", i)
		case c == ';':
			return sc, fmt.Errorf("a statement separator at byte %d; a statement is one statement", i)
		case c == '$':
			return sc, fmt.Errorf("a dollar sign at byte %d; dollar quoting and positional placeholders are refused, write @name", i)
		case c == '?':
			return sc, fmt.Errorf("a question mark at byte %d; positional placeholders are refused, write @name", i)
		case c == '\\':
			return sc, fmt.Errorf("a backslash at byte %d", i)
		case c == 0:
			return sc, fmt.Errorf("a NUL byte at byte %d", i)
		case c == '}':
			return sc, fmt.Errorf("a closing brace at byte %d that opens no slot", i)
		case c == '{':
			end := strings.IndexByte(src[i:], '}')
			if end < 0 {
				return sc, fmt.Errorf("a slot opened at byte %d is never closed", i)
			}
			name := src[i+1 : i+end]
			switch name {
			case "t":
				text.WriteString(sl.table)
			case "meta":
				text.WriteString(sl.meta)
			case "exp_index":
				text.WriteString(sl.expIndex)
			case "lapsed":
				if sl.lapsed == "" {
					return sc, errors.New("the slot {lapsed}, a MySQL session variable, in a dialect that has none")
				}
				text.WriteString(sl.lapsed)
			case "rows":
				switch {
				case groupOpen:
					return sc, fmt.Errorf("a row group opened at byte %d inside another", i)
				case groupDone:
					return sc, fmt.Errorf("a second row group at byte %d; a statement has at most one", i)
				}
				flush()
				groupOpen, groupAt, sc.hasGroup = true, i, true
				cur = &sc.group
			case "/rows":
				if !groupOpen {
					return sc, fmt.Errorf("a row group closed at byte %d that was never opened", i)
				}
				flush()
				if len(sc.group) == 0 {
					return sc, fmt.Errorf("an empty row group at byte %d", groupAt)
				}
				groupOpen, groupDone = false, true
				cur = &sc.after
			default:
				return sc, fmt.Errorf("an unknown slot {%s}; the slots are {t}, {meta}, {exp_index}, {lapsed}, {rows} and {/rows}", name)
			}
			i += end + 1
		case c == '@':
			j := i + 1
			for j < len(src) && isNameByte(src[j], j > i+1) {
				j++
			}
			name := src[i+1 : j]
			if name == "" {
				return sc, fmt.Errorf("an @ at byte %d that names no parameter", i)
			}
			p, ok := paramByName(name)
			if !ok {
				return sc, fmt.Errorf("an unknown parameter @%s", name)
			}
			flush()
			*cur = append(*cur, piece{param: p})
			i = j
		default:
			text.WriteByte(c)
			i++
		}
	}
	if groupOpen {
		return sc, fmt.Errorf("a row group opened at byte %d is never closed", groupAt)
	}
	flush()
	return sc, nil
}

// placeholder is one placeholder of a rendering: its parameter and the row of
// the group it sits in, -1 outside the group.
type placeholder struct {
	param Param
	row   int
}

// emit writes one rendering: the pieces before the group, the group rows
// times separated by commas, and the pieces after it.
func emit(d Dialect, entry CatalogEntry, sc scanned, rows int) (*Rendered, error) {
	r := &Rendered{CatalogEntry: entry, rows: rows}
	var b strings.Builder
	var marks []placeholder
	// numbered is each (row, parameter)'s placeholder number under the
	// numbered styles, row -1 at index 0.
	var numbered []uint16
	if d.Bind != BindQuestionPositional {
		numbered = make([]uint16, (rows+1)*int(paramCount))
	}
	write := func(pieces []piece, row int) error {
		for _, pc := range pieces {
			if pc.param == 0 {
				b.WriteString(pc.text)
				continue
			}
			var n int
			switch {
			case numbered != nil:
				slot := (row+1)*int(paramCount) + int(pc.param)
				if numbered[slot] == 0 {
					if len(marks) == maxPlaceholders {
						return errTooManyPlaceholders(d, rows)
					}
					marks = append(marks, placeholder{pc.param, row})
					numbered[slot] = uint16(len(marks)) //nolint:gosec // G115: bounded by maxPlaceholders above
				}
				n = int(numbered[slot])
			default:
				if len(marks) == maxPlaceholders {
					return errTooManyPlaceholders(d, rows)
				}
				marks = append(marks, placeholder{pc.param, row})
				n = len(marks)
			}
			switch d.Bind {
			case BindDollar:
				b.WriteByte('$')
				b.WriteString(strconv.Itoa(n))
			case BindQuestion:
				b.WriteByte('?')
				b.WriteString(strconv.Itoa(n))
			case BindQuestionPositional:
				b.WriteByte('?')
			}
		}
		return nil
	}
	if err := write(sc.before, -1); err != nil {
		return nil, err
	}
	if sc.hasGroup {
		for row := range rows {
			if row > 0 {
				b.WriteString(", ")
			}
			if err := write(sc.group, row); err != nil {
				return nil, err
			}
		}
	}
	if err := write(sc.after, -1); err != nil {
		return nil, err
	}
	if len(marks) > d.maxParams() {
		return nil, errTooManyPlaceholders(d, rows)
	}
	r.Text = b.String()
	r.nparams = len(marks)
	r.index(marks)
	return r, nil
}

// errTooManyPlaceholders is the refusal of a rendering past the dialect's
// placeholder bound.
func errTooManyPlaceholders(d Dialect, rows int) error {
	if rows > 0 {
		return fmt.Errorf("its %d-row rendering has more than the %d placeholders the engine allows", rows, d.maxParams())
	}
	return fmt.Errorf("it has more than the %d placeholders the engine allows", d.maxParams())
}

// index builds the placeholder lists from the placeholders in text order,
// whose 1-based position is each one's index.
func (r *Rendered) index(marks []placeholder) {
	// Every parameter's placeholders, in ascending order.
	r.allIdx = make([]uint16, 0, len(marks))
	for p := range paramCount {
		lo := len(r.allIdx)
		for i, m := range marks {
			if m.param == p {
				r.allIdx = append(r.allIdx, uint16(i+1))
			}
		}
		r.all[p] = span{uint32(lo), uint32(len(r.allIdx))} //nolint:gosec // G115: len(marks) <= maxPlaceholders
		for i, m := range marks {
			if m.param == p && m.row < 0 {
				r.pos[p] = uint16(i + 1)
				break
			}
		}
	}
	if r.rows == 0 {
		return
	}
	// Each row's placeholders, by row and then parameter, each run in text
	// order.
	order := make([]int, len(marks))
	for i := range order {
		order[i] = i
	}
	slices.SortStableFunc(order, func(a, b int) int {
		if marks[a].row != marks[b].row {
			return marks[a].row - marks[b].row
		}
		return int(marks[a].param) - int(marks[b].param)
	})
	r.perRow = make([]span, r.rows*int(paramCount))
	r.rowIdx = make([]uint16, 0, len(marks))
	for k := 0; k < len(order); {
		m := marks[order[k]]
		if m.row < 0 {
			k++
			continue
		}
		lo := len(r.rowIdx)
		for k < len(order) && marks[order[k]] == m {
			r.rowIdx = append(r.rowIdx, uint16(order[k]+1)) //nolint:gosec // G115: len(marks) <= maxPlaceholders
			k++
		}
		r.perRow[m.row*int(paramCount)+int(m.param)] = span{uint32(lo), uint32(len(r.rowIdx))} //nolint:gosec // G115: bounded as above
	}
}

// isNameByte reports whether c continues a parameter name: lower-case
// letters and underscores anywhere, digits after the first byte.
func isNameByte(c byte, notFirst bool) bool {
	return c == '_' || c >= 'a' && c <= 'z' || notFirst && c >= '0' && c <= '9'
}

// isIdentByte reports whether c can be part of an identifier or keyword.
func isIdentByte(c byte) bool {
	return c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
}

// refuseStringPrefix refuses a literal opened by E' or U&', the two forms in
// which PostgreSQL reads a backslash as an escape. X'..' and B'..' are
// allowed: neither has an escape.
func refuseStringPrefix(src string, quote int) error {
	if quote >= 1 {
		p := src[quote-1]
		if (p == 'E' || p == 'e') && (quote < 2 || !isIdentByte(src[quote-2])) {
			return fmt.Errorf("an escape string E'...' at byte %d", quote-1)
		}
		if p == '&' && quote >= 2 && (src[quote-2] == 'U' || src[quote-2] == 'u') &&
			(quote < 3 || !isIdentByte(src[quote-3])) {
			return fmt.Errorf("a Unicode escape string U&'...' at byte %d", quote-2)
		}
	}
	return nil
}

// quoted returns the index just past the quoted run that starts at open,
// where a doubled quote character stands for itself. A backslash or a NUL
// inside is refused, as is a run that is never closed.
func quoted(src string, open int, q byte, what string) (int, error) {
	for j := open + 1; j < len(src); j++ {
		switch src[j] {
		case '\\':
			return 0, fmt.Errorf("a backslash inside a %s at byte %d", what, j)
		case 0:
			return 0, fmt.Errorf("a NUL byte inside a %s at byte %d", what, j)
		case q:
			if j+1 < len(src) && src[j+1] == q {
				j++
				continue
			}
			return j + 1, nil
		}
	}
	return 0, fmt.Errorf("a %s opened at byte %d is never closed", what, open)
}
