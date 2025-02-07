package sqlkv

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
)

// mysqlDialect is the dialect MySQL renders with, buckets included.
func mysqlDialect() Dialect {
	return Dialect{Bind: BindQuestionPositional, Quote: QuoteBacktick, MaxParams: 65535, RowBuckets: []int{1, 4, 16, 64, 256}}
}

// TestRenderRefusesWhatMySQLReadsDifferently: a hash sign is a MySQL
// comment, a backtick would let a text write an identifier of its own, and
// under backtick quoting a double-quoted run is a string literal, not an
// identifier. Each is refused outside a literal, and the scanner still reads
// literals as literals: a hash sign or a double quote inside a single-quoted
// literal is text.
func TestRenderRefusesWhatMySQLReadsDifferently(t *testing.T) {
	names := Names{Schema: "app", Table: "kv"}
	refused := []struct {
		name string
		d    Dialect
		text string
		why  string
	}{
		{"hash comment", mysqlDialect(), "SELECT v FROM {t} # WHERE k = @k", "hash sign"},
		{"hash comment, double quotes", Dialect{Bind: BindDollar, Quote: QuoteDouble}, "SELECT 1 #x", "hash sign"},
		{"hash right after a literal", mysqlDialect(), "SELECT 'a'#", "hash sign"},
		{"backtick identifier", mysqlDialect(), "SELECT v FROM `kv`", "backtick"},
		{"backtick inside a literal", mysqlDialect(), "SELECT '`'", "backtick"},
		{"backtick under double quotes", Dialect{Bind: BindQuestion, Quote: QuoteDouble}, "SELECT `x`", "backtick"},
		{"double-quoted run under backticks", mysqlDialect(), `SELECT v FROM {t} WHERE k = "a"`, "double quote"},
		{"double-quoted identifier under backticks", mysqlDialect(), `SELECT "v" FROM {t}`, "double quote"},
	}
	for _, c := range refused {
		t.Run(c.name, func(t *testing.T) {
			_, err := renderIn(t, c.d, names, c.text)
			if !errors.Is(err, iqkvs.ErrInvalidArgument) || !strings.Contains(err.Error(), c.why) {
				t.Fatalf("%q: %v, want a refusal naming %q", c.text, err, c.why)
			}
		})
	}
	accepted := []struct {
		name string
		d    Dialect
		text string
		want string
	}{
		{"hash inside a literal", mysqlDialect(), "SELECT '#', v FROM {t} WHERE k = @k", "SELECT '#', v FROM `app`.`kv` WHERE k = ?"},
		{"double quote inside a literal", mysqlDialect(), `SELECT '"' FROM {t}`, "SELECT '\"' FROM `app`.`kv`"},
		{"hash inside a quoted identifier", Dialect{Bind: BindDollar, Quote: QuoteDouble}, `SELECT "a#" FROM {t}`, `SELECT "a#" FROM "app"."kv"`},
		{"a doubled quote under backticks", mysqlDialect(), "SELECT 'it''s' FROM {t}", "SELECT 'it''s' FROM `app`.`kv`"},
	}
	for _, c := range accepted {
		t.Run(c.name, func(t *testing.T) {
			r, err := renderIn(t, c.d, names, c.text)
			if err != nil {
				t.Fatal(err)
			}
			if r.Text != c.want {
				t.Errorf("\n got %s\nwant %s", r.Text, c.want)
			}
		})
	}
}

// TestAPositionalParameterBindsEveryAppearance: MySQL's ? has no number, so a
// parameter written three times is three placeholders, and binding it must
// fill all three.
func TestAPositionalParameterBindsEveryAppearance(t *testing.T) {
	r, err := renderIn(t, mysqlDialect(), Names{Table: "kv"},
		"UPDATE {t} SET v = @v WHERE k = @k AND (exp IS NULL OR exp > @off) AND @off >= 0 AND @off < 1")
	if err != nil {
		t.Fatal(err)
	}
	if want := "UPDATE `kv` SET v = ? WHERE k = ? AND (exp IS NULL OR exp > ?) AND ? >= 0 AND ? < 1"; r.Text != want {
		t.Fatalf("\n got %s\nwant %s", r.Text, want)
	}
	if r.NumParams() != 5 {
		t.Errorf("%d placeholders, want 5", r.NumParams())
	}
	for p, want := range map[Param][]uint16{ParamValue: {1}, ParamKey: {2}, ParamOff: {3, 4, 5}, ParamTTL: nil} {
		if got := r.Occurrences(p); !slices.Equal(got, want) {
			t.Errorf("Occurrences(%s) = %v, want %v", p, got, want)
		}
		if got := r.Positions(p, 0); !slices.Equal(got, want) {
			t.Errorf("Positions(%s, 0) = %v, want %v", p, got, want)
		}
		if got := r.Positions(p, 1); got != nil {
			t.Errorf("Positions(%s, 1) of a statement with no row group = %v", p, got)
		}
	}
	if r.Pos(ParamOff) != 3 || r.Pos(ParamTTL) != 0 {
		t.Errorf("Pos(off) = %d, Pos(ttl) = %d", r.Pos(ParamOff), r.Pos(ParamTTL))
	}
	if r.GroupRows() != 0 {
		t.Errorf("a statement with no row group reports %d rows", r.GroupRows())
	}
	if n := testing.AllocsPerRun(100, func() { _ = r.Occurrences(ParamOff); _ = r.Positions(ParamOff, 0) }); n != 0 {
		t.Errorf("looking up placeholders allocated %v times", n)
	}
}

// TestBacktickSlotsAreDatabaseQualified: under backticks the table and the
// meta table are qualified by the database, and the expiry index, whose name
// belongs to its table in MySQL, is not.
func TestBacktickSlotsAreDatabaseQualified(t *testing.T) {
	cases := []struct {
		names Names
		want  string
	}{
		{Names{Schema: "app", Table: "kv"}, "SELECT 1 FROM `app`.`kv`, `app`.`kv_meta` FORCE INDEX (`kv_exp`)"},
		{Names{Schema: "App_1", Table: "Kv"}, "SELECT 1 FROM `App_1`.`Kv`, `App_1`.`Kv_meta` FORCE INDEX (`Kv_exp`)"},
		{Names{Table: "kv"}, "SELECT 1 FROM `kv`, `kv_meta` FORCE INDEX (`kv_exp`)"},
	}
	for _, c := range cases {
		r, err := renderIn(t, mysqlDialect(), c.names, "SELECT 1 FROM {t}, {meta} FORCE INDEX ({exp_index})")
		if err != nil {
			t.Fatal(err)
		}
		if r.Text != c.want {
			t.Errorf("%+v:\n got %s\nwant %s", c.names, r.Text, c.want)
		}
	}
}

// TestTheSessionVariableIsMySQLs: {lapsed} renders to the driver's own user
// variable under backticks, where a statement assigns it and reads it back,
// and is refused in a dialect that has no variable an expression can assign.
func TestTheSessionVariableIsMySQLs(t *testing.T) {
	r, err := renderIn(t, mysqlDialect(), Names{Table: "kv"},
		"UPDATE {t} SET life = IF(({lapsed} := exp <= @now), @life, life), ver = IF({lapsed}, 1, ver + 1) WHERE k = @k")
	if err != nil {
		t.Fatal(err)
	}
	want := "UPDATE `kv` SET life = IF((@iqkvs_lapsed := exp <= ?), ?, life), ver = IF(@iqkvs_lapsed, 1, ver + 1) WHERE k = ?"
	if r.Text != want {
		t.Errorf("\n got %s\nwant %s", r.Text, want)
	}
	for _, style := range []BindStyle{BindDollar, BindQuestion} {
		if _, err := renderOne(t, style, Names{Table: "kv"}, "SELECT {lapsed} FROM {t}"); err == nil || !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("{lapsed} under double quotes rendered, or was refused without ErrInvalidArgument: %v", err)
		}
	}
}

// groupEntry is a catalogue entry that declares a row group, which no group
// has declared yet; the tests render against a catalogue holding it.
func groupEntry() CatalogEntry {
	return CatalogEntry{ID: StmtGet, Name: "get_many", Rows: true, RowGroup: true}
}

// renderGroup renders a text as groupEntry in a dialect.
func renderGroup(d Dialect, text string) (Table, error) {
	return renderCatalog(d, Names{Schema: "app", Table: "kv"}, []Statement{{ID: StmtGet, SQL: text}}, []CatalogEntry{groupEntry()})
}

// TestEachBucketRendersItsRowsWithTheirOwnPlaceholders: a row-group statement
// is rendered once per bucket, its group repeated with commas, and every row
// has placeholders of its own, which Positions finds per row while
// Occurrences finds all of them, the ones outside the group included.
func TestEachBucketRendersItsRowsWithTheirOwnPlaceholders(t *testing.T) {
	const text = "INSERT INTO {t} (k, v, exp) VALUES {rows}(@k, @v, @off + @ttl){/rows} AS n ON DUPLICATE KEY UPDATE exp = @off"
	d := mysqlDialect()
	table, err := renderGroup(d, text)
	if err != nil {
		t.Fatal(err)
	}
	for _, rows := range d.RowBuckets {
		r := table.LookupRows(StmtGet, rows)
		if r == nil {
			t.Fatalf("no %d-row rendering", rows)
		}
		if r.GroupRows() != rows || r.NumParams() != 4*rows+1 || strings.Count(r.Text, "?") != 4*rows+1 {
			t.Fatalf("%d rows: Rows %d, %d placeholders, %d in the text", rows, r.GroupRows(), r.NumParams(), strings.Count(r.Text, "?"))
		}
		for row := range rows {
			base := uint16(4 * row)
			for p, want := range map[Param][]uint16{
				ParamKey: {base + 1}, ParamValue: {base + 2}, ParamOff: {base + 3}, ParamTTL: {base + 4}, ParamLife: nil,
			} {
				if got := r.Positions(p, row); !slices.Equal(got, want) {
					t.Fatalf("%d rows: Positions(%s, %d) = %v, want %v", rows, p, row, got, want)
				}
			}
		}
		if r.Positions(ParamKey, rows) != nil || r.Positions(ParamKey, -1) != nil {
			t.Errorf("%d rows: a row outside the rendering has placeholders", rows)
		}
		off := r.Occurrences(ParamOff)
		if len(off) != rows+1 || off[len(off)-1] != uint16(4*rows+1) {
			t.Errorf("%d rows: Occurrences(off) = %v", rows, off)
		}
		if r.Pos(ParamOff) != 4*rows+1 || r.Pos(ParamKey) != 0 {
			t.Errorf("%d rows: Pos(off) = %d, Pos(k) = %d", rows, r.Pos(ParamOff), r.Pos(ParamKey))
		}
	}
	if want := "INSERT INTO `app`.`kv` (k, v, exp) VALUES (?, ?, ? + ?), (?, ?, ? + ?), (?, ?, ? + ?), (?, ?, ? + ?) " +
		"AS n ON DUPLICATE KEY UPDATE exp = ?"; table.LookupRows(StmtGet, 4).Text != want {
		t.Errorf("the 4-row rendering:\n got %s\nwant %s", table.LookupRows(StmtGet, 4).Text, want)
	}
	if table.LookupRows(StmtGet, 3) != nil || table.LookupRows(StmtSet, 1) != nil || table.LookupRows(9999, 1) != nil {
		t.Error("a rendering that is not a bucket was looked up")
	}
	if r := table.Lookup(StmtGet); r == nil || r.GroupRows() != 1 {
		t.Errorf("Lookup of a row-group statement is not its smallest rendering: %+v", r)
	}
	if b := table.Buckets(StmtGet); len(b) != len(d.RowBuckets) {
		t.Errorf("%d renderings of %d buckets", len(b), len(d.RowBuckets))
	}
	if all := table.All(); len(all) != 1 {
		t.Errorf("All holds %d renderings of one statement", len(all))
	}

	// Under a numbered style each row numbers its own parameters, and a
	// parameter repeated in a row is one placeholder.
	numbered := Dialect{Bind: BindQuestion, Quote: QuoteDouble, RowBuckets: []int{2}}
	nt, err := renderGroup(numbered, "SELECT 1 WHERE (k, v) IN ({rows}(@k, @k || @v){/rows}) AND @now > 0")
	if err != nil {
		t.Fatal(err)
	}
	r := nt.LookupRows(StmtGet, 2)
	if want := `SELECT 1 WHERE (k, v) IN ((?1, ?1 || ?2), (?3, ?3 || ?4)) AND ?5 > 0`; r.Text != want {
		t.Errorf("numbered:\n got %s\nwant %s", r.Text, want)
	}
	if !slices.Equal(r.Positions(ParamKey, 1), []uint16{3}) || !slices.Equal(r.Occurrences(ParamKey), []uint16{1, 3}) || r.Pos(ParamNow) != 5 {
		t.Errorf("numbered: Positions(k, 1) %v, Occurrences(k) %v, Pos(now) %d",
			r.Positions(ParamKey, 1), r.Occurrences(ParamKey), r.Pos(ParamNow))
	}
}

// TestRowGroupsAreRefusedWhereTheyCannotBeRendered: the catalogue entry, not
// the text, says whether a statement has a row group, and a group is one,
// closed, unnested and not empty.
func TestRowGroupsAreRefusedWhereTheyCannotBeRendered(t *testing.T) {
	d := mysqlDialect()
	cases := []struct{ name, text, why string }{
		{"no group in a row-group entry", "SELECT v FROM {t} WHERE k = @k", "has none"},
		{"nested", "SELECT v FROM {t} WHERE k IN ({rows}{rows}@k{/rows}{/rows})", "inside another"},
		{"second", "SELECT v FROM {t} WHERE k IN ({rows}@k{/rows}) OR k IN ({rows}@k{/rows})", "second row group"},
		{"never closed", "SELECT v FROM {t} WHERE k IN ({rows}@k)", "never closed"},
		{"closed, never opened", "SELECT v FROM {t} WHERE k IN (@k{/rows})", "never opened"},
		{"empty", "SELECT v FROM {t} WHERE k IN ({rows}{/rows})", "empty row group"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if _, err := renderGroup(d, c.text); !errors.Is(err, iqkvs.ErrInvalidArgument) || !strings.Contains(err.Error(), c.why) {
				t.Fatalf("%q: %v, want a refusal naming %q", c.text, err, c.why)
			}
		})
	}
	// A group in an entry that declares none.
	if _, err := renderIn(t, d, Names{Table: "kv"}, "SELECT v FROM {t} WHERE k IN ({rows}@k{/rows})"); err == nil ||
		!strings.Contains(err.Error(), "declares none") {
		t.Errorf("a row group in the get statement: %v", err)
	}
	// A group in a dialect with no buckets.
	if _, err := renderGroup(Dialect{Bind: BindQuestion, Quote: QuoteDouble}, "SELECT v FROM {t} WHERE k IN ({rows}@k{/rows})"); err == nil ||
		!strings.Contains(err.Error(), "no row buckets") {
		t.Errorf("a row group with no buckets: %v", err)
	}
	// A group inside a literal is text, and then the entry's group is
	// missing.
	if _, err := renderGroup(d, "SELECT '{rows}@k{/rows}'"); err == nil || !strings.Contains(err.Error(), "has none") {
		t.Errorf("a row group inside a literal: %v", err)
	}
}

// TestMaxParamsBoundsEveryRendering: a statement whose largest bucket would
// carry more placeholders than the engine allows is refused at construction,
// not at the call that would have needed that bucket.
func TestMaxParamsBoundsEveryRendering(t *testing.T) {
	d := mysqlDialect()
	d.MaxParams = 600
	// 3 placeholders a row: 256 rows need 768.
	_, err := renderGroup(d, "SELECT v FROM {t} WHERE (k, v, life) IN ({rows}(@k, @v, @life){/rows})")
	if !errors.Is(err, iqkvs.ErrInvalidArgument) || !strings.Contains(err.Error(), "256-row rendering") {
		t.Fatalf("768 placeholders under a bound of 600: %v", err)
	}
	d.RowBuckets = []int{1, 4, 16, 64, 200}
	if _, err := renderGroup(d, "SELECT v FROM {t} WHERE (k, v, life) IN ({rows}(@k, @v, @life){/rows})"); err != nil {
		t.Fatalf("600 placeholders under a bound of 600: %v", err)
	}
	small := Dialect{Bind: BindQuestionPositional, Quote: QuoteBacktick, MaxParams: 2}
	if _, err := renderIn(t, small, Names{Table: "kv"}, "SELECT @k, @k, @k"); err == nil || !strings.Contains(err.Error(), "placeholders") {
		t.Errorf("three positional placeholders under a bound of 2: %v", err)
	}
	if _, err := renderIn(t, Dialect{Bind: BindQuestion, Quote: QuoteDouble, MaxParams: 2}, Names{Table: "kv"}, "SELECT @k, @k, @k"); err != nil {
		t.Errorf("one numbered placeholder written three times under a bound of 2: %v", err)
	}
	// The renderer's own bound holds whatever MaxParams says.
	huge := Dialect{Bind: BindQuestionPositional, Quote: QuoteBacktick, RowBuckets: []int{65535}}
	if _, err := renderGroup(huge, "SELECT 1 WHERE k IN ({rows}(@k, @v){/rows})"); err == nil {
		t.Error("131,070 placeholders were rendered")
	}
}

// TestADatabaseNameFollowsMySQLsRule: under backticks the schema is MySQL's
// database, which nothing is derived from and which a hosted server may have
// named for the caller. It follows MySQL's rule rather than the pattern the
// table and PostgreSQL's schema follow, less what the quoting or a log line
// cannot carry; the table keeps the pattern on every engine.
func TestADatabaseNameFollowsMySQLsRule(t *testing.T) {
	for _, db := range []string{
		"app", "my-app", "1db", "123", "app.v2", "a b", "a?b", "$app", "dé_données", "数据库",
		strings.Repeat("d", maxDatabase), strings.Repeat("é", maxDatabase),
	} {
		names := Names{Schema: db, Table: "kv"}
		if err := names.ValidateFor(QuoteBacktick); err != nil {
			t.Errorf("the database %q refused: %v", db, err)
			continue
		}
		r, err := renderIn(t, mysqlDialect(), names, "SELECT v FROM {t} WHERE k = @k")
		if err != nil || r.Text != "SELECT v FROM `"+db+"`.`kv` WHERE k = ?" {
			t.Errorf("the database %q renders as %q (%v)", db, r.Text, err)
		}
	}
	for _, db := range []string{
		"a`b", "`", "a\x00b", "a\nb", "a\tb", "a\x7fb", "app ", " ",
		strings.Repeat("d", maxDatabase+1), strings.Repeat("é", maxDatabase+1), "a\xffb", "a\U0001F600b",
	} {
		names := Names{Schema: db, Table: "kv"}
		if err := names.ValidateFor(QuoteBacktick); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("the database %q accepted or refused with %v", db, err)
		}
		if _, err := renderIn(t, mysqlDialect(), names, "SELECT v FROM {t}"); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("the database %q rendered: %v", db, err)
		}
	}
	for _, names := range []Names{
		{Schema: "app", Table: "my-kv"},
		{Schema: "app", Table: "1kv"},
		{Schema: "app", Table: strings.Repeat("t", maxIdentifier+1)},
		{Schema: "app", Table: ""},
	} {
		if err := names.ValidateFor(QuoteBacktick); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("the table %q accepted under backticks: %v", names.Table, err)
		}
	}
	if err := (Names{Schema: "my-app", Table: "kv"}).ValidateFor(QuoteDouble); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("a PostgreSQL schema with a dash accepted: %v", err)
	}
}
