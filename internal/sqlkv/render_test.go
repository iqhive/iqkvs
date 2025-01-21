package sqlkv

import (
	"context"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"net"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// renderOne renders one text as the get statement, which every engine has,
// so the tests can exercise the scanner through the exported entry point.
func renderOne(t *testing.T, style BindStyle, names Names, text string) (*Rendered, error) {
	t.Helper()
	return renderIn(t, Dialect{Bind: style, Quote: QuoteDouble}, names, text)
}

// renderIn renders one text as the get statement in a dialect.
func renderIn(t *testing.T, d Dialect, names Names, text string) (*Rendered, error) {
	t.Helper()
	table, err := Render(d, names, []Statement{{ID: StmtGet, SQL: text}})
	if err != nil {
		return nil, err
	}
	r := table.Lookup(StmtGet)
	if r == nil {
		t.Fatal("a rendered statement is missing from its table")
	}
	return r, nil
}

func TestRenderRefusesWhatAConstantStatementNeverHolds(t *testing.T) {
	names := Names{Table: "kv"}
	cases := []struct {
		name, text, why string
	}{
		{"line comment", "SELECT v FROM {t} -- WHERE k = @k", "comment"},
		{"line comment after a literal", "SELECT 'a'--b", "comment"},
		{"block comment", "SELECT v /* x */ FROM {t}", "comment"},
		{"block comment close", "SELECT v */ FROM {t}", "comment"},
		{"separator", "SELECT 1; DROP TABLE {t}", "separator"},
		{"trailing separator", "SELECT 1;", "separator"},
		{"dollar quoting", "SELECT $$x$$", "dollar"},
		{"tagged dollar quoting", "SELECT $q$x$q$", "dollar"},
		{"positional dollar", "SELECT v FROM {t} WHERE k = $1", "dollar"},
		{"positional question", "SELECT v FROM {t} WHERE k = ?", "question"},
		{"numbered question", "SELECT v FROM {t} WHERE k = ?1", "question"},
		{"escape string", "SELECT E'\\x41'", "escape string"},
		{"escape string, lower case", "SELECT e'x'", "escape string"},
		{"escape string after an operator", "SELECT v FROM {t} WHERE v=E'x'", "escape string"},
		{"unicode escape string", "SELECT U&'d\\0061t'", "Unicode"},
		{"unicode escape string, no backslash", "SELECT u&'x'", "Unicode"},
		{"backslash in a literal", "SELECT 'a\\'", "backslash"},
		{"backslash in a quoted identifier", `SELECT "a\b" FROM {t}`, "backslash"},
		{"backslash outside a literal", "SELECT v FROM {t} WHERE k = \\", "backslash"},
		{"NUL", "SELECT 1\x00", "NUL"},
		{"NUL in a literal", "SELECT 'a\x00'", "NUL"},
		{"unknown slot", "SELECT v FROM {table}", "unknown slot"},
		{"empty slot", "SELECT v FROM {}", "unknown slot"},
		{"unclosed slot", "SELECT v FROM {t", "never closed"},
		{"stray closing brace", "SELECT v FROM t}", "brace"},
		{"unknown parameter", "SELECT v FROM {t} WHERE k = @key", "unknown parameter"},
		{"upper-case parameter", "SELECT v FROM {t} WHERE k = @K", "names no parameter"},
		{"bare at", "SELECT v FROM {t} WHERE k @> @k", "names no parameter"},
		{"at at the end", "SELECT v FROM {t} WHERE k = @", "names no parameter"},
		{"unbalanced quote", "SELECT 'a", "never closed"},
		{"unbalanced quote after an escaped one", "SELECT 'it''s", "never closed"},
		{"unbalanced double quote", `SELECT "a FROM {t}`, "never closed"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			for _, style := range []BindStyle{BindDollar, BindQuestion, BindQuestionPositional} {
				_, err := renderOne(t, style, names, c.text)
				if err == nil {
					t.Fatalf("style %d: %q was accepted", style, c.text)
				}
				if !errors.Is(err, iqkvs.ErrInvalidArgument) {
					t.Errorf("style %d: the refusal is not ErrInvalidArgument: %v", style, err)
				}
				if !strings.Contains(err.Error(), c.why) {
					t.Errorf("style %d: the refusal %q does not say %q", style, err, c.why)
				}
				if !strings.Contains(err.Error(), `"get"`) {
					t.Errorf("style %d: the refusal %q does not name the statement", style, err)
				}
			}
		})
	}
}

func TestRenderLeavesLiteralsAlone(t *testing.T) {
	cases := []struct {
		name, text, wantDollar, wantQuestion string
	}{
		{
			"a parameter inside a literal is text",
			"SELECT '@k', v FROM {t} WHERE k = @k",
			`SELECT '@k', v FROM "kv" WHERE k = $1`,
			`SELECT '@k', v FROM "kv" WHERE k = ?1`,
		},
		{
			"a slot inside a literal is text",
			"SELECT '{t}' FROM {t}",
			`SELECT '{t}' FROM "kv"`,
			`SELECT '{t}' FROM "kv"`,
		},
		{
			"comment markers and a separator inside a literal are text",
			"SELECT '--;/**/$$?' FROM {t}",
			`SELECT '--;/**/$$?' FROM "kv"`,
			`SELECT '--;/**/$$?' FROM "kv"`,
		},
		{
			"a doubled quote is part of the literal",
			"SELECT 'it''s @k' FROM {t} WHERE k = @k",
			`SELECT 'it''s @k' FROM "kv" WHERE k = $1`,
			`SELECT 'it''s @k' FROM "kv" WHERE k = ?1`,
		},
		{
			"a quoted identifier is left alone",
			`SELECT "notnull", "@k" FROM {t}`,
			`SELECT "notnull", "@k" FROM "kv"`,
			`SELECT "notnull", "@k" FROM "kv"`,
		},
		{
			"a cast survives",
			"SELECT v FROM {t} WHERE k = ANY(@keys::bytea[])",
			`SELECT v FROM "kv" WHERE k = ANY($1::bytea[])`,
			`SELECT v FROM "kv" WHERE k = ANY(?1::bytea[])`,
		},
		{
			"a blob literal is allowed",
			"SELECT v FROM {t} WHERE k > x'00'",
			`SELECT v FROM "kv" WHERE k > x'00'`,
			`SELECT v FROM "kv" WHERE k > x'00'`,
		},
		{
			"an identifier ending in e before a literal is not an escape string",
			"SELECT v FROM {t} WHERE type'x' IS NULL",
			`SELECT v FROM "kv" WHERE type'x' IS NULL`,
			`SELECT v FROM "kv" WHERE type'x' IS NULL`,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			for style, want := range map[BindStyle]string{BindDollar: c.wantDollar, BindQuestion: c.wantQuestion} {
				r, err := renderOne(t, style, Names{Table: "kv"}, c.text)
				if err != nil {
					t.Fatalf("style %d: %v", style, err)
				}
				if r.Text != want {
					t.Errorf("style %d:\n got %s\nwant %s", style, r.Text, want)
				}
			}
		})
	}
}

func TestRenderNumbersParametersByFirstAppearance(t *testing.T) {
	const text = "INSERT INTO {t} (k, v, life) VALUES (@k, @v, @life) ON CONFLICT (k) DO UPDATE SET " +
		"life = CASE WHEN exp <= @now THEN excluded.life ELSE life END, ver = CASE WHEN exp <= @now THEN 1 ELSE ver + 1 END"
	want := map[BindStyle]string{
		BindDollar: `INSERT INTO "app"."kv" (k, v, life) VALUES ($1, $2, $3) ON CONFLICT (k) DO UPDATE SET ` +
			"life = CASE WHEN exp <= $4 THEN excluded.life ELSE life END, ver = CASE WHEN exp <= $4 THEN 1 ELSE ver + 1 END",
		BindQuestion: `INSERT INTO "app"."kv" (k, v, life) VALUES (?1, ?2, ?3) ON CONFLICT (k) DO UPDATE SET ` +
			"life = CASE WHEN exp <= ?4 THEN excluded.life ELSE life END, ver = CASE WHEN exp <= ?4 THEN 1 ELSE ver + 1 END",
	}
	for style, text2 := range want {
		r, err := renderOne(t, style, Names{Schema: "app", Table: "kv"}, text)
		if err != nil {
			t.Fatal(err)
		}
		if r.Text != text2 {
			t.Errorf("style %d:\n got %s\nwant %s", style, r.Text, text2)
		}
		for p, pos := range map[Param]int{ParamKey: 1, ParamValue: 2, ParamLife: 3, ParamNow: 4, ParamOff: 0, ParamTTL: 0} {
			if got := r.Pos(p); got != pos {
				t.Errorf("style %d: Pos(%s) = %d, want %d", style, p, got, pos)
			}
		}
		if r.NumParams() != 4 {
			t.Errorf("style %d: %d distinct placeholders counted, want 4", style, r.NumParams())
		}
	}
}

func TestRenderQuotesTheSlots(t *testing.T) {
	cases := []struct {
		names Names
		want  string
	}{
		{Names{Table: "iqkvs"}, `SELECT 1 FROM "iqkvs", "iqkvs_meta" INDEXED BY "iqkvs_exp"`},
		{Names{Schema: "App", Table: "Kv"}, `SELECT 1 FROM "App"."Kv", "App"."Kv_meta" INDEXED BY "App"."Kv_exp"`},
	}
	for _, c := range cases {
		r, err := renderOne(t, BindDollar, c.names, "SELECT 1 FROM {t}, {meta} INDEXED BY {exp_index}")
		if err != nil {
			t.Fatal(err)
		}
		if r.Text != c.want {
			t.Errorf("%+v:\n got %s\nwant %s", c.names, r.Text, c.want)
		}
	}
}

func TestRenderRefusesWhatTheCatalogueDoesNotHave(t *testing.T) {
	names := Names{Table: "kv"}
	pg := Dialect{Bind: BindDollar, Quote: QuoteDouble}
	if _, err := Render(pg, names, []Statement{{ID: 99, SQL: "SELECT 1"}}); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("text for an identifier outside the catalogue: %v", err)
	}
	if _, err := Render(pg, names, []Statement{{ID: 9999, SQL: "SELECT 1"}}); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("text for an identifier past the table: %v", err)
	}
	if _, err := Render(pg, names, []Statement{{ID: StmtGet, SQL: "SELECT 1"}, {ID: StmtGet, SQL: "SELECT 2"}}); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("two texts for one statement: %v", err)
	}
	if _, err := Render(pg, names, []Statement{{ID: StmtGet, SQL: "  "}}); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("empty text: %v", err)
	}
	if _, err := Render(Dialect{Quote: QuoteDouble}, names, nil); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("no bind style: %v", err)
	}
	if _, err := Render(Dialect{Bind: BindDollar}, names, nil); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("no quote style: %v", err)
	}
	for _, buckets := range [][]int{{0}, {4, 1}, {2, 2}, {-1}} {
		if _, err := Render(Dialect{Bind: BindQuestionPositional, Quote: QuoteBacktick, RowBuckets: buckets}, names, nil); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("row buckets %v: %v", buckets, err)
		}
	}
	for _, maxParams := range []int{-1, 65536} {
		if _, err := Render(Dialect{Bind: BindDollar, Quote: QuoteDouble, MaxParams: maxParams}, names, nil); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("MaxParams %d: %v", maxParams, err)
		}
	}
	if _, err := Render(pg, Names{Table: "k v"}, nil); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("a table name with a space: %v", err)
	}
}

func TestATableWithoutAStatementWithdrawsIt(t *testing.T) {
	table, err := Render(Dialect{Bind: BindQuestion, Quote: QuoteDouble}, Names{Table: "kv"}, []Statement{
		{ID: StmtSet, SQL: "SELECT 2"},
		{ID: StmtPing, SQL: "SELECT 1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if table.Lookup(StmtGet) != nil {
		t.Error("a statement with no text was looked up")
	}
	if table.Lookup(StmtID(9999)) != nil {
		t.Error("an identifier past the table was looked up")
	}
	all := table.All()
	if len(all) != 2 || all[0].ID != StmtPing || all[1].ID != StmtSet {
		t.Errorf("All is not every statement in identifier order: %v", all)
	}
	if all[1].Name != "set" || !all[1].Write || all[1].Rows {
		t.Errorf("the rendered statement lost its catalogue entry: %+v", all[1].CatalogEntry)
	}
	var zero Table
	if zero.Lookup(StmtGet) != nil || len(zero.All()) != 0 {
		t.Error("the zero table is not empty")
	}
	var none *Rendered
	if none.Pos(ParamKey) != 0 {
		t.Error("a missing statement reports a placeholder")
	}
}

func TestNamesValidate(t *testing.T) {
	long := strings.Repeat("a", maxIdentifier)
	for _, ok := range []Names{{Table: "kv"}, {Table: "_x9"}, {Schema: "app", Table: long}, {Schema: long, Table: "T"}} {
		if err := ok.Validate(); err != nil {
			t.Errorf("%+v refused: %v", ok, err)
		}
	}
	for _, bad := range []Names{
		{},
		{Table: "9kv"},
		{Table: "kv-x"},
		{Table: `kv"`},
		{Table: "kv x"},
		{Table: long + "a"},
		{Schema: "a b", Table: "kv"},
		{Schema: long + "b", Table: "kv"},
		{Table: "ké"},
	} {
		if err := bad.Validate(); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%+v accepted or refused with %v", bad, err)
		}
	}
}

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

// classErr is an engine error that carries its class, for a spec whose
// classifier reads it back.
type classErr struct {
	class Class
	msg   string
}

func (e *classErr) Error() string { return e.msg }

func testSpec(w WriteStrategy) *Spec {
	return &Spec{
		Engine: EnginePostgres, Driver: "test", Write: w,
		Classify: func(err error) Class {
			var ce *classErr
			if errors.As(err, &ce) {
				return ce.class
			}
			return ClassUnknown
		},
		Code: func(err error) string {
			var ce *classErr
			if errors.As(err, &ce) {
				return strconv.Itoa(int(ce.class))
			}
			return ""
		},
		Constraint: func(error) string { return "kv_pkey" },
	}
}

// Independent expectations keep error kinds, retry classes and sentinels
// consistent for definite and uncertain writes in every execution phase.
func TestErrorClassesPreserveKindsAndRetryRules(t *testing.T) {
	type meaning struct {
		kind     iqkvs.ErrorKind
		retry    iqkvs.RetryClass
		sentinel error
	}
	want := map[Class]meaning{
		ClassConflict:         {iqkvs.KindConflict, iqkvs.RetryImmediate, iqkvs.ErrConflict},
		ClassLockTimeout:      {iqkvs.KindTimeout, iqkvs.RetryBackoff, iqkvs.ErrTimeout},
		ClassReadOnly:         {iqkvs.KindNotAvailable, iqkvs.RetryBackoff, iqkvs.ErrUnavailable},
		ClassStatementMissing: {iqkvs.KindNotAvailable, iqkvs.RetryBackoff, iqkvs.ErrUnavailable},
		ClassUnavailable:      {iqkvs.KindNotAvailable, iqkvs.RetryBackoff, iqkvs.ErrUnavailable},
		ClassCapacity:         {iqkvs.KindCapacity, iqkvs.RetryBackoff, iqkvs.ErrCapacity},
		ClassTooLarge:         {iqkvs.KindInvalid, iqkvs.RetryNever, iqkvs.ErrValueTooLarge},
		ClassSchemaDrift:      {iqkvs.KindInvalid, iqkvs.RetryNever, iqkvs.ErrInvalidArgument},
		ClassSchema:           {iqkvs.KindInvalid, iqkvs.RetryNever, iqkvs.ErrInvalidArgument},
		ClassAuth:             {iqkvs.KindInvalid, iqkvs.RetryNever, iqkvs.ErrInvalidArgument},
		ClassInvalidInput:     {iqkvs.KindInvalid, iqkvs.RetryNever, iqkvs.ErrInvalidArgument},
		ClassCorrupt:          {iqkvs.KindCorrupt, iqkvs.RetryNever, iqkvs.ErrCorrupt},
		ClassUniqueViolation:  {iqkvs.KindConflict, iqkvs.RetryImmediate, iqkvs.ErrConflict},
		ClassNumericOverflow:  {iqkvs.KindInvalid, iqkvs.RetryNever, iqkvs.ErrOverflow},
		ClassInterrupted:      {iqkvs.KindUnknown, iqkvs.RetryNever, nil},
		ClassIO:               {iqkvs.KindNotAvailable, iqkvs.RetryBackoff, iqkvs.ErrUnavailable},
		ClassHandshake:        {iqkvs.KindInvalid, iqkvs.RetryNever, iqkvs.ErrInvalidArgument},
		ClassUnknown:          {iqkvs.KindUnknown, iqkvs.RetryNever, nil},
	}
	// The classes a refusing server reports: never applied, in any phase.
	definite := map[Class]bool{
		ClassConflict: true, ClassLockTimeout: true, ClassReadOnly: true, ClassStatementMissing: true,
		ClassUniqueViolation: true, ClassNumericOverflow: true, ClassInvalidInput: true,
		ClassSchemaDrift: true, ClassSchema: true, ClassAuth: true, ClassTooLarge: true,
	}
	for class := ClassUnknown; class <= ClassHandshake; class++ {
		m, ok := want[class]
		if !ok {
			t.Fatalf("class %v has no expectation", class)
		}
		for _, strategy := range []WriteStrategy{WriteImmediate, WriteAutocommit} {
			for _, phase := range []Phase{PhaseAcquire, PhaseBegin, PhaseStatement, PhaseCommit, PhaseRollback} {
				for _, write := range []bool{false, true} {
					for _, notSent := range []bool{false, true} {
						for _, inTxn := range []bool{false, true} {
							spec := testSpec(strategy)
							raw := &ExecError{
								Phase: phase, NotSent: notSent, InTxn: inTxn,
								Err: &classErr{class: class, msg: "the engine's message names key secretkey"},
							}
							err := wrapError(context.Background(), spec, iqkvs.OpSet, write, false, raw)
							var oe *iqkvs.OpError
							ok := errors.As(err, &oe)
							if !ok {
								t.Fatalf("%v: not an OpError: %v", class, err)
							}

							wantAmb := false
							if write && !notSent && !definite[class] {
								switch {
								case phase == PhaseStatement && !inTxn:
									// An autocommit statement that was sent: only
									// a server that commits on its own leaves it
									// unknown, and SQLite never runs one.
									wantAmb = strategy == WriteAutocommit
								case phase == PhaseCommit && strategy == WriteImmediate:
									// SQLite: applied if and only if COMMIT
									// succeeded; only an I/O or capacity failure
									// of COMMIT leaves it unknown.
									wantAmb = class == ClassIO || class == ClassCapacity
								case phase == PhaseCommit:
									wantAmb = true
								}
							}
							wantRetry := m.retry
							if wantAmb {
								wantRetry = iqkvs.RetryUnsafe
							}
							where := fmt.Sprintf("%v strategy %d phase %v write %v notSent %v inTxn %v",
								class, strategy, phase, write, notSent, inTxn)
							if oe.Ambiguous != wantAmb {
								t.Errorf("%s: ambiguous %v, want %v", where, oe.Ambiguous, wantAmb)
							}
							if oe.Kind != m.kind || oe.Retry != wantRetry {
								t.Errorf("%s: kind %v retry %v, want %v %v", where, oe.Kind, oe.Retry, m.kind, wantRetry)
							}
							if m.sentinel != nil && !errors.Is(err, m.sentinel) {
								t.Errorf("%s: does not wrap %v", where, m.sentinel)
							}
							if !errors.Is(err, raw) {
								t.Errorf("%s: the engine's error is not reachable", where)
							}
							if text := err.Error(); strings.Contains(text, "secretkey") {
								t.Errorf("%s: the engine's message reached the error's text, %d bytes", where, len(text))
							}
							if oe.Driver != "test" || oe.Operation != iqkvs.OpSet {
								t.Errorf("%s: driver %q operation %v", where, oe.Driver, oe.Operation)
							}
						}
					}
				}
			}
		}
	}
}

func TestTheTextNamesTheClassTheCodeAndTheConstraint(t *testing.T) {
	err := wrapError(context.Background(), testSpec(WriteAutocommit), iqkvs.OpCreate, true, false,
		&ExecError{Phase: PhaseStatement, Err: &classErr{class: ClassUniqueViolation, msg: "Key (k)=(secret) already exists"}})
	text := err.Error()
	for _, want := range []string{"postgres: unique violation (13) on kv_pkey", "create", "conflict"} {
		if !strings.Contains(text, want) {
			t.Errorf("%q does not contain %q", text, want)
		}
	}
	if strings.Contains(text, "secret") {
		t.Errorf("the engine's message reached the error's text, %d bytes", len(text))
	}
	var ee *EngineError
	ok := errors.As(err, &ee)
	if !ok || ee.Class != ClassUniqueViolation || ee.Code != "13" || ee.Constraint != "kv_pkey" {
		t.Errorf("the EngineError is %+v", ee)
	}
}

// TestAContextErrorWrapsTheContext checks context identity: whatever form
// the cancellation reaches the core in, errors.Is finds the context's error,
// and whether the write may have been applied follows the same rules as any
// other failure.
func TestAContextErrorWrapsTheContext(t *testing.T) {
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, cancelExpired := context.WithTimeout(context.Background(), -1)
	defer cancelExpired()

	cases := []struct {
		name      string
		ctx       context.Context
		strategy  WriteStrategy
		err       error
		want      error
		ambiguous bool
		retry     iqkvs.RetryClass
	}{
		{
			"the driver returned the context's error, autocommit write sent",
			context.Background(), WriteAutocommit,
			&ExecError{Phase: PhaseStatement, Err: fmt.Errorf("pgconn: %w", context.Canceled)},
			context.Canceled, true, iqkvs.RetryUnsafe,
		},
		{
			"SQLite's interrupt after the context ended, inside BEGIN IMMEDIATE",
			canceled, WriteImmediate,
			&ExecError{Phase: PhaseStatement, InTxn: true, Err: &classErr{class: ClassInterrupted, msg: "interrupted"}},
			context.Canceled, false, iqkvs.RetryNever,
		},
		{
			"the core's check before COMMIT",
			expired, WriteImmediate,
			&ExecError{Phase: PhaseCommit, NotSent: true, Err: expired.Err()},
			context.DeadlineExceeded, false, iqkvs.RetryBackoff,
		},
		{
			"an acquire that waited out its deadline",
			expired, WriteAutocommit,
			&ExecError{Phase: PhaseAcquire, NotSent: true, Err: expired.Err()},
			context.DeadlineExceeded, false, iqkvs.RetryBackoff,
		},
		{
			"a connection closed under a cancelled autocommit write",
			canceled, WriteAutocommit,
			&ExecError{Phase: PhaseStatement, Err: &classErr{class: ClassUnavailable, msg: "conn closed"}},
			context.Canceled, true, iqkvs.RetryUnsafe,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := wrapError(c.ctx, testSpec(c.strategy), iqkvs.OpSet, true, false, c.err)
			if !errors.Is(err, c.want) {
				t.Fatalf("%v does not wrap %v", err, c.want)
			}
			var oe *iqkvs.OpError
			errors.As(err, &oe)
			if oe.Kind != iqkvs.KindTimeout || oe.Ambiguous != c.ambiguous || oe.Retry != c.retry {
				t.Errorf("kind %v ambiguous %v retry %v, want timeout %v %v", oe.Kind, oe.Ambiguous, oe.Retry, c.ambiguous, c.retry)
			}
		})
	}

	// A refusal the server made keeps its meaning when the context ended
	// meanwhile: the server's answer is the more precise.
	err := wrapError(canceled, testSpec(WriteAutocommit), iqkvs.OpSet, true, false,
		&ExecError{Phase: PhaseStatement, Err: &classErr{class: ClassConflict}})
	if !errors.Is(err, iqkvs.ErrConflict) || errors.Is(err, context.Canceled) {
		t.Errorf("a conflict after cancellation became %v", err)
	}
	// So does a refused handshake: the alert is the answer.
	err = wrapError(canceled, testSpec(WriteAutocommit), iqkvs.OpGet, false, false,
		&ExecError{Phase: PhaseAcquire, NotSent: true, Err: &classErr{class: ClassHandshake}})
	if !errors.Is(err, iqkvs.ErrInvalidArgument) || errors.Is(err, context.Canceled) {
		t.Errorf("a refused handshake after cancellation became %v", err)
	}
}

// TestARefusedHandshakeIsTheCoresToRecognise: a TLS exchange one end refused
// is ClassHandshake whatever the engine's classifier makes of the error around
// it, which for an alert inside a client library's connect error is an
// unavailable server. It is never retried, and whether it is ambiguous is the
// phase's to say: an alert can arrive after a statement was sent. A transport
// the sslmode refused keeps its own class and its text.
func TestARefusedHandshakeIsTheCoresToRecognise(t *testing.T) {
	alert := &net.OpError{Op: "remote error", Net: "tcp", Err: errors.New("tls: protocol version not supported")}
	spec := testSpec(WriteAutocommit)
	spec.Classify = func(error) Class { return ClassUnavailable }
	for _, c := range []struct {
		name      string
		err       error
		write     bool
		retry     iqkvs.RetryClass
		ambiguous bool
	}{
		{"a write whose connection the pool could not dial", &ExecError{Phase: PhaseAcquire, NotSent: true, Err: alert}, true, iqkvs.RetryNever, false},
		{"a read", &ExecError{Phase: PhaseStatement, Err: alert}, false, iqkvs.RetryNever, false},
		{"an autocommit write that was sent", &ExecError{Phase: PhaseStatement, Err: alert}, true, iqkvs.RetryUnsafe, true},
	} {
		err := wrapError(context.Background(), spec, iqkvs.OpSet, c.write, false, c.err)
		var oe *iqkvs.OpError
		errors.As(err, &oe)
		var ee *EngineError
		errors.As(err, &ee)
		switch {
		case oe == nil || ee == nil:
			t.Errorf("%s: %v carries no OpError or no EngineError", c.name, err)
		case ee.Class != ClassHandshake || oe.Kind != iqkvs.KindInvalid || !errors.Is(err, iqkvs.ErrInvalidArgument):
			t.Errorf("%s: class %v kind %v, want %v, invalid and ErrInvalidArgument", c.name, ee.Class, oe.Kind, ClassHandshake)
		case oe.Retry != c.retry || oe.Ambiguous != c.ambiguous:
			t.Errorf("%s: retry %v ambiguous %v, want %v %v", c.name, oe.Retry, oe.Ambiguous, c.retry, c.ambiguous)
		}
	}

	refusal := &TransportError{SSLMode: SSLRequire, Reason: "the TLS handshake failed"}
	err := wrapError(context.Background(), spec, iqkvs.OpOpen, false, false, errors.Join(refusal, alert))
	var ee *EngineError
	if !errors.As(err, &ee) || ee.Class != ClassAuth || !strings.Contains(err.Error(), refusal.Error()) {
		t.Errorf("a refusal at Open became %v", err)
	}
}

func TestAClosedStoreSaysSo(t *testing.T) {
	for _, class := range []Class{ClassInterrupted, ClassLockTimeout} {
		err := wrapError(context.Background(), testSpec(WriteImmediate), iqkvs.OpGet, false, true,
			&ExecError{Phase: PhaseStatement, Err: &classErr{class: class}})
		if !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("%v on a closed store: %v", class, err)
		}
	}
	err := wrapError(context.Background(), testSpec(WriteImmediate), iqkvs.OpGet, false, true,
		&ExecError{Phase: PhaseAcquire, NotSent: true, Err: iqkvs.ErrClosed})
	if !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("an acquire refused by a closed executor: %v", err)
	}
	// The same interrupt on an open store with a live context is not a
	// close and not a timeout.
	err = wrapError(context.Background(), testSpec(WriteImmediate), iqkvs.OpGet, false, false,
		&ExecError{Phase: PhaseStatement, Err: &classErr{class: ClassInterrupted}})
	if errors.Is(err, iqkvs.ErrClosed) || errors.Is(err, context.Canceled) {
		t.Errorf("an unexplained interrupt became %v", err)
	}
}

func TestAPanicIsCapacity(t *testing.T) {
	err := wrapError(context.Background(), testSpec(WriteImmediate), iqkvs.OpSet, true, false,
		&ExecError{Phase: PhaseStatement, Panic: true, InTxn: true, Err: errors.New("sqlite3: out of memory")})
	var oe *iqkvs.OpError
	errors.As(err, &oe)
	if !errors.Is(err, iqkvs.ErrCapacity) || oe.Ambiguous {
		t.Errorf("a recovered panic inside a transaction: %v", err)
	}
}

func TestAnOpErrorPassesThrough(t *testing.T) {
	own := &iqkvs.OpError{Operation: iqkvs.OpIncrement, Kind: iqkvs.KindInvalid, Err: iqkvs.ErrNotAnInteger}
	if got := wrapError(context.Background(), testSpec(WriteImmediate), iqkvs.OpSet, true, false, own); got != own { //nolint:errorlint // identity is the point: the error must not be rewrapped
		t.Errorf("the core's own error was rewrapped: %v", got)
	}
	if wrapError(context.Background(), testSpec(WriteImmediate), iqkvs.OpSet, true, false, nil) != nil {
		t.Error("nil became an error")
	}
}

func TestAnOpenFailureIsNeverAmbiguous(t *testing.T) {
	for _, class := range []Class{ClassIO, ClassUnavailable, ClassCapacity, ClassUnknown} {
		err := OpenError(context.Background(), testSpec(WriteAutocommit),
			&ExecError{Phase: PhaseCommit, Err: &classErr{class: class}})
		var oe *iqkvs.OpError
		ok := errors.As(err, &oe)
		if !ok || oe.Operation != iqkvs.OpOpen || oe.Ambiguous {
			t.Errorf("%v at Open: %v", class, err)
		}
	}
}
