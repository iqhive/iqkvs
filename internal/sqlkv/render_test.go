package sqlkv

import (
	"errors"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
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
