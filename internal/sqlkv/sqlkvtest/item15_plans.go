package sqlkvtest

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/stringutil"
)

// item15Plans is item 15: every statement's plan uses the primary key or
// the expiry index.
//
// Hooks.Explain returns the engine's plan for every statement the store
// renders, by catalogue name, planned with sample arguments over the store's
// own table: SQLite's EXPLAIN QUERY PLAN, one detail per line; PostgreSQL's
// EXPLAIN (FORMAT JSON) with sequential scans priced out, so that a plan
// still holding one has no index path at all; and MySQL's tabular EXPLAIN
// (FORMAT=TRADITIONAL, which MySQL 9 does not default to), one
// "select_type=… table=… type=… key=… extra=…" line per row. A
// statement may not read the table whole, read an index whole, or sort what
// an index could have delivered in order: each is a statement whose cost
// grows with the table rather than with what it touches. The statements
// that read every live row by design, Len, Bytes and Clear, are exempt.
func item15Plans(t *testing.T, s Subject) {
	if s.Hooks.Explain == nil {
		t.Skip("item 15: the subject supplies no Explain hook")
	}
	st, _ := s.open(t)
	plans := s.Hooks.Explain(t, st)
	if len(plans) == 0 {
		t.Fatal("item 15: the hook explained no statement")
	}
	exempt := map[string]bool{"len": true, "clear": true, "ping": true, "clock": true}
	// A statement over a batch's keys may sort the rows it found, to lock
	// them in key order: the sort is over the batch, not the table.
	sorts := map[string]bool{"txn_lock": true, "get_many_array": true, "delete_many_array": true}
	names := make([]string, 0, len(plans))
	for name := range plans {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		t.Logf("item 15: %s: %s", name, strings.ReplaceAll(plans[name], "\n", " | "))
		base, _, _ := strings.Cut(name, "@")
		if exempt[base] {
			continue
		}
		for _, v := range PlanViolations(s.Engine, plans[name]) {
			if sorts[base] && strings.HasPrefix(v, sortViolation) {
				continue
			}
			t.Errorf("item 15: %s: %s", name, v)
		}
	}
	for _, need := range []string{"get", "set", "delete", "sweep", "scan_fwd", "delete_range"} {
		if _, ok := plans[need]; !ok {
			t.Errorf("item 15: the hook did not explain %s", need)
		}
	}
}

// PlanViolations reads an engine's plan for one statement and returns what
// in it reads more than the statement touches: a full scan of a table, a
// full scan of an index, or a sort an index would have spared. The plan is
// in the form Hooks.Explain documents.
func PlanViolations(e sqlkv.Engine, plan string) []string {
	var out []string
	switch e {
	case sqlkv.EngineSQLite:
		for line := range stringutil.SplitSeq(plan, "\n") {
			line = strings.TrimSpace(line)
			switch {
			case strings.HasPrefix(line, "SCAN ") && line != "SCAN CONSTANT ROW":
				out = append(out, "reads the whole of a table or index: "+line)
			case strings.Contains(line, "USE TEMP B-TREE"):
				out = append(out, sortViolation+": "+line)
			}
		}
	case sqlkv.EnginePostgres:
		var doc []struct {
			Plan pgNode `json:"Plan"`
		}
		if err := json.Unmarshal([]byte(plan), &doc); err != nil || len(doc) == 0 {
			return []string{fmt.Sprintf("the plan is not EXPLAIN's JSON: %v", err)}
		}
		doc[0].Plan.walk(func(n *pgNode) {
			switch n.NodeType {
			case "Seq Scan":
				out = append(out, "reads the whole of "+n.Relation+", with sequential scans priced out")
			case "Index Scan", "Index Only Scan", "Bitmap Index Scan":
				if n.IndexCond == "" {
					out = append(out, "reads the whole of index "+n.Index)
				}
			case "Sort", "Incremental Sort":
				out = append(out, sortViolation)
			}
		})
	case sqlkv.EngineMySQL:
		if strings.TrimSpace(plan) == "" {
			// MySQL explains every statement, an INSERT included, in at
			// least one row; a plan with none is a statement nobody
			// explained.
			return []string{"the plan is empty"}
		}
		for line := range stringutil.SplitSeq(plan, "\n") {
			if strings.TrimSpace(line) == "" {
				continue
			}
			f := map[string]string{}
			for field := range stringutil.FieldsSeq(line) {
				k, v, _ := strings.Cut(field, "=")
				f[k] = v
			}
			switch f["table"] {
			case "":
				// Every row of the tabular form names a table, or NULL for
				// a row that reads none; a row with no table at all is a
				// plan in another form (MySQL 9's TREE), and reading it as
				// nothing would hold the statement to nothing.
				out = append(out, "the plan is not EXPLAIN's tabular form: "+line)
				continue
			case "NULL":
				continue
			}
			switch f["select_type"] {
			case "INSERT", "REPLACE":
				// An INSERT reads nothing; its key check is the primary key's.
				continue
			}
			switch {
			case f["type"] == "ALL":
				out = append(out, "reads the whole of "+f["table"]+": "+line)
			case f["type"] == "index":
				out = append(out, "reads the whole of index "+f["key"]+": "+line)
			case strings.Contains(f["extra"], "filesort"):
				out = append(out, sortViolation+": "+line)
			}
		}
	}
	return out
}

// sortViolation begins the violation of a plan that sorts rather than read
// an index in order.
const sortViolation = "sorts rather than read an index in order"

// pgNode is one node of PostgreSQL's JSON plan.
type pgNode struct {
	NodeType  string   `json:"Node Type"`
	Relation  string   `json:"Relation Name"`
	Index     string   `json:"Index Name"`
	IndexCond string   `json:"Index Cond"`
	Plans     []pgNode `json:"Plans"`
}

// walk visits the node and every node under it.
func (n *pgNode) walk(fn func(*pgNode)) {
	fn(n)
	for i := range n.Plans {
		n.Plans[i].walk(fn)
	}
}

// ExplainArgs returns sample arguments for a rendered statement, one per
// placeholder in placeholder order, from sample's value for each parameter:
// what a hook binds to plan a statement it does not run.
func ExplainArgs(r *sqlkv.Rendered, sample func(p sqlkv.Param) any) []any {
	args := make([]any, r.NumParams())
	for _, p := range sqlkv.Params() {
		for _, pos := range r.Occurrences(p) {
			args[pos-1] = sample(p)
		}
	}
	return args
}

// ExplainSample is a value for each parameter that plans as a real call's
// would: a key, a range of keys, a small limit, and, where now is bound, the
// clock as SQLite binds it or NULL for the server's clock (now).
func ExplainSample(p sqlkv.Param, now any) any {
	switch p {
	case sqlkv.ParamKey, sqlkv.ParamValue, sqlkv.ParamOld, sqlkv.ParamLo, sqlkv.ParamAfter:
		return []byte("item15-a")
	case sqlkv.ParamHi:
		return []byte("item15-b")
	case sqlkv.ParamNow:
		return now
	case sqlkv.ParamLimit:
		return int64(10)
	case sqlkv.ParamTTL:
		return int64(60000)
	case sqlkv.ParamBytes:
		return int64(1 << 20)
	case sqlkv.ParamKeys:
		return [][]byte{[]byte("item15-a"), []byte("item15-b")}
	case sqlkv.ParamValues:
		return [][]byte{[]byte("a"), []byte("b")}
	case sqlkv.ParamTTLs, sqlkv.ParamLives:
		return []int64{1, 2}
	default:
		// life, ver, off, delta, expmode, grace: a small integer.
		return int64(1)
	}
}
