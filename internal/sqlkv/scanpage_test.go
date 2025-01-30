package sqlkv_test

import (
	"bytes"
	"database/sql/driver"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"github.com/iqhive/iqkvs/internal/sqlkv/sqlkvtest/fakedb"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// pagedRow is one row of the table TestAScanPageHoldsAtMostItsBytes serves.
type pagedRow struct {
	key   string
	value []byte
}

// pagedTable is ten values of 1,000 bytes, one of 4,000, then two hundred of
// one byte, each value made of its key's bytes so that a value read for the
// wrong key shows.
func pagedTable() []pagedRow {
	var rows []pagedRow
	add := func(key string, size int) {
		rows = append(rows, pagedRow{key, bytes.Repeat([]byte(key), size/len(key)+1)[:size]})
	}
	for i := range 10 {
		add(fmt.Sprintf("a%03d", i), 1000)
	}
	add("b", 4000)
	for i := range 200 {
		add(fmt.Sprintf("c%03d", i), 1)
	}
	return rows
}

// TestAScanPageHoldsAtMostItsBytes holds a walk's pages to
// Tuning.ScanPageBytes, which every engine module sets from its
// configuration (sqlkvtest item 23, scan page): a page holds values of at
// most that many bytes in all, or one row whose value is larger, and the
// walk still yields every entry once, in order, with its own value. A page
// cut short by the bound makes the next page ask the server for no more rows
// than it held, and pages grow back once values are small, so a walk does
// not fall to a row a page.
func TestAScanPageHoldsAtMostItsBytes(t *testing.T) {
	const budget = 2500
	table := pagedTable()
	for _, e := range []sqlkv.Engine{sqlkv.EngineSQLite, sqlkv.EnginePostgres, sqlkv.EngineMySQL} {
		for _, dir := range []iqkvs.ScanDirection{iqkvs.Forward, iqkvs.Reverse} {
			t.Run(fmt.Sprintf("%v/reverse=%v", e, dir == iqkvs.Reverse), func(t *testing.T) {
				var (
					mu     sync.Mutex
					limits []int64
				)
				fs := newFakeStore(t, e, fakedb.Options{ReplaySafe: true, Script: func(c *fakedb.Call) fakedb.Result {
					if !strings.HasPrefix(c.Name, "scan_") {
						return fakedb.Result{Affected: 1}
					}
					lo, _ := c.Arg(int(sqlkv.ParamLo)).([]byte)
					hi, bounded := c.Arg(int(sqlkv.ParamHi)).([]byte)
					limit, _ := c.Arg(int(sqlkv.ParamLimit)).(int64)
					mu.Lock()
					limits = append(limits, limit)
					mu.Unlock()
					var out [][]driver.Value
					for i := range table {
						r := table[i]
						if strings.Contains(c.Name, "_rev") {
							r = table[len(table)-1-i]
						}
						if r.key < string(lo) || (bounded && r.key >= string(hi)) {
							continue
						}
						if int64(len(out)) == limit {
							break
						}
						out = append(out, []driver.Value{[]byte(r.key), r.value, int64(1), int64(1), nil})
					}
					return fakedb.Result{Rows: out}
				}}, func(o *sqlkv.Options) { o.Tuning.ScanPageBytes = budget })

				queries := func() int {
					mu.Lock()
					defer mu.Unlock()
					return len(limits)
				}
				// pages groups the entries by the query that read them: a
				// page is read whole before any of it is yielded.
				var pages [][]iqkvs.ScanEntry
				for entry, err := range fs.Scan(testutil.CleanupContext(t), iqkvs.ScanOptions{Unbounded: true, Values: true, Direction: dir}) {
					if err != nil {
						t.Fatal(err)
					}
					if n := queries(); len(pages) < n {
						pages = append(pages, make([][]iqkvs.ScanEntry, n-len(pages))...)
					}
					pages[len(pages)-1] = append(pages[len(pages)-1], entry)
				}

				want := slices.Clone(table)
				if dir == iqkvs.Reverse {
					slices.Reverse(want)
				}
				var got []iqkvs.ScanEntry
				for i, page := range pages {
					size := 0
					for _, e := range page {
						size += len(e.Value)
					}
					if size > budget && len(page) > 1 {
						t.Errorf("page %d holds %d values of %d bytes in all; the bound is %d", i, len(page), size, budget)
					}
					got = append(got, page...)
				}
				if len(got) != len(want) {
					t.Fatalf("the walk yielded %d entries; the table holds %d", len(got), len(want))
				}
				for i, e := range got {
					if e.Key != want[i].key || !bytes.Equal(e.Value, want[i].value) {
						t.Fatalf("entry %d is %q with %d bytes; want %q with its own %d", i, e.Key, len(e.Value), want[i].key, len(want[i].value))
					}
				}
				mu.Lock()
				asked := slices.Clone(limits)
				mu.Unlock()
				if len(asked) > 1 && len(pages[0]) > 0 && asked[1] > int64(len(pages[0])) {
					t.Errorf("the first page, cut by its bound at %d rows, was followed by one asking for %d", len(pages[0]), asked[1])
				}
				if len(asked) > 40 {
					t.Errorf("the walk took %d pages for %d rows: pages did not grow back once values were small", len(asked), len(table))
				}
			})
		}
	}
}

// TestAWalkOfKeysIsNotBoundByBytes: a walk of keys carries no values, so
// ScanPageBytes leaves its pages at their rows.
func TestAWalkOfKeysIsNotBoundByBytes(t *testing.T) {
	table := pagedTable()
	var (
		mu      sync.Mutex
		queries int
	)
	fs := newFakeStore(t, sqlkv.EngineSQLite, fakedb.Options{ReplaySafe: true, Script: func(c *fakedb.Call) fakedb.Result {
		if !strings.HasPrefix(c.Name, "keys_") {
			return fakedb.Result{Affected: 1}
		}
		mu.Lock()
		queries++
		mu.Unlock()
		lo, _ := c.Arg(int(sqlkv.ParamLo)).([]byte)
		limit, _ := c.Arg(int(sqlkv.ParamLimit)).(int64)
		var out [][]driver.Value
		for _, r := range table {
			if r.key >= string(lo) && int64(len(out)) < limit {
				out = append(out, []driver.Value{[]byte(r.key), int64(1), int64(1), nil})
			}
		}
		return fakedb.Result{Rows: out}
	}}, func(o *sqlkv.Options) { o.Tuning.ScanPageBytes = 1 })
	n := 0
	for _, err := range fs.Keys(testutil.CleanupContext(t), iqkvs.ScanOptions{Unbounded: true}) {
		if err != nil {
			t.Fatal(err)
		}
		n++
	}
	if n != len(table) || queries != 1 {
		t.Errorf("a walk of %d keys yielded %d in %d pages; want them all in one", len(table), n, queries)
	}
}
