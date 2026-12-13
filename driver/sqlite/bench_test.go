package sqlite_test

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ncruces/go-sqlite3"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/sqlite"
)

// BenchmarkAgainstNcruces runs the store and ncruces' own connection, with
// prepared statements and the store's pragmas (WAL, synchronous FULL), doing
// the least the same operation needs, over the same table shape. The raw arm
// checks no deadline and keeps no version beyond a counter, and writes in
// autocommit, so the difference is what the store's semantics cost.
func BenchmarkAgainstNcruces(b *testing.B) {
	ctx := b.Context()
	s := open(b, nil)
	rawPath := filepath.Join(b.TempDir(), "raw.db")
	conn, err := sqlite3.Open(rawPath)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = conn.Close() })
	ddl, err := sqlite.DDL(sqlite.Config{Table: "raw"})
	if err != nil {
		b.Fatal(err)
	}
	for _, q := range append([]string{"PRAGMA journal_mode = WAL", "PRAGMA synchronous = FULL"}, ddl...) {
		if err := conn.Exec(q); err != nil {
			b.Fatal(err)
		}
	}
	prep := func(q string) *sqlite3.Stmt {
		st, _, err := conn.Prepare(q)
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { _ = st.Close() })
		return st
	}
	run := func(st *sqlite3.Stmt, args ...any) {
		for i, a := range args {
			var err error
			switch a := a.(type) {
			case []byte:
				err = st.BindBlob(i+1, a)
			case int64:
				err = st.BindInt64(i+1, a)
			}
			if err != nil {
				b.Fatal(err)
			}
		}
		for st.Step() {
		}
		if err := st.Reset(); err != nil {
			b.Fatal(err)
		}
	}
	keys := make([]string, 100)
	ins := prep(`INSERT INTO raw (k, v, life, ver) VALUES (?, ?, 1, 1)`)
	for i := range keys {
		keys[i] = fmt.Sprintf("k%03d", i)
		if err := s.Set(ctx, keys[i], []byte("value")); err != nil {
			b.Fatal(err)
		}
		run(ins, []byte(keys[i]), []byte("value"))
	}
	get := prep(`SELECT v FROM raw WHERE k = ?`)
	set := prep(`INSERT INTO raw (k, v, life, ver) VALUES (?, ?, 1, 1) ON CONFLICT (k) DO UPDATE SET ver = ver + 1, v = excluded.v`)
	cas := prep(`UPDATE raw SET ver = ver + 1, v = ? WHERE k = ? AND ver = ?`)
	incr := prep(`INSERT INTO raw (k, v, life, ver) VALUES (?, CAST('1' AS BLOB), 1, 1) ON CONFLICT (k) DO UPDATE ` +
		`SET ver = ver + 1, v = CAST(CAST(CAST(CAST(v AS TEXT) AS INTEGER) + 1 AS TEXT) AS BLOB) RETURNING v`)
	scan := prep(`SELECT k, v FROM raw WHERE k >= ? AND k < ? ORDER BY k LIMIT 100`)
	many := prep(`SELECT k, v FROM raw WHERE k IN (?` + strings.Repeat(", ?", 99) + `)`)
	bkeys := make([]any, len(keys))
	for i, k := range keys {
		bkeys[i] = []byte(k)
	}

	b.Run("Get/store", func(b *testing.B) {
		for b.Loop() {
			if _, _, err := s.Get(ctx, "k042"); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Get/raw", func(b *testing.B) {
		var v []byte
		for b.Loop() {
			_ = get.BindBlob(1, []byte("k042"))
			if !get.Step() {
				b.Fatal(get.Err())
			}
			v = get.ColumnBlob(0, v[:0])
			if err := get.Reset(); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Set/store", func(b *testing.B) {
		for b.Loop() {
			if err := s.Set(ctx, "k042", []byte("value")); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Set/raw", func(b *testing.B) {
		for b.Loop() {
			run(set, []byte("k042"), []byte("value"))
		}
	})
	b.Run("CAS/store", func(b *testing.B) {
		vv, _, err := s.GetVersioned(ctx, "k042")
		if err != nil {
			b.Fatal(err)
		}
		ver := vv.Version
		for b.Loop() {
			ok, next, err := s.CompareAndSwap(ctx, "k042", ver, []byte("value"), iqkvs.WriteOptions{})
			if err != nil || !ok {
				b.Fatal(ok, err)
			}
			ver = next
		}
	})
	b.Run("CAS/raw", func(b *testing.B) {
		vs := prep(`SELECT ver FROM raw WHERE k = ?`)
		_ = vs.BindBlob(1, []byte("k042"))
		vs.Step()
		ver := vs.ColumnInt64(0)
		_ = vs.Reset()
		for b.Loop() {
			run(cas, []byte("value"), []byte("k042"), ver)
			if conn.Changes() != 1 {
				b.Fatal(conn.Changes())
			}
			ver++
		}
	})
	b.Run("Increment/store", func(b *testing.B) {
		for b.Loop() {
			if _, err := s.Increment(ctx, "counter", 1, 0); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Increment/raw", func(b *testing.B) {
		for b.Loop() {
			run(incr, []byte("counter"))
		}
	})
	b.Run("Scan100/store", func(b *testing.B) {
		for b.Loop() {
			n := 0
			for _, err := range s.Scan(ctx, iqkvs.ScanOptions{Prefix: "k", Limit: 100, Values: true}) {
				if err != nil {
					b.Fatal(err)
				}
				n++
			}
			if n != 100 {
				b.Fatal(n)
			}
		}
	})
	b.Run("Scan100/raw", func(b *testing.B) {
		for b.Loop() {
			_ = scan.BindBlob(1, []byte("k"))
			_ = scan.BindBlob(2, []byte("l"))
			n := 0
			for scan.Step() {
				_ = scan.ColumnBlob(0, nil)
				_ = scan.ColumnBlob(1, nil)
				n++
			}
			if err := scan.Reset(); err != nil || n != 100 {
				b.Fatal(err, n)
			}
		}
	})
	b.Run("GetMany100/store", func(b *testing.B) {
		var dst []iqkvs.GetResult
		for b.Loop() {
			var err error
			if dst, err = s.GetMany(ctx, keys, dst[:0]); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("GetMany100/raw", func(b *testing.B) {
		for b.Loop() {
			for i, k := range bkeys {
				_ = many.BindBlob(i+1, k.([]byte))
			}
			n := 0
			for many.Step() {
				_ = many.ColumnBlob(0, nil)
				_ = many.ColumnBlob(1, nil)
				n++
			}
			if err := many.Reset(); err != nil || n != 100 {
				b.Fatal(err, n)
			}
		}
	})
	// Swap, GetAndTouch, Txn and the atomic batches, each against the least
	// the raw connection does for the same: Swap reads the row and upserts in
	// one BEGIN IMMEDIATE; GetAndTouch is one UPDATE returning the value; Txn
	// is a BEGIN IMMEDIATE that reads one key and writes another;
	// AtomicSetMany a BEGIN IMMEDIATE of 100 upserts; AtomicDeleteMany a
	// BEGIN IMMEDIATE of one DELETE ... IN. The deletes put their rows back
	// first with the timer stopped.
	inTx := func(b *testing.B, fn func()) {
		b.Helper()
		if err := conn.Exec("BEGIN IMMEDIATE"); err != nil {
			b.Fatal(err)
		}
		fn()
		if err := conn.Exec("COMMIT"); err != nil {
			b.Fatal(err)
		}
	}
	touch := prep(`UPDATE raw SET ver = ver + 1, exp = ? WHERE k = ? RETURNING v`)
	delMany := prep(`DELETE FROM raw WHERE k IN (?` + strings.Repeat(", ?", 99) + `)`)
	b.Run("Swap/store", func(b *testing.B) {
		for b.Loop() {
			if _, found, err := s.Swap(ctx, "k042", []byte("value"), iqkvs.WriteOptions{}); err != nil || !found {
				b.Fatal(found, err)
			}
		}
	})
	b.Run("Swap/raw", func(b *testing.B) {
		var old []byte
		for b.Loop() {
			inTx(b, func() {
				_ = get.BindBlob(1, []byte("k042"))
				if !get.Step() {
					b.Fatal(get.Err())
				}
				old = get.ColumnBlob(0, old[:0])
				if err := get.Reset(); err != nil {
					b.Fatal(err)
				}
				run(set, []byte("k042"), []byte("value"))
			})
		}
	})
	b.Run("GetAndTouch/store", func(b *testing.B) {
		for b.Loop() {
			if _, found, err := s.GetAndTouch(ctx, "k042", time.Hour); err != nil || !found {
				b.Fatal(found, err)
			}
		}
	})
	b.Run("GetAndTouch/raw", func(b *testing.B) {
		for b.Loop() {
			run(touch, time.Now().Add(time.Hour).UnixMilli(), []byte("k042"))
		}
	})
	b.Run("Txn/store", func(b *testing.B) {
		for b.Loop() {
			err := s.Txn(ctx, func(tx iqkvs.Tx) error {
				if _, _, err := tx.Get("k042"); err != nil {
					return err
				}
				return tx.Set("k043", []byte("value"), iqkvs.WriteOptions{})
			})
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Txn/raw", func(b *testing.B) {
		for b.Loop() {
			inTx(b, func() {
				run(get, []byte("k042"))
				run(set, []byte("k043"), []byte("value"))
			})
		}
	})
	items := make([]iqkvs.SetItem, len(keys))
	for i, k := range keys {
		items[i] = iqkvs.SetItem{Key: k, Value: []byte("value")}
	}
	setAll := func() {
		for _, k := range bkeys {
			run(set, k.([]byte), []byte("value"))
		}
	}
	b.Run("AtomicSetMany100/store", func(b *testing.B) {
		for b.Loop() {
			if err := s.AtomicSetMany(ctx, items); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("AtomicSetMany100/raw", func(b *testing.B) {
		for b.Loop() {
			inTx(b, setAll)
		}
	})
	b.Run("AtomicDeleteMany100/store", func(b *testing.B) {
		for range b.N {
			b.StopTimer()
			if err := s.SetMany(ctx, items); err != nil {
				b.Fatal(err)
			}
			b.StartTimer()
			if err := s.AtomicDeleteMany(ctx, keys); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("AtomicDeleteMany100/raw", func(b *testing.B) {
		for range b.N {
			b.StopTimer()
			inTx(b, setAll)
			b.StartTimer()
			inTx(b, func() {
				run(delMany, bkeys...)
				if conn.Changes() != 100 {
					b.Fatal(conn.Changes())
				}
			})
		}
	})
	// The rows the deletes took are put back for the cells after them.
	if err := s.SetMany(ctx, items); err != nil {
		b.Fatal(err)
	}
	inTx(b, setAll)
	// Sweep removes 100 rows lapsed long ago, which each iteration inserts
	// first with the timer stopped, through the store and with the least
	// statement that bounds a delete on SQLite.
	lapsed := func(b *testing.B, c *sqlite3.Conn, table string) {
		b.Helper()
		b.StopTimer()
		q := `INSERT INTO "` + table + `" (k, v, life, ver, exp) VALUES (?, x'78', 1, 1, 1)` + strings.Repeat(`, (?, x'78', 1, 1, 1)`, 99)
		st, _, err := c.Prepare(q)
		if err != nil {
			b.Fatal(err)
		}
		for i := range 100 {
			_ = st.BindBlob(i+1, []byte(fmt.Sprintf("z%03d", i)))
		}
		if err := st.Exec(); err != nil {
			b.Fatal(err)
		}
		_ = st.Close()
		b.StartTimer()
	}
	side, err := sqlite3.Open(s.Path())
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = side.Close() })
	_ = side.BusyTimeout(5 * time.Second)
	// The raw arm's rows come from a connection of their own too, so that
	// both arms pay for another connection's writes to their file.
	rawSide, err := sqlite3.Open(rawPath)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = rawSide.Close() })
	_ = rawSide.BusyTimeout(5 * time.Second)
	sweep := prep(`DELETE FROM raw WHERE k IN (SELECT k FROM raw WHERE exp <= ? ORDER BY exp LIMIT 100)`)
	b.Run("Sweep100/store", func(b *testing.B) {
		for range b.N {
			lapsed(b, side, sqlite.DefaultTable)
			if n, err := s.Sweep(ctx, 100); err != nil || n != 100 {
				b.Fatal(n, err)
			}
		}
	})
	b.Run("Sweep100/raw", func(b *testing.B) {
		for range b.N {
			lapsed(b, rawSide, "raw")
			run(sweep, time.Now().UnixMilli())
			if conn.Changes() != 100 {
				b.Fatal(conn.Changes())
			}
		}
	})
}
