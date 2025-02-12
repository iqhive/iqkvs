package mysql_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/mysql"
)

// BenchmarkAgainstGoSQLDriver runs the store and go-sql-driver's own pool
// with prepared statements, doing the least the same operation needs, over
// the same table shape, against the server IQKVS_MYSQL_ADDR names. The raw
// arm checks no deadline and keeps no version beyond a counter.
func BenchmarkAgainstGoSQLDriver(b *testing.B) {
	addr := os.Getenv("IQKVS_MYSQL_ADDR")
	if os.Getenv("IQKVS_IT") == "" || addr == "" {
		b.Skip("set IQKVS_IT=1 and IQKVS_MYSQL_ADDR")
	}
	ctx := context.Background()
	s := open(b, addr, mysql.FlavourMySQL, nil)
	rawTable := "`" + provision(b, addr, mysql.FlavourMySQL) + "`"
	db := rawPool(b, addr, nil)
	db.SetMaxIdleConns(16)
	prep := func(q string) *sql.Stmt {
		st, err := db.PrepareContext(ctx, strings.ReplaceAll(q, "{T}", rawTable))
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { _ = st.Close() })
		return st
	}
	keys := make([]string, 100)
	args := make([]any, 100)
	ins := prep(`INSERT INTO {T} (k, v, life, ver) VALUES (?, ?, 1, 1)`)
	for i := range keys {
		keys[i] = fmt.Sprintf("k%03d", i)
		args[i] = []byte(keys[i])
		if err := s.Set(ctx, keys[i], []byte("value")); err != nil {
			b.Fatal(err)
		}
		if _, err := ins.ExecContext(ctx, []byte(keys[i]), []byte("value")); err != nil {
			b.Fatal(err)
		}
	}
	get := prep(`SELECT v FROM {T} WHERE k = ?`)
	set := prep(`INSERT INTO {T} (k, v, life, ver) VALUES (?, ?, 1, 1) ON DUPLICATE KEY UPDATE ver = ver + 1, v = VALUES(v)`)
	cas := prep(`UPDATE {T} SET ver = ver + 1, v = ? WHERE k = ? AND ver = ?`)
	incr := prep(`INSERT INTO {T} (k, v, life, ver) VALUES (?, '1', 1, 1) ON DUPLICATE KEY UPDATE ver = ver + 1, v = CAST(CAST(v AS SIGNED) + 1 AS CHAR)`)
	scan := prep(`SELECT k, v FROM {T} WHERE k >= ? AND k < ? ORDER BY k LIMIT 100`)
	many := prep(`SELECT k, v FROM {T} WHERE k IN (?` + strings.Repeat(", ?", 99) + `)`)

	b.Run("Get/store", func(b *testing.B) {
		b.ResetTimer()
		for iteration := 0; iteration < b.N; iteration++ {
			if _, _, err := s.Get(ctx, "k042"); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Get/raw", func(b *testing.B) {
		var v []byte
		b.ResetTimer()
		for iteration2 := 0; iteration2 < b.N; iteration2++ {
			if err := get.QueryRowContext(ctx, []byte("k042")).Scan(&v); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Set/store", func(b *testing.B) {
		b.ResetTimer()
		for iteration3 := 0; iteration3 < b.N; iteration3++ {
			if err := s.Set(ctx, "k042", []byte("value")); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Set/raw", func(b *testing.B) {
		b.ResetTimer()
		for iteration4 := 0; iteration4 < b.N; iteration4++ {
			if _, err := set.ExecContext(ctx, []byte("k042"), []byte("value")); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("CAS/store", func(b *testing.B) {
		vv, _, err := s.GetVersioned(ctx, "k042")
		if err != nil {
			b.Fatal(err)
		}
		ver := vv.Version
		b.ResetTimer()
		for iteration5 := 0; iteration5 < b.N; iteration5++ {
			ok, next, err := s.CompareAndSwap(ctx, "k042", ver, []byte("value"), iqkvs.WriteOptions{})
			if err != nil || !ok {
				b.Fatal(ok, err)
			}
			ver = next
		}
	})
	b.Run("CAS/raw", func(b *testing.B) {
		var ver int64
		if err := db.QueryRowContext(ctx, "SELECT ver FROM "+rawTable+" WHERE k = ?", []byte("k042")).Scan(&ver); err != nil {
			b.Fatal(err)
		}
		b.ResetTimer()
		for iteration6 := 0; iteration6 < b.N; iteration6++ {
			res, err := cas.ExecContext(ctx, []byte("value"), []byte("k042"), ver)
			if err != nil {
				b.Fatal(err)
			}
			if n, _ := res.RowsAffected(); n != 1 {
				b.Fatal(n)
			}
			ver++
		}
	})
	b.Run("Increment/store", func(b *testing.B) {
		b.ResetTimer()
		for iteration7 := 0; iteration7 < b.N; iteration7++ {
			if _, err := s.Increment(ctx, "counter", 1, 0); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Increment/raw", func(b *testing.B) {
		b.ResetTimer()
		for iteration8 := 0; iteration8 < b.N; iteration8++ {
			if _, err := incr.ExecContext(ctx, []byte("counter")); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Scan100/store", func(b *testing.B) {
		b.ResetTimer()
		for iteration9 := 0; iteration9 < b.N; iteration9++ {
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
		b.ResetTimer()
		for iteration10 := 0; iteration10 < b.N; iteration10++ {
			rows, err := scan.QueryContext(ctx, []byte("k"), []byte("l"))
			if err != nil {
				b.Fatal(err)
			}
			n := 0
			for rows.Next() {
				var k, v []byte
				if err := rows.Scan(&k, &v); err != nil {
					b.Fatal(err)
				}
				n++
			}
			if rows.Err() != nil || n != 100 {
				b.Fatal(rows.Err(), n)
			}
		}
	})
	b.Run("GetMany100/store", func(b *testing.B) {
		var dst []iqkvs.GetResult
		b.ResetTimer()
		for iteration11 := 0; iteration11 < b.N; iteration11++ {
			var err error
			if dst, err = s.GetMany(ctx, keys, dst); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("GetMany100/raw", func(b *testing.B) {
		b.ResetTimer()
		for iteration12 := 0; iteration12 < b.N; iteration12++ {
			rows, err := many.QueryContext(ctx, args...)
			if err != nil {
				b.Fatal(err)
			}
			n := 0
			for rows.Next() {
				var k, v []byte
				if err := rows.Scan(&k, &v); err != nil {
					b.Fatal(err)
				}
				n++
			}
			if rows.Err() != nil || n != 100 {
				b.Fatal(rows.Err(), n)
			}
		}
	})
	// Swap, GetAndTouch, Txn and the atomic batches, each against the least
	// the raw pool does for the same: Swap reads the row under FOR UPDATE and
	// upserts in one READ COMMITTED transaction; GetAndTouch updates the row
	// and reads it in one; Txn is a REPEATABLE READ transaction that reads one
	// key under FOR UPDATE and writes another; AtomicSetMany one multi-row
	// upsert; AtomicDeleteMany one DELETE ... IN in a REPEATABLE READ
	// transaction. The deletes put their rows back first with the timer
	// stopped.
	inTx := func(b *testing.B, level sql.IsolationLevel, fn func(tx *sql.Tx) error) {
		b.Helper()
		tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: level})
		if err != nil {
			b.Fatal(err)
		}
		if err := fn(tx); err != nil {
			_ = tx.Rollback()
			b.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			b.Fatal(err)
		}
	}
	lock := prep(`SELECT v FROM {T} WHERE k = ? FOR UPDATE`)
	touch := prep(`UPDATE {T} SET ver = ver + 1, exp = ? WHERE k = ?`)
	b.Run("Swap/store", func(b *testing.B) {
		b.ResetTimer()
		for iteration13 := 0; iteration13 < b.N; iteration13++ {
			if _, found, err := s.Swap(ctx, "k042", []byte("value"), iqkvs.WriteOptions{}); err != nil || !found {
				b.Fatal(found, err)
			}
		}
	})
	b.Run("Swap/raw", func(b *testing.B) {
		var old []byte
		b.ResetTimer()
		for iteration14 := 0; iteration14 < b.N; iteration14++ {
			inTx(b, sql.LevelReadCommitted, func(tx *sql.Tx) error {
				if err := tx.StmtContext(ctx, lock).QueryRowContext(ctx, []byte("k042")).Scan(&old); err != nil {
					return err
				}
				_, err := tx.StmtContext(ctx, set).ExecContext(ctx, []byte("k042"), []byte("value"))
				return err
			})
		}
	})
	b.Run("GetAndTouch/store", func(b *testing.B) {
		b.ResetTimer()
		for iteration15 := 0; iteration15 < b.N; iteration15++ {
			if _, found, err := s.GetAndTouch(ctx, "k042", time.Hour); err != nil || !found {
				b.Fatal(found, err)
			}
		}
	})
	b.Run("GetAndTouch/raw", func(b *testing.B) {
		var v []byte
		b.ResetTimer()
		for iteration16 := 0; iteration16 < b.N; iteration16++ {
			inTx(b, sql.LevelReadCommitted, func(tx *sql.Tx) error {
				if _, err := tx.StmtContext(ctx, touch).ExecContext(ctx, time.Now().Add(time.Hour).UnixMilli(), []byte("k042")); err != nil {
					return err
				}
				return tx.StmtContext(ctx, get).QueryRowContext(ctx, []byte("k042")).Scan(&v)
			})
		}
	})
	b.Run("Txn/store", func(b *testing.B) {
		b.ResetTimer()
		for iteration17 := 0; iteration17 < b.N; iteration17++ {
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
		var v []byte
		b.ResetTimer()
		for iteration18 := 0; iteration18 < b.N; iteration18++ {
			inTx(b, sql.LevelRepeatableRead, func(tx *sql.Tx) error {
				if err := tx.StmtContext(ctx, lock).QueryRowContext(ctx, []byte("k042")).Scan(&v); err != nil {
					return err
				}
				_, err := tx.StmtContext(ctx, set).ExecContext(ctx, []byte("k043"), []byte("value"))
				return err
			})
		}
	})
	items := make([]iqkvs.SetItem, len(keys))
	pairs := make([]any, 0, 2*len(keys))
	for i, k := range keys {
		items[i] = iqkvs.SetItem{Key: k, Value: []byte("value")}
		pairs = append(pairs, []byte(k), []byte("value"))
	}
	setMany := prep(`INSERT INTO {T} (k, v, life, ver) VALUES (?, ?, 1, 1)` + strings.Repeat(`, (?, ?, 1, 1)`, 99) +
		` ON DUPLICATE KEY UPDATE ver = ver + 1, v = VALUES(v)`)
	delMany := prep(`DELETE FROM {T} WHERE k IN (?` + strings.Repeat(", ?", 99) + `)`)
	b.Run("AtomicSetMany100/store", func(b *testing.B) {
		b.ResetTimer()
		for iteration19 := 0; iteration19 < b.N; iteration19++ {
			if err := s.AtomicSetMany(ctx, items); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("AtomicSetMany100/raw", func(b *testing.B) {
		b.ResetTimer()
		for iteration20 := 0; iteration20 < b.N; iteration20++ {
			if _, err := setMany.ExecContext(ctx, pairs...); err != nil {
				b.Fatal(err)
			}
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
			if _, err := setMany.ExecContext(ctx, pairs...); err != nil {
				b.Fatal(err)
			}
			b.StartTimer()
			inTx(b, sql.LevelRepeatableRead, func(tx *sql.Tx) error {
				res, err := tx.StmtContext(ctx, delMany).ExecContext(ctx, args...)
				if err == nil {
					if n, _ := res.RowsAffected(); n != 100 {
						err = fmt.Errorf("deleted %d rows", n)
					}
				}
				return err
			})
		}
	})
	// The rows the deletes took are put back for the cells after them.
	if err := s.SetMany(ctx, items); err != nil {
		b.Fatal(err)
	}
	if _, err := setMany.ExecContext(ctx, pairs...); err != nil {
		b.Fatal(err)
	}
	// Sweep removes 100 rows lapsed long ago, which each iteration inserts
	// first with the timer stopped, through the store and with the least
	// statement that bounds a delete on MySQL.
	lapsed := func(b *testing.B, table string) {
		b.Helper()
		b.StopTimer()
		q := "INSERT INTO `" + table + "` (k, v, life, ver, exp) VALUES (?, 'x', 1, 1, 1)" + strings.Repeat(", (?, 'x', 1, 1, 1)", 99)
		zs := make([]any, 100)
		for i := range zs {
			zs[i] = []byte(fmt.Sprintf("z%03d", i))
		}
		if _, err := db.ExecContext(ctx, q, zs...); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
	}
	storeTable, _ := tables.Load(s)
	sweep := prep(`DELETE FROM {T} WHERE exp <= ? ORDER BY exp LIMIT 100`)
	b.Run("Sweep100/store", func(b *testing.B) {
		for range b.N {
			lapsed(b, storeTable.(string))
			if n, err := s.Sweep(ctx, 100); err != nil || n != 100 {
				b.Fatal(n, err)
			}
		}
	})
	b.Run("Sweep100/raw", func(b *testing.B) {
		for range b.N {
			lapsed(b, strings.Trim(rawTable, "`"))
			res, err := sweep.ExecContext(ctx, time.Now().UnixMilli())
			if err != nil {
				b.Fatal(err)
			}
			if n, _ := res.RowsAffected(); n != 100 {
				b.Fatal(n)
			}
		}
	})
}
