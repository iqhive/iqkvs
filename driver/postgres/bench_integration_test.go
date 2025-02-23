package postgres_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/iqhive/iqkvs"
)

// BenchmarkAgainstPgx runs the store and pgx's own pool, doing the least the
// same operation needs, over the same table shape, against the server
// IQKVS_POSTGRES17_ADDR names. The raw arm checks no deadline and keeps no
// version beyond a counter, so the difference is what the store's semantics
// cost.
func BenchmarkAgainstPgx(b *testing.B) {
	addr := os.Getenv("IQKVS_POSTGRES17_ADDR")
	if os.Getenv("IQKVS_IT") == "" || addr == "" {
		b.Skip("set IQKVS_IT=1 and IQKVS_POSTGRES17_ADDR")
	}
	ctx := context.Background()
	s := open(b, addr, nil)
	rawTable := provision(b, addr)
	pool, err := pgxpool.New(ctx, "postgres://postgres:"+password()+"@"+addr+"/iqkvs?sslmode=disable")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(pool.Close)
	q := func(sql string) string { return fmt.Sprintf(sql, `"`+rawTable+`"`) }
	keys := make([]string, 100)
	for i := range keys {
		keys[i] = fmt.Sprintf("k%03d", i)
		if err := s.Set(ctx, keys[i], []byte("value")); err != nil {
			b.Fatal(err)
		}
		if _, err := pool.Exec(ctx, q(`INSERT INTO %s (k, v, life, ver) VALUES ($1, $2, 1, 1)`), []byte(keys[i]), []byte("value")); err != nil {
			b.Fatal(err)
		}
	}
	bkeys := make([][]byte, len(keys))
	for i, k := range keys {
		bkeys[i] = []byte(k)
	}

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
			if err := pool.QueryRow(ctx, q(`SELECT v FROM %s WHERE k = $1`), []byte("k042")).Scan(&v); err != nil {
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
			if _, err := pool.Exec(ctx, q(`INSERT INTO %s AS t (k, v, life, ver) VALUES ($1, $2, 1, 1) `+
				`ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v, ver = t.ver + 1`), []byte("k042"), []byte("value")); err != nil {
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
		if err := pool.QueryRow(ctx, q(`SELECT ver FROM %s WHERE k = $1`), []byte("k042")).Scan(&ver); err != nil {
			b.Fatal(err)
		}
		b.ResetTimer()
		for iteration6 := 0; iteration6 < b.N; iteration6++ {
			tag, err := pool.Exec(ctx, q(`UPDATE %s SET v = $2, ver = ver + 1 WHERE k = $1 AND ver = $3`), []byte("k042"), []byte("value"), ver)
			if err != nil || tag.RowsAffected() != 1 {
				b.Fatal(err)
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
		var v []byte
		b.ResetTimer()
		for iteration8 := 0; iteration8 < b.N; iteration8++ {
			if err := pool.QueryRow(ctx, q(`INSERT INTO %s AS t (k, v, life, ver) VALUES ($1, '1', 1, 1) ON CONFLICT (k) DO UPDATE `+
				`SET v = convert_to((convert_from(t.v, 'UTF8')::bigint + 1)::text, 'UTF8'), ver = t.ver + 1 RETURNING v`),
				[]byte("counter")).Scan(&v); err != nil {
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
			rows, err := pool.Query(ctx, q(`SELECT k, v FROM %s WHERE k >= $1 AND k < $2 ORDER BY k LIMIT 100`), []byte("k"), []byte("l"))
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
			rows, err := pool.Query(ctx, q(`SELECT k, v FROM %s WHERE k = ANY($1)`), bkeys)
			if err != nil {
				b.Fatal(err)
			}
			got, err := pgx.CollectRows(rows, pgx.RowToStructByPos[struct{ K, V []byte }])
			if err != nil || len(got) != 100 {
				b.Fatal(err, len(got))
			}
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
			if err := pool.QueryRow(ctx, q(`UPDATE %s SET ver = ver + 1, exp = $2 WHERE k = $1 RETURNING v`),
				[]byte("k042"), time.Now().Add(time.Hour).UnixMilli()).Scan(&v); err != nil {
				b.Fatal(err)
			}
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
			err := pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{IsoLevel: pgx.Serializable}, func(tx pgx.Tx) error {
				if err := tx.QueryRow(ctx, q(`SELECT v FROM %s WHERE k = $1`), []byte("k042")).Scan(&v); err != nil {
					return err
				}
				_, err := tx.Exec(ctx, q(`INSERT INTO %s AS t (k, v, life, ver) VALUES ($1, $2, 1, 1) `+
					`ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v, ver = t.ver + 1`), []byte("k043"), []byte("value"))
				return err
			})
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	items := make([]iqkvs.SetItem, len(keys))
	values := make([][]byte, len(keys))
	for i, k := range keys {
		items[i] = iqkvs.SetItem{Key: k, Value: []byte("value")}
		values[i] = []byte("value")
	}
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
			if _, err := pool.Exec(ctx, q(`INSERT INTO %s AS t (k, v, life, ver) SELECT k, v, 1, 1 FROM unnest($1::bytea[], $2::bytea[]) AS u (k, v) `+
				`ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v, ver = t.ver + 1`), bkeys, values); err != nil {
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
			if _, err := pool.Exec(ctx, q(`INSERT INTO %s (k, v, life, ver) SELECT k, v, 1, 1 FROM unnest($1::bytea[], $2::bytea[]) AS u (k, v) `+
				`ON CONFLICT (k) DO NOTHING`),
				bkeys, values); err != nil {
				b.Fatal(err)
			}
			b.StartTimer()
			err := pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
				if _, err := tx.Exec(ctx, q(`SELECT k FROM %s WHERE k = ANY($1) ORDER BY k FOR UPDATE`), bkeys); err != nil {
					return err
				}
				tag, err := tx.Exec(ctx, q(`DELETE FROM %s WHERE k = ANY($1)`), bkeys)
				if err == nil && tag.RowsAffected() != 100 {
					err = fmt.Errorf("deleted %d rows", tag.RowsAffected())
				}
				return err
			})
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	// The rows the deletes took are put back for the cells after them.
	if err := s.SetMany(ctx, items); err != nil {
		b.Fatal(err)
	}
	// Sweep removes 100 rows lapsed long ago, which each iteration inserts
	// first with the timer stopped, from the store's table through the
	// store and from the raw table with the least statement that bounds a
	// delete on PostgreSQL.
	sweeps := 0
	lapsed := func(b *testing.B, table string) {
		b.Helper()
		b.StopTimer()
		// Every 50 batches the table is vacuumed, as autovacuum would keep
		// a table this busy: otherwise the deleted rows' index entries
		// pile up faster than its own schedule clears them, and whichever
		// arm ran later measured the backlog rather than the delete.
		if sweeps++; sweeps%50 == 0 {
			if _, err := pool.Exec(ctx, `VACUUM "`+table+`"`); err != nil {
				b.Fatal(err)
			}
		}
		batch := &pgx.Batch{}
		for i := range 100 {
			batch.Queue(`INSERT INTO "`+table+`" (k, v, life, ver, exp) VALUES ($1, 'x', 1, 1, 1)`, []byte(fmt.Sprintf("z%03d", i)))
		}
		if err := pool.SendBatch(ctx, batch).Close(); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
	}
	storeTable, _ := tables.Load(s)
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
			lapsed(b, rawTable)
			tag, err := pool.Exec(ctx, q(`DELETE FROM %s WHERE k IN (SELECT k FROM %[1]s WHERE exp <= $1 ORDER BY exp LIMIT 100)`),
				time.Now().UnixMilli())
			if err != nil || tag.RowsAffected() != 100 {
				b.Fatal(err, tag.RowsAffected())
			}
		}
	})
}
