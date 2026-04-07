package sqlite

import "github.com/iqhive/iqkvs/internal/sqlkv"

// pointStatements are the foundation's statements. A live row is one whose
// deadline is absent or later than @now, the store's clock read after the
// write lock (writes) or just before the statement (reads).
//
// Set reclaims a lapsed row as a new key: a fresh life and a write counter of
// one, so that a version token from before the lapse matches nothing and the
// revision restarts, as bbolt's does after a deletion. SQLite evaluates every
// right-hand side of DO UPDATE SET against the row as it was, so testing exp
// in the life and ver arms before exp is cleared is safe.
func pointStatements() []sqlkv.Statement {
	return []sqlkv.Statement{
		{ID: sqlkv.StmtPing, SQL: `SELECT 1`},
		{ID: sqlkv.StmtMeta, SQL: `SELECT schema_version, store_id, layout FROM {meta} WHERE id = 1`},
		{ID: sqlkv.StmtGet, SQL: `SELECT v FROM {t} WHERE k = @k AND (exp IS NULL OR exp > @now)`},
		{ID: sqlkv.StmtSet, SQL: `INSERT INTO {t} (k, v, life, ver, exp) VALUES (@k, @v, @life, 1, NULL) ` +
			`ON CONFLICT (k) DO UPDATE SET ` +
			`life = CASE WHEN exp <= @now THEN excluded.life ELSE life END, ` +
			`ver = CASE WHEN exp <= @now THEN 1 ELSE ver + 1 END, ` +
			`v = excluded.v, exp = NULL`},
		{ID: sqlkv.StmtDelete, SQL: `DELETE FROM {t} WHERE k = @k`},
	}
}
