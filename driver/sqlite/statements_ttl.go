package sqlite

import "github.com/iqhive/iqkvs/internal/sqlkv"

// ttlStatements are the expiry statements. A deadline is @now + @ttl in Unix
// milliseconds, @now read after the write lock is taken, and a row is live
// while its deadline is absent or later than @now.
func ttlStatements() []sqlkv.Statement {
	return []sqlkv.Statement{
		{ID: sqlkv.StmtSetTTL, SQL: `INSERT INTO {t} (k, v, life, ver, exp) VALUES (@k, @v, @life, 1, @now + @ttl) ` +
			`ON CONFLICT (k) DO UPDATE SET ` +
			`life = CASE WHEN exp <= @now THEN excluded.life ELSE life END, ` +
			`ver = CASE WHEN exp <= @now THEN 1 ELSE ver + 1 END, ` +
			`v = excluded.v, exp = excluded.exp`},
		{ID: sqlkv.StmtExists, SQL: `SELECT 1 FROM {t} WHERE k = @k AND (exp IS NULL OR exp > @now)`},
		{ID: sqlkv.StmtExpiration, SQL: `SELECT exp, @now FROM {t} WHERE k = @k AND (exp IS NULL OR exp > @now)`},
		{ID: sqlkv.StmtTouch, SQL: `UPDATE {t} SET ver = ver + 1, exp = @now + @ttl ` +
			`WHERE k = @k AND (exp IS NULL OR exp > @now)`},
		{ID: sqlkv.StmtPersist, SQL: `UPDATE {t} SET ver = ver + 1, exp = NULL ` +
			`WHERE k = @k AND (exp IS NULL OR exp > @now)`},
		{ID: sqlkv.StmtSweep, SQL: `DELETE FROM {t} WHERE k IN (SELECT k FROM {t} WHERE exp <= @now - @grace ` +
			`ORDER BY exp LIMIT @limit + 0) AND exp <= @now - @grace`},
	}
}

// ttlStrategies sets the sweep: a bounded DELETE inside BEGIN IMMEDIATE.
func ttlStrategies(sp *sqlkv.Spec) { sp.TTL.Sweep = sqlkv.SweepLimitSubquery }
