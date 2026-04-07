package sqlite

import "github.com/iqhive/iqkvs/internal/sqlkv"

// versionsStatements are the versioned writes. @expmode is 0 for no deadline,
// 1 for @now + @ttl and 2 to keep the row's own; @ttl of 0 on an insert means
// no deadline.
func versionsStatements() []sqlkv.Statement {
	const live = `(exp IS NULL OR exp > @now)`
	const newExp = `CASE WHEN @ttl = 0 THEN NULL ELSE @now + @ttl END`
	const modeExp = `CASE WHEN @expmode = 2 THEN exp WHEN @expmode = 1 THEN @now + @ttl ELSE NULL END`
	// counter is the value as an integer. CAST stops at the first byte that
	// is not part of one and clamps at the int64 bounds, so the guard below
	// compares it back with the text: equal only for canonical decimal text
	// of an int64, ParseCounter's rule.
	const counter = `CAST(CAST(v AS TEXT) AS INTEGER)`
	return []sqlkv.Statement{
		{ID: sqlkv.StmtGetVersioned, SQL: `SELECT v, life, ver, exp FROM {t} WHERE k = @k AND ` + live},
		{ID: sqlkv.StmtCreate, SQL: `INSERT INTO {t} (k, v, life, ver, exp) VALUES (@k, @v, @life, 1, ` + newExp + `) ` +
			`ON CONFLICT (k) DO UPDATE SET life = excluded.life, ver = 1, v = excluded.v, exp = excluded.exp ` +
			`WHERE exp IS NOT NULL AND exp <= @now`},
		{ID: sqlkv.StmtInsert, SQL: `INSERT INTO {t} (k, v, life, ver, exp) VALUES (@k, @v, @life, 1, ` + newExp + `)`},
		{ID: sqlkv.StmtReplace, SQL: `UPDATE {t} SET ver = ver + 1, v = @v, exp = ` + modeExp +
			` WHERE k = @k AND ` + live},
		{ID: sqlkv.StmtCompareAndSwap, SQL: `UPDATE {t} SET ver = ver + 1, v = @v, exp = ` + modeExp +
			` WHERE k = @k AND life = @life AND ver = @ver AND ` + live},
		{ID: sqlkv.StmtCompareAndDelete, SQL: `DELETE FROM {t} WHERE k = @k AND life = @life AND ver = @ver AND ` + live},
		{ID: sqlkv.StmtRowForUpdate, SQL: `SELECT v, life, ver, CASE WHEN ` + live + ` THEN 1 ELSE 0 END FROM {t} WHERE k = @k`},
		{ID: sqlkv.StmtRowRewrite, SQL: `UPDATE {t} SET life = @life, ver = @ver, v = @v, exp = ` + modeExp + ` WHERE k = @k`},
		{ID: sqlkv.StmtIncrementReturning, SQL: `INSERT INTO {t} (k, v, life, ver, exp) VALUES (@k, @v, @life, 1, ` + newExp + `) ` +
			`ON CONFLICT (k) DO UPDATE SET ` +
			`life = CASE WHEN exp <= @now THEN excluded.life ELSE life END, ` +
			`ver = CASE WHEN exp <= @now THEN 1 ELSE ver + 1 END, ` +
			`v = CASE WHEN exp <= @now THEN excluded.v ELSE CAST(CAST(` + counter + ` + @delta AS TEXT) AS BLOB) END, ` +
			`exp = CASE WHEN exp <= @now THEN excluded.exp ELSE exp END ` +
			`WHERE exp <= @now OR (length(v) BETWEEN 1 AND 20 AND CAST(` + counter + ` AS TEXT) = CAST(v AS TEXT) ` +
			`AND CASE WHEN @delta > 0 THEN ` + counter + ` <= 9223372036854775807 - @delta ` +
			`ELSE ` + counter + ` >= -9223372036854775807 - 1 - @delta END) RETURNING v`},
		{ID: sqlkv.StmtRevision, SQL: `SELECT ver FROM {t} WHERE k = @k AND ` + live},
		{ID: sqlkv.StmtCompareAndSwapValue, SQL: `UPDATE {t} SET ver = ver + 1, v = @v, exp = ` + modeExp +
			` WHERE k = @k AND v = @old AND ` + live},
	}
}

// versionsStrategies sets Increment's and Swap's strategies: Increment is one
// guarded upsert, its one RETURNING row drained, and Swap a read and a write,
// both inside BEGIN IMMEDIATE.
func versionsStrategies(sp *sqlkv.Spec) {
	sp.Versions.Counter = sqlkv.CounterGuarded
	sp.Versions.Swap = sqlkv.SwapGoRMW
}
