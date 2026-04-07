package sqlite

import "github.com/iqhive/iqkvs/internal/sqlkv"

// scanStatements are the enumerations: keyset pages over the primary key,
// live rows only, and the range deletes.
func scanStatements() []sqlkv.Statement {
	const live = ` AND (exp IS NULL OR exp > @now)`
	const kv, ko = `SELECT k, v, life, ver, exp FROM {t} WHERE k >= @lo`, `SELECT k, life, ver, exp FROM {t} WHERE k >= @lo`
	// The limit is written @limit + 0: SQLite's planner reads a bare bound
	// LIMIT's value and marks the statement to be prepared again whenever
	// it is bound, which is every page; an expression it does not read.
	const hi, asc, desc = ` AND k < @hi`, ` ORDER BY k LIMIT @limit + 0`, ` ORDER BY k DESC LIMIT @limit + 0`
	return []sqlkv.Statement{
		{ID: sqlkv.StmtScanFwd, SQL: kv + hi + live + asc},
		{ID: sqlkv.StmtScanFwdOpen, SQL: kv + live + asc},
		{ID: sqlkv.StmtScanRev, SQL: kv + hi + live + desc},
		{ID: sqlkv.StmtScanRevOpen, SQL: kv + live + desc},
		{ID: sqlkv.StmtKeysFwd, SQL: ko + hi + live + asc},
		{ID: sqlkv.StmtKeysFwdOpen, SQL: ko + live + asc},
		{ID: sqlkv.StmtKeysRev, SQL: ko + hi + live + desc},
		{ID: sqlkv.StmtKeysRevOpen, SQL: ko + live + desc},
		{ID: sqlkv.StmtLen, SQL: `SELECT count(*), coalesce(sum(length(k) + length(v)), 0) FROM {t} WHERE exp IS NULL OR exp > @now`},
		{ID: sqlkv.StmtClear, SQL: `DELETE FROM {t}`},
		{ID: sqlkv.StmtDeleteRange, SQL: `DELETE FROM {t} WHERE k >= @lo AND k < @hi`},
		{ID: sqlkv.StmtDeleteFrom, SQL: `DELETE FROM {t} WHERE k >= @lo`},
		{ID: sqlkv.StmtLenRange, SQL: `SELECT count(*) FROM {t} WHERE k >= @lo AND k < @hi` + live},
		{ID: sqlkv.StmtLenFrom, SQL: `SELECT count(*) FROM {t} WHERE k >= @lo` + live},
	}
}

// scanStrategies sets nothing.
func scanStrategies(*sqlkv.Spec) {}
