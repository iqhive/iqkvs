package mysql

import (
	"slices"

	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// The clock, written once for every statement. A row is live while its
// deadline is absent or later than now, the server's SYSDATE(6) in whole
// milliseconds rounded down, so a key is never served after its deadline. A
// deadline is SYSDATE(6) too, rounded up, plus @ttl milliseconds. SYSDATE is
// read when the statement reaches the row, which InnoDB hands it locked, so
// a write that waited for another transaction's row lock judges the key and
// stamps its deadline after the wait: a key that lapsed while it waited is
// lapsed, and a lock wait never makes the deadline an update sets early
// (sqlkvtest item 22; NOW(6), the statement's start, left both before the
// wait). An INSERT's row, its deadline among its values, is computed before
// it waits on another transaction's insert of the key or its delete of the
// key's row, the window the descriptor names, and a batch's before any of its
// row locks. The sweep and
// the clock statement read NOW(6), the statement's start, which no row lock
// delays: the sweep so that its range on the expiry index is a constant the
// optimiser can plan, and a row it judges a moment early is still lapsed.
// Both read the session's time zone, which Open sets to UTC. @now is NULL
// in production; a store on an injected clock binds that clock's time, and
// both read it instead.
const (
	sqlNow = `COALESCE(@now, FLOOR(UNIX_TIMESTAMP(SYSDATE(6)) * 1000))`
	// sqlStartNow is the statement's start, for the sweep and the clock.
	sqlStartNow = `COALESCE(@now, FLOOR(UNIX_TIMESTAMP(NOW(6)) * 1000))`
	sqlDL       = `(COALESCE(@now, CEIL(UNIX_TIMESTAMP(SYSDATE(6)) * 1000)) + @ttl)`
	// sqlLive is written IFNULL(exp > now, TRUE) rather than exp IS NULL OR
	// exp > now, which means the same: MySQL 8.4 analyses the OR as a
	// candidate range over the expiry index on every execution of a point
	// read or write, and the IFNULL form, which it cannot, measured about
	// six percent faster a Get and a compare-and-swap.
	sqlLive = `IFNULL(exp > ` + sqlNow + `, TRUE)`
	// sqlLapsed is true of a row with a deadline that has passed, and NULL,
	// which IF reads as false, of a row with none.
	sqlLapsed = `exp <= ` + sqlNow
	// sqlJudgeLapsed is sqlLapsed kept in the session variable {lapsed}, for
	// the first assignment of an upsert that judges the row in several, and
	// sqlJudged is that judgement read back in the assignments after it.
	sqlJudgeLapsed = `({lapsed} := ` + sqlLapsed + `)`
	sqlJudged      = `{lapsed}`
	// sqlModeExp is a rewritten row's deadline by @expmode: 2 keeps the
	// row's own, 1 is a new one, 0 is none.
	sqlModeExp = `CASE WHEN @expmode = 2 THEN exp WHEN @expmode = 1 THEN ` + sqlDL + ` ELSE NULL END`
	// sqlNewExp is an inserted row's deadline: none when @ttl is 0.
	sqlNewExp = `IF(@ttl = 0, NULL, ` + sqlDL + `)`
	// sqlCounter is true of a value Increment may add @delta to: canonical
	// decimal text of an int64 (ParseCounter's rule) whose sum with @delta
	// is an int64 too. sqlNonDigits is the value with its digits removed:
	// empty for a non-negative number, "-" for a negative one, which must
	// then lead. IF fixes the order, so the casts never meet a value the
	// test refused, under any sql_mode. It is string functions only: a
	// REGEXP cost MySQL more than the rest of the statement.
	sqlCounter = `IF(LENGTH(v) BETWEEN 1 AND 20 AND ((` + sqlNonDigits + ` = '' AND (v = '0' OR LEFT(v, 1) BETWEEN '1' AND '9')) ` +
		`OR (` + sqlNonDigits + ` = '-' AND LEFT(v, 1) = '-' AND SUBSTRING(v, 2, 1) BETWEEN '1' AND '9')), ` +
		`CAST(v AS DECIMAL(20,0)) BETWEEN -9223372036854775808 AND 9223372036854775807 ` +
		`AND CAST(v AS DECIMAL(20,0)) + @delta BETWEEN -9223372036854775808 AND 9223372036854775807, FALSE)`
	sqlNonDigits = `REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(REPLACE(v, ` +
		`'0', ''), '1', ''), '2', ''), '3', ''), '4', ''), '5', ''), '6', ''), '7', ''), '8', ''), '9', '')`
)

// statements is this engine's text for the catalogue, in a flavour. MySQL
// and MariaDB share every text here.
//
// MySQL evaluates the assignments of an UPDATE and of ON DUPLICATE KEY
// UPDATE left to right, each seeing the columns assigned before it, so every
// list assigns life, ver, v and exp in that order and no expression reads a
// column assigned earlier in its list. The same order is right under
// MariaDB's SIMULTANEOUS_ASSIGNMENT. An upsert judges whether the row it met
// has lapsed once, by the old exp, in its first assignment, which keeps the
// judgement in {lapsed} for the ones after it. Each SYSDATE(6) is read as its
// assignment runs, so two assignments that each read the clock could judge a
// row whose deadline falls between them differently: keep its life and
// start its versions again at 1, and so issue a token the row has issued
// before, which an old compare-and-swap would match.
func statements(f flavour) []sqlkv.Statement {
	return slices.Concat(
		pointStatements(f),
		ttlStatements(f),
		versionsStatements(f),
		scanStatements(f),
		batchStatements(f),
		txnStatements(f),
	)
}

// strategies sets the strategies: Increment is one guarded upsert that
// returns its value through LAST_INSERT_ID, Swap is a locking
// read-modify-write, and a sweep runs in a READ COMMITTED transaction of its
// own; the transactions are txnSpec's. MariaDB's RETURNING does not help Swap
// in either flavour: it has none on UPDATE, and on INSERT ... ON DUPLICATE KEY
// UPDATE it returns the new row, not the one replaced.
func strategies(sp *sqlkv.Spec) {
	sp.Versions.Counter = sqlkv.CounterGuarded
	sp.Versions.Swap = sqlkv.SwapLockingRMW
	sp.TTL.Sweep = sqlkv.SweepOrderLimit
	sp.Txn = txnSpec()
}

// pointStatements are the point reads and writes.
func pointStatements(flavour) []sqlkv.Statement {
	return []sqlkv.Statement{
		{ID: sqlkv.StmtPing, SQL: `SELECT 1`},
		{ID: sqlkv.StmtMeta, SQL: `SELECT schema_version, store_id, layout FROM {meta} WHERE id = 1`},
		{ID: sqlkv.StmtGet, SQL: `SELECT v FROM {t} WHERE k = @k AND ` + sqlLive},
		{ID: sqlkv.StmtSet, SQL: `INSERT INTO {t} (k, v, life, ver, exp) VALUES (@k, @v, @life, 1, NULL) ` +
			`ON DUPLICATE KEY UPDATE life = IF(` + sqlJudgeLapsed + `, VALUES(life), life), ` +
			`ver = IF(` + sqlJudged + `, 1, ver + 1), v = VALUES(v), exp = NULL`},
		{ID: sqlkv.StmtDelete, SQL: `DELETE FROM {t} WHERE k = @k`},
	}
}

// ttlStatements are the expiry statements.
func ttlStatements(flavour) []sqlkv.Statement {
	return []sqlkv.Statement{
		{ID: sqlkv.StmtSetTTL, SQL: `INSERT INTO {t} (k, v, life, ver, exp) VALUES (@k, @v, @life, 1, ` + sqlDL + `) ` +
			`ON DUPLICATE KEY UPDATE life = IF(` + sqlJudgeLapsed + `, VALUES(life), life), ` +
			`ver = IF(` + sqlJudged + `, 1, ver + 1), v = VALUES(v), exp = ` + sqlDL},
		{ID: sqlkv.StmtExists, SQL: `SELECT 1 FROM {t} WHERE k = @k AND ` + sqlLive},
		// Expiration judges the row live and reports the now its remaining
		// time is counted from by one reading of the clock: c is a derived
		// table with no table under it, which MySQL and MariaDB materialise
		// before they read the key's row rather than merge into the
		// statement, so both references to c.ms read the same value. With
		// SYSDATE(6) in the condition and again in the select list, a row
		// whose deadline fell between the two readings was reported live
		// with no time left, or less than none.
		{ID: sqlkv.StmtExpiration, SQL: `SELECT t.exp, c.ms FROM (SELECT ` + sqlNow + ` AS ms) AS c ` +
			`JOIN {t} AS t ON t.k = @k WHERE IFNULL(t.exp > c.ms, TRUE)`},
		{ID: sqlkv.StmtTouch, SQL: `UPDATE {t} SET ver = ver + 1, exp = ` + sqlDL + ` WHERE k = @k AND ` + sqlLive},
		{ID: sqlkv.StmtPersist, SQL: `UPDATE {t} SET ver = ver + 1, exp = NULL WHERE k = @k AND ` + sqlLive},
		{ID: sqlkv.StmtSweep, SQL: `DELETE FROM {t} WHERE exp <= ` + sqlStartNow + ` - @grace ORDER BY exp LIMIT @limit`},
	}
}

// versionsStatements are the versioned writes. There is no StmtCreate: an
// upsert's rows-affected count reads differently under clientFoundRows, so
// Create inserts and reclaims a lapsed row with StmtDeleteLapsed instead.
func versionsStatements(flavour) []sqlkv.Statement {
	return []sqlkv.Statement{
		{ID: sqlkv.StmtGetVersioned, SQL: `SELECT v, life, ver, exp FROM {t} WHERE k = @k AND ` + sqlLive},
		{ID: sqlkv.StmtInsert, SQL: `INSERT INTO {t} (k, v, life, ver, exp) VALUES (@k, @v, @life, 1, ` + sqlNewExp + `)`},
		{ID: sqlkv.StmtDeleteLapsed, SQL: `DELETE FROM {t} WHERE k = @k AND exp IS NOT NULL AND ` + sqlLapsed},
		{ID: sqlkv.StmtReplace, SQL: `UPDATE {t} SET ver = ver + 1, v = @v, exp = ` + sqlModeExp +
			` WHERE k = @k AND ` + sqlLive},
		{ID: sqlkv.StmtCompareAndSwap, SQL: `UPDATE {t} SET ver = ver + 1, v = @v, exp = ` + sqlModeExp +
			` WHERE k = @k AND life = @life AND ver = @ver AND ` + sqlLive},
		{ID: sqlkv.StmtCompareAndDelete, SQL: `DELETE FROM {t} WHERE k = @k AND life = @life AND ver = @ver AND ` + sqlLive},
		{ID: sqlkv.StmtRowForUpdate, SQL: `SELECT v, life, ver, IF(` + sqlLive + `, 1, 0) FROM {t} WHERE k = @k FOR UPDATE`},
		{ID: sqlkv.StmtRowRewrite, SQL: `UPDATE {t} SET life = @life, ver = @ver, v = @v, exp = ` + sqlModeExp + ` WHERE k = @k`},
		{ID: sqlkv.StmtIncrementInsertID, SQL: `INSERT INTO {t} (k, v, life, ver, exp) VALUES (@k, @v, @life, 1, ` + sqlNewExp + `) ` +
			`ON DUPLICATE KEY UPDATE life = IF(` + sqlJudgeLapsed + `, VALUES(life), life), ` +
			`ver = IF(` + sqlJudged + `, 1, IF(` + sqlCounter + `, ver + 1, ver + 9223372036854775807)), ` +
			`v = CAST(CAST(LAST_INSERT_ID(IF(` + sqlJudged + `, @delta, CAST(v AS SIGNED) + @delta)) AS SIGNED) AS CHAR), ` +
			`exp = IF(` + sqlJudged + `, VALUES(exp), exp)`},
		{ID: sqlkv.StmtRevision, SQL: `SELECT ver FROM {t} WHERE k = @k AND ` + sqlLive},
		// GetAndTouch's read of the row its Touch holds: no liveness test,
		// since a deadline shorter than a round trip may already have passed
		// when this statement reads the clock.
		{ID: sqlkv.StmtGetTouched, SQL: `SELECT v FROM {t} WHERE k = @k`},
		{ID: sqlkv.StmtCompareAndSwapValue, SQL: `UPDATE {t} SET ver = ver + 1, v = @v, exp = ` + sqlModeExp +
			` WHERE k = @k AND v = @old AND ` + sqlLive},
	}
}

// scanStatements are the keyset pages and the range deletes.
func scanStatements(flavour) []sqlkv.Statement {
	const kv, ko = `SELECT k, v, life, ver, exp FROM {t} WHERE k >= @lo`, `SELECT k, life, ver, exp FROM {t} WHERE k >= @lo`
	const hi, asc, desc = ` AND k < @hi`, ` ORDER BY k LIMIT @limit`, ` ORDER BY k DESC LIMIT @limit`
	const live = ` AND ` + sqlLive
	return []sqlkv.Statement{
		{ID: sqlkv.StmtScanFwd, SQL: kv + hi + live + asc},
		{ID: sqlkv.StmtScanFwdOpen, SQL: kv + live + asc},
		{ID: sqlkv.StmtScanRev, SQL: kv + hi + live + desc},
		{ID: sqlkv.StmtScanRevOpen, SQL: kv + live + desc},
		{ID: sqlkv.StmtKeysFwd, SQL: ko + hi + live + asc},
		{ID: sqlkv.StmtKeysFwdOpen, SQL: ko + live + asc},
		{ID: sqlkv.StmtKeysRev, SQL: ko + hi + live + desc},
		{ID: sqlkv.StmtKeysRevOpen, SQL: ko + live + desc},
		{ID: sqlkv.StmtLen, SQL: `SELECT COUNT(*), CAST(COALESCE(SUM(LENGTH(k) + LENGTH(v)), 0) AS SIGNED) FROM {t} WHERE ` + sqlLive},
		{ID: sqlkv.StmtClear, SQL: `DELETE FROM {t}`},
		{ID: sqlkv.StmtDeleteRange, SQL: `DELETE FROM {t} WHERE k >= @lo AND k < @hi`},
		{ID: sqlkv.StmtDeleteFrom, SQL: `DELETE FROM {t} WHERE k >= @lo`},
		{ID: sqlkv.StmtLenRange, SQL: `SELECT COUNT(*) FROM {t} WHERE k >= @lo AND k < @hi` + live},
		{ID: sqlkv.StmtLenFrom, SQL: `SELECT COUNT(*) FROM {t} WHERE k >= @lo` + live},
	}
}

// rowBuckets are the row counts a batch statement is rendered at. A write is
// split into exactly these counts, so no row is repeated; a read or a delete
// pads its key list with its last key to the next count.
func rowBuckets() []int { return []int{1, 2, 4, 8, 16, 32, 64, 128} }

// batchStatements are the multi-row statements: MySQL has no array
// parameters, so a batch is a row group.
func batchStatements(flavour) []sqlkv.Statement {
	return []sqlkv.Statement{
		{ID: sqlkv.StmtGetManyRows, SQL: `SELECT k, v FROM {t} WHERE k IN ({rows}@k{/rows}) AND ` + sqlLive},
		{ID: sqlkv.StmtSetManyRows, SQL: `INSERT INTO {t} (k, v, life, ver, exp) VALUES {rows}(@k, @v, @life, 1, ` + sqlNewExp + `){/rows} ` +
			`ON DUPLICATE KEY UPDATE life = IF(` + sqlJudgeLapsed + `, VALUES(life), life), ` +
			`ver = IF(` + sqlJudged + `, 1, ver + 1), v = VALUES(v), exp = VALUES(exp)`},
		{ID: sqlkv.StmtDeleteManyRows, SQL: `DELETE FROM {t} WHERE k IN ({rows}@k{/rows})`},
	}
}
