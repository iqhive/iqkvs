package postgres

import "github.com/iqhive/iqkvs/internal/sqlkv"

// The clock, written once for every statement. A read's now is the
// statement's start in whole milliseconds rounded down, so a key is never
// served after its deadline; a statement over many rows reads it once,
// through an uncorrelated subquery. A write judges a row once it holds the
// row's lock, by clock_timestamp() read when the judgement is reached, and
// counts a deadline from clock_timestamp() read the same way, rounded up,
// plus @ttl milliseconds: a write that waited for another transaction's
// lock judges the key as it is after the wait, and a lock wait never makes
// the deadline it sets on an existing row early (sqlkvtest item 22). PostgreSQL computes a plain UPDATE's
// condition and values before it waits for a row lock, and again after it
// only when the holder changed the row, so a write over an existing row
// locks the row first, in a MATERIALIZED CTE that hands its rows over
// locked, and judges it above the CTE; an upsert's conflict arm runs after
// the conflicting row is locked. Each judgement reads the clock once, so
// that the assignments of one write never disagree on whether the row had
// lapsed. An INSERT's values are computed before it waits on another
// transaction's insert of the same key, or on its delete of the key's row,
// after which the INSERT goes ahead with them: the window the descriptor
// names.
// @now is NULL in production; a store on an injected clock binds that
// clock's time, and every judgement and deadline reads it instead.
const (
	sqlNow     = `coalesce(@now::bigint, floor(extract(epoch FROM statement_timestamp()) * 1000)::bigint)`
	sqlNowOnce = `(SELECT ` + sqlNow + `)`
	// sqlClockNow is now read when the expression is reached rather than at
	// the statement's start, rounded down: a write's after its row lock, and
	// a flush's after its locks.
	sqlClockNow = `coalesce(@now::bigint, floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint)`
	sqlDL       = `(coalesce(@now::bigint, ceil(extract(epoch FROM clock_timestamp()) * 1000)::bigint) + @ttl::bigint)`
	sqlLive     = `(t.exp IS NULL OR t.exp > ` + sqlNow + `)`
	// sqlLapsed judges the row an upsert's conflict arm locked.
	sqlLapsed  = `t.exp <= ` + sqlClockNow
	sqlModeExp = `CASE WHEN @expmode::int = 2 THEN t.exp WHEN @expmode::int = 1 THEN ` + sqlDL + ` ELSE NULL END`
	sqlNewExp  = `CASE WHEN @ttl::bigint = 0 THEN NULL ELSE ` + sqlDL + ` END`
	// sqlLock locks the row of @k before the statement it begins judges the
	// row: l is the row's latest version once the lock is granted, and a
	// condition on l is evaluated as l's row comes out of the CTE, after the
	// lock. PostgreSQL never folds a CTE that locks rows into the statement,
	// which MATERIALIZED makes explicit; a FOR UPDATE subquery in FROM has a
	// volatile condition on it pushed below its lock. It takes the lock an
	// UPDATE takes, and sqlLockForDelete a DELETE's; sqlLockValue hands over
	// the value too, which the other writes have no need to copy.
	sqlLock          = `WITH l AS MATERIALIZED (SELECT k, life, ver, exp FROM {t} WHERE k = @k FOR NO KEY UPDATE) `
	sqlLockForDelete = `WITH l AS MATERIALIZED (SELECT k, life, ver, exp FROM {t} WHERE k = @k FOR UPDATE) `
	sqlLockValue     = `WITH l AS MATERIALIZED (SELECT k, v, exp FROM {t} WHERE k = @k FOR NO KEY UPDATE) `
	// sqlLockedLive joins the statement to the row l locked, judged live
	// after the lock. It joins by key, never by l's ctid: after a wait for a
	// writer that committed, l is a version newer than the statement's
	// snapshot, which a scan for that ctid cannot see, so the write would
	// find a live key absent. By key the statement finds the version its
	// snapshot holds, and PostgreSQL follows that to the locked one. What a
	// write requires of the row it asks of l for the same reason: the
	// snapshot's version may no longer be the row's.
	sqlLockedLive = `t.k = @k AND t.k = l.k AND (l.exp IS NULL OR l.exp > ` + sqlClockNow + `)`
	// sqlCounter is true of a live row whose value Increment may add @delta
	// to: canonical decimal text of an int64 (ParseCounter's rule: no sign
	// but a leading minus, no leading zero, no space, no "-0") whose sum
	// with @delta is an int64 too. CASE fixes the order, so the cast never
	// meets a value the pattern refused; encode(..., 'escape') turns any
	// bytes into text without failing.
	sqlCounter = `CASE WHEN octet_length(t.v) NOT BETWEEN 1 AND 20 THEN false ` +
		`WHEN encode(t.v, 'escape') !~ '^(0|-?[1-9][0-9]*)$' THEN false ` +
		`ELSE encode(t.v, 'escape')::numeric BETWEEN -9223372036854775808 AND 9223372036854775807 ` +
		`AND encode(t.v, 'escape')::numeric + @delta::bigint BETWEEN -9223372036854775808 AND 9223372036854775807 END`
)

// reclaim is an upsert's conflict arm over the row it locked: the row's life
// carried on and its write counter moved if it is live, and a fresh life and
// a counter of one if it has lapsed, with the value v and the deadline exp,
// which may read c.lapsed. The row is judged once, in a one-row subquery
// whose target list is volatile, which PostgreSQL therefore evaluates once
// rather than flatten into each assignment that reads it.
func reclaim(v, exp string) string {
	return `(life, ver, v, exp) = (SELECT CASE WHEN c.lapsed THEN EXCLUDED.life ELSE t.life END, ` +
		`CASE WHEN c.lapsed THEN 1 ELSE t.ver + 1 END, ` + v + `, ` + exp + ` ` +
		`FROM (SELECT ` + sqlLapsed + ` AS lapsed) AS c)`
}

// returningOld is the first server_version_num whose RETURNING can name old,
// PostgreSQL 18.
const returningOld = 180000

// statements is this engine's text for the catalogue, for a server of the
// given server_version_num. Every key and value is bound as bytes, never as
// text, which pgx would send in text format.
func statements(version int) []sqlkv.Statement {
	return append(base(), swapStatements(version)...)
}

// swapStatements is Swap's text: on PostgreSQL 18 Set's upsert returning the
// row it replaced, and before it a rewrite of the row a locking CTE holds,
// returning what it replaced. The CTE's row is the latest version once the
// lock is held, so a concurrent Swap's value is seen and never lost; without
// the lock, as a plain subquery, CTE or RETURNING (SELECT ...), it is read
// from a snapshot taken before the wait, and writes are lost. The concurrent Swap test exercises that case. On 18 the conflict arm restarts the write
// counter at one on a row it judged lapsed, and an insert starts it there,
// so a counter above one says the row replaced was live, as the arm judged
// it.
func swapStatements(version int) []sqlkv.Statement {
	if version >= returningOld {
		return []sqlkv.Statement{{ID: sqlkv.StmtSwap, SQL: `INSERT INTO {t} AS t (k, v, life, ver, exp) ` +
			`VALUES (@k, @v, @life, 1, ` + sqlNewExp + `) ` +
			`ON CONFLICT (k) DO UPDATE SET ` + reclaim(`EXCLUDED.v`, `CASE WHEN @expmode::int = 2 THEN `+
			`CASE WHEN c.lapsed THEN NULL ELSE t.exp END WHEN @expmode::int = 1 THEN `+sqlDL+` ELSE NULL END`) +
			` RETURNING old.v, CASE WHEN new.ver > 1 THEN 1 ELSE 0 END::bigint`}}
	}
	return []sqlkv.Statement{{ID: sqlkv.StmtSwapLocked, SQL: `WITH l AS MATERIALIZED ` +
		`(SELECT k, v, exp FROM {t} WHERE k = @k FOR NO KEY UPDATE), ` +
		`o AS MATERIALIZED (SELECT k, v, exp, (exp IS NULL OR exp > ` + sqlClockNow + `) AS live FROM l) ` +
		`UPDATE {t} AS t SET ` +
		`life = CASE WHEN o.live THEN t.life ELSE @life END, ver = CASE WHEN o.live THEN t.ver + 1 ELSE 1 END, v = @v, ` +
		`exp = CASE WHEN @expmode::int = 2 THEN CASE WHEN o.live THEN o.exp ELSE NULL END ` +
		`WHEN @expmode::int = 1 THEN ` + sqlDL + ` ELSE NULL END ` +
		`FROM o WHERE t.k = @k AND t.k = o.k RETURNING o.v, CASE WHEN o.live THEN 1 ELSE 0 END::bigint`}}
}

// base is the text every supported server shares.
func base() []sqlkv.Statement {
	const kv = `SELECT k, v, life, ver, exp FROM {t} AS t WHERE k >= @lo`
	const ko = `SELECT k, life, ver, exp FROM {t} AS t WHERE k >= @lo`
	const hi, asc, desc = ` AND k < @hi`, ` ORDER BY k LIMIT @limit`, ` ORDER BY k DESC LIMIT @limit`
	const liveOnce = ` AND (t.exp IS NULL OR t.exp > ` + sqlNowOnce + `)`
	return []sqlkv.Statement{
		{ID: sqlkv.StmtPing, SQL: `SELECT 1`},
		{ID: sqlkv.StmtMeta, SQL: `SELECT schema_version, store_id, layout FROM {meta} WHERE id = 1`},
		{ID: sqlkv.StmtGet, SQL: `SELECT v FROM {t} AS t WHERE k = @k AND ` + sqlLive},
		{ID: sqlkv.StmtSet, SQL: `INSERT INTO {t} AS t (k, v, life, ver, exp) VALUES (@k, @v, @life, 1, NULL) ` +
			`ON CONFLICT (k) DO UPDATE SET ` + reclaim(`EXCLUDED.v`, `NULL::bigint`)},
		{ID: sqlkv.StmtDelete, SQL: `DELETE FROM {t} WHERE k = @k`},

		{ID: sqlkv.StmtSetTTL, SQL: `INSERT INTO {t} AS t (k, v, life, ver, exp) VALUES (@k, @v, @life, 1, ` + sqlDL + `) ` +
			`ON CONFLICT (k) DO UPDATE SET ` + reclaim(`EXCLUDED.v`, sqlDL)},
		{ID: sqlkv.StmtExists, SQL: `SELECT 1 FROM {t} AS t WHERE k = @k AND ` + sqlLive},
		{ID: sqlkv.StmtExpiration, SQL: `SELECT exp, ` + sqlNow + ` FROM {t} AS t WHERE k = @k AND ` + sqlLive},
		{ID: sqlkv.StmtTouch, SQL: sqlLock + `UPDATE {t} AS t SET ver = t.ver + 1, exp = ` + sqlDL + ` FROM l WHERE ` + sqlLockedLive},
		{ID: sqlkv.StmtPersist, SQL: sqlLock + `UPDATE {t} AS t SET ver = t.ver + 1, exp = NULL FROM l WHERE ` + sqlLockedLive},
		// The sweep locks its batch in deadline order, skipping rows another
		// session holds, and deletes the locked versions by ctid: a TID scan
		// whatever the table's statistics say, where a k IN (...) join was
		// planned as a sequential scan of a small table and grew with its
		// dead rows. The deadline is judged again on the row deleted. A ctid
		// is safe to hand over here as it is not in sqlLockedLive: a version
		// too new for the snapshot is a key somebody has written since, which
		// missing only leaves for the next sweep.
		{ID: sqlkv.StmtSweep, SQL: `DELETE FROM {t} AS t WHERE t.ctid = ANY(ARRAY(SELECT s.ctid FROM {t} AS s ` +
			`WHERE s.exp <= ` + sqlNowOnce + ` - @grace::bigint ORDER BY s.exp LIMIT @limit FOR UPDATE SKIP LOCKED)) ` +
			`AND t.exp <= ` + sqlNowOnce + ` - @grace::bigint`},
		{ID: sqlkv.StmtGetAndTouch, SQL: sqlLock + `UPDATE {t} AS t SET ver = t.ver + 1, exp = ` + sqlDL +
			` FROM l WHERE ` + sqlLockedLive + ` RETURNING t.v`},

		{ID: sqlkv.StmtGetVersioned, SQL: `SELECT v, life, ver, exp FROM {t} AS t WHERE k = @k AND ` + sqlLive},
		{ID: sqlkv.StmtCreate, SQL: `INSERT INTO {t} AS t (k, v, life, ver, exp) VALUES (@k, @v, @life, 1, ` + sqlNewExp + `) ` +
			`ON CONFLICT (k) DO UPDATE SET life = EXCLUDED.life, ver = 1, v = EXCLUDED.v, exp = ` + sqlNewExp +
			` WHERE t.exp IS NOT NULL AND ` + sqlLapsed},
		{ID: sqlkv.StmtInsert, SQL: `INSERT INTO {t} (k, v, life, ver, exp) VALUES (@k, @v, @life, 1, ` + sqlNewExp + `)`},
		{ID: sqlkv.StmtReplace, SQL: sqlLock + `UPDATE {t} AS t SET ver = t.ver + 1, v = @v, exp = ` + sqlModeExp +
			` FROM l WHERE ` + sqlLockedLive},
		{ID: sqlkv.StmtCompareAndSwap, SQL: sqlLock + `UPDATE {t} AS t SET ver = t.ver + 1, v = @v, exp = ` + sqlModeExp +
			` FROM l WHERE l.life = @life AND l.ver = @ver AND ` + sqlLockedLive},
		{ID: sqlkv.StmtCompareAndDelete, SQL: sqlLockForDelete + `DELETE FROM {t} AS t ` +
			`USING l WHERE l.life = @life AND l.ver = @ver AND ` + sqlLockedLive},
		{ID: sqlkv.StmtRowForUpdate, SQL: `WITH l AS MATERIALIZED (SELECT v, life, ver, exp FROM {t} WHERE k = @k FOR UPDATE) ` +
			`SELECT v, life, ver, CASE WHEN l.exp IS NULL OR l.exp > ` + sqlClockNow + ` THEN 1 ELSE 0 END::bigint FROM l`},
		{ID: sqlkv.StmtRowRewrite, SQL: `UPDATE {t} AS t SET life = @life, ver = @ver, v = @v, exp = ` + sqlModeExp + ` WHERE k = @k`},
		{ID: sqlkv.StmtIncrementReturning, SQL: `INSERT INTO {t} AS t (k, v, life, ver, exp) VALUES (@k, @v, @life, 1, ` + sqlNewExp + `) ` +
			`ON CONFLICT (k) DO UPDATE SET ` + reclaim(`CASE WHEN c.lapsed THEN EXCLUDED.v `+
			`ELSE convert_to((encode(t.v, 'escape')::bigint + @delta::bigint)::text, 'UTF8') END`,
			`CASE WHEN c.lapsed THEN `+sqlNewExp+` ELSE t.exp END`) +
			` WHERE ` + sqlLapsed + ` OR ` + sqlCounter + ` RETURNING v`},
		{ID: sqlkv.StmtRevision, SQL: `SELECT ver FROM {t} AS t WHERE k = @k AND ` + sqlLive},
		{ID: sqlkv.StmtCompareAndSwapValue, SQL: sqlLockValue + `UPDATE {t} AS t SET ver = t.ver + 1, v = @v, exp = ` + sqlModeExp +
			` FROM l WHERE l.v = @old::bytea AND ` + sqlLockedLive},

		{ID: sqlkv.StmtScanFwd, SQL: kv + hi + liveOnce + asc},
		{ID: sqlkv.StmtScanFwdOpen, SQL: kv + liveOnce + asc},
		{ID: sqlkv.StmtScanRev, SQL: kv + hi + liveOnce + desc},
		{ID: sqlkv.StmtScanRevOpen, SQL: kv + liveOnce + desc},
		{ID: sqlkv.StmtKeysFwd, SQL: ko + hi + liveOnce + asc},
		{ID: sqlkv.StmtKeysFwdOpen, SQL: ko + liveOnce + asc},
		{ID: sqlkv.StmtKeysRev, SQL: ko + hi + liveOnce + desc},
		{ID: sqlkv.StmtKeysRevOpen, SQL: ko + liveOnce + desc},
		{ID: sqlkv.StmtLen, SQL: `SELECT count(*), coalesce(sum(octet_length(k) + octet_length(v)), 0)::bigint FROM {t} AS t ` +
			`WHERE t.exp IS NULL OR t.exp > ` + sqlNowOnce},
		{ID: sqlkv.StmtClear, SQL: `DELETE FROM {t}`},
		{ID: sqlkv.StmtDeleteRange, SQL: `DELETE FROM {t} WHERE k >= @lo AND k < @hi`},
		{ID: sqlkv.StmtDeleteFrom, SQL: `DELETE FROM {t} WHERE k >= @lo`},
		{ID: sqlkv.StmtLenRange, SQL: `SELECT count(*) FROM {t} AS t WHERE k >= @lo AND k < @hi` + liveOnce},
		{ID: sqlkv.StmtLenFrom, SQL: `SELECT count(*) FROM {t} AS t WHERE k >= @lo` + liveOnce},

		{ID: sqlkv.StmtGetManyArray, SQL: `SELECT k, v FROM {t} AS t WHERE k = ANY(@keys::bytea[]) AND ` + sqlLive},
		{ID: sqlkv.StmtDeleteManyArray, SQL: `DELETE FROM {t} WHERE k = ANY(@keys::bytea[])`},

		// The locks are taken in key order, as the rows are returned, so
		// that two flushes over the same keys cannot deadlock each other;
		// the clock is read after the aggregate, so after the last lock was
		// granted.
		{ID: sqlkv.StmtTxnLock, SQL: `WITH l AS (SELECT k FROM {t} WHERE k = ANY(@keys::bytea[]) ORDER BY k FOR UPDATE) ` +
			`SELECT c.n, ` + sqlClockNow + ` FROM (SELECT count(*)::bigint AS n FROM l) AS c`},
		{ID: sqlkv.StmtClock, SQL: `SELECT ` + sqlNow},
	}
}
