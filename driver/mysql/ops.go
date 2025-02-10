package mysql

import (
	"context"
	"database/sql/driver"
	"errors"
	gomysql "github.com/go-sql-driver/mysql"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sqlkv"
	"iter"
	"net"
	"slices"
	"strconv"
	"time"
)

// The operations below forward to internal/sqlkv, whose comments give their
// semantics in full. A capability the descriptor does not advertise is
// withdrawn from Features, so a caller who asks through it never reaches the
// method.

// SetTTL stores value under key with an expiry, which must be positive.
func (s *Store) SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	return s.core.SetTTL(ctx, key, value, ttl)
}

// Exists reports whether key holds a live value, without reading it.
func (s *Store) Exists(ctx context.Context, key string) (bool, error) { return s.core.Exists(ctx, key) }

// Expiration reports key's deadline, judged on the clock that judges
// liveness.
func (s *Store) Expiration(ctx context.Context, key string) (iqkvs.ExpirationInfo, error) {
	return s.core.Expiration(ctx, key)
}

// Touch gives a live key a new expiry and reports whether there was one. It
// moves the key's version.
func (s *Store) Touch(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	return s.core.Touch(ctx, key, ttl)
}

// Persist clears a live key's expiry and reports whether there was a key. It
// moves the key's version.
func (s *Store) Persist(ctx context.Context, key string) (bool, error) {
	return s.core.Persist(ctx, key)
}

// GetVersioned returns a live value with the token a later write can be
// conditioned on.
func (s *Store) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	return s.core.GetVersioned(ctx, key)
}

// Create writes key only if it holds no live value; a lapsed key counts as
// absent.
func (s *Store) Create(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	return s.core.Create(ctx, key, value, o)
}

// Replace writes key only if it holds a live value.
func (s *Store) Replace(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) (bool, error) {
	return s.core.Replace(ctx, key, value, o)
}

// CompareAndSwap writes key only if its live value carries expected; the
// zero version expects no live value.
func (s *Store) CompareAndSwap(ctx context.Context, key string, expected iqkvs.Version,
	replacement []byte, o iqkvs.WriteOptions,
) (bool, iqkvs.Version, error) {
	return s.core.CompareAndSwap(ctx, key, expected, replacement, o)
}

// CompareAndDelete deletes key only if its live value carries expected.
func (s *Store) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	return s.core.CompareAndDelete(ctx, key, expected)
}

// Increment adds delta to a decimal counter, creating it at delta with an
// expiry of ttl (none when zero) if key holds no live value.
func (s *Store) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	return s.core.Increment(ctx, key, delta, ttl)
}

// Scan enumerates live entries in bytewise key order, a keyset page at a
// time.
func (s *Store) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return s.core.Scan(ctx, o)
}

// Keys enumerates live keys in bytewise order.
func (s *Store) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	return s.core.Keys(ctx, o)
}

// Len counts the live entries; it reads every one.
func (s *Store) Len(ctx context.Context) (int64, error) { return s.core.Len(ctx) }

// Bytes sums the live entries' key and value lengths; it reads every one.
func (s *Store) Bytes(ctx context.Context) (int64, error) { return s.core.Bytes(ctx) }

// Clear deletes every entry in the store's table.
func (s *Store) Clear(ctx context.Context) error { return s.core.Clear(ctx) }

// DeletePrefix deletes every key beginning with prefix in one statement.
func (s *Store) DeletePrefix(ctx context.Context, prefix string) error {
	return s.core.DeletePrefix(ctx, prefix)
}

// GetMany reads several keys; the results are in the order of keys.
func (s *Store) GetMany(ctx context.Context, keys []string, dst []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	return s.core.GetMany(ctx, keys, dst)
}

// SetMany writes several keys in one transaction, in ascending key order.
func (s *Store) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	return s.core.SetMany(ctx, items)
}

// DeleteMany deletes several keys in one transaction, in ascending key order.
func (s *Store) DeleteMany(ctx context.Context, keys []string) error {
	return s.core.DeleteMany(ctx, keys)
}

// Sweep removes rows whose deadline passed more than SweepGrace ago, at most
// limit of them or every one when limit is zero, in batches of SweepBatch,
// and reports how many it removed. A lapsed row is never served whether or
// not it is swept; sweeping reclaims its space. A key written again while a
// sweep runs keeps its new value.
func (s *Store) Sweep(ctx context.Context, limit int) (int, error) { return s.core.Sweep(ctx, limit) }

// Revision returns key's write counter: one when the key is created, and
// again when it is written after a delete or a lapse; every write to a live
// key moves it by one, Touch and Persist included.
func (s *Store) Revision(ctx context.Context, key string) (uint64, bool, error) {
	return s.core.Revision(ctx, key)
}

// CompareAndSwapValue writes key only if its live value is old, byte for
// byte, in one conditional UPDATE. An absent or lapsed key matches nothing.
func (s *Store) CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte,
	o iqkvs.WriteOptions,
) (bool, error) {
	return s.core.CompareAndSwapValue(ctx, key, old, replacement, o)
}

// LenPrefix counts the live entries under prefix in one statement over the
// key range; it reads every row in the range.
func (s *Store) LenPrefix(ctx context.Context, prefix string) (int64, error) {
	return s.core.LenPrefix(ctx, prefix)
}

// GetAndTouch returns key's live value and gives it a new expiry, ttl from
// now, which must be positive. It is a write: it moves the key's version.
func (s *Store) GetAndTouch(ctx context.Context, key string, ttl time.Duration) ([]byte, bool, error) {
	return s.core.GetAndTouch(ctx, key, ttl)
}

// Swap stores value under key and returns the live value it replaced; a
// lapsed key counts as absent.
func (s *Store) Swap(ctx context.Context, key string, value []byte, o iqkvs.WriteOptions) ([]byte, bool, error) {
	return s.core.Swap(ctx, key, value, o)
}

// View calls fn with key's live value without copying it, where the client
// lends its buffer; the slice is valid only while fn runs and must not be
// kept or modified. fn's error is returned unchanged.
func (s *Store) View(ctx context.Context, key string, fn func(value []byte) error) (bool, error) {
	return s.core.View(ctx, key, fn)
}

// txnSpec is MySQL's and MariaDB's transactions.
//
// Txn begins REPEATABLE READ and reads every key with SELECT ... FOR UPDATE,
// which holds the row, or the gap where an absent key would be, until the
// transaction ends; its writes are buffered and applied in key order at the
// end, once the keys it only writes are locked the same way, every write
// judged by one reading of the server's clock taken after the last lock.
// Every key it reads or writes is therefore locked from its first use to
// COMMIT, which is two-phase locking, and the descriptor publishes
// Serializable: the anomaly suite (item 6) tries to refute it on both
// servers. A lock wait that times out (1205) is not retried, and the
// transaction is rolled back whole rather than left with the statement
// undone.
//
// An atomic delete is one REPEATABLE READ transaction, so that its DELETEs
// lock the gaps of absent keys and no key of the batch is inserted between
// two of its statements.
func txnSpec() sqlkv.TxnSpec {
	return sqlkv.TxnSpec{
		Begin:     sqlkv.TxRepeatableRead,
		Reads:     sqlkv.ReadsLocking,
		FlushLock: sqlkv.FlushLockNone,
		Isolation: iqkvs.Serializable,
		Atomic:    sqlkv.TxRepeatableRead,
	}
}

// txnStatements are the transactions' statements: Txn's locking read, and
// the clock its flush holds its reads to and a consistent scan judges every
// page by.
//
// The clock reads the meta table's row, not nothing: InnoDB takes a
// REPEATABLE READ snapshot at the first consistent read of a table, not at
// START TRANSACTION, so a clock that read no table left the snapshot to the
// walk's first page, a round trip later, and a write committed in between
// was visible to a walk that judged liveness at the earlier clock. Reading
// the clock from an InnoDB table takes the snapshot in the same statement.
// The store's role already has SELECT on the meta table, and its row always
// exists.
func txnStatements(flavour) []sqlkv.Statement {
	return []sqlkv.Statement{
		{ID: sqlkv.StmtTxnGetLocking, SQL: `SELECT v, exp FROM {t} WHERE k = @k AND ` + sqlLive + ` FOR UPDATE`},
		{ID: sqlkv.StmtClock, SQL: `SELECT ` + sqlStartNow + ` FROM {meta} WHERE id = 1`},
	}
}

// Txn runs fn in a transaction: REPEATABLE READ, fn's reads locking what
// they read and its writes buffered, then applied in key order and
// committed. fn runs again only when the attempt failed with a deadlock
// (1213), MariaDB's record-changed error (1020), or a key it read live lapsed
// before the commit, bounded by Config.TxnAttempts with a jittered pause. fn
// must reach the store only through its Tx: a write through the store to a
// key the transaction has read waits for the transaction's lock.
func (s *Store) Txn(ctx context.Context, fn func(iqkvs.Tx) error) error { return s.core.Txn(ctx, fn) }

// TxnWithOptions runs fn in a transaction as Txn does, bounded by
// o.MaxAttempts.
func (s *Store) TxnWithOptions(ctx context.Context, o iqkvs.TxnOptions, fn func(iqkvs.Tx) error) error {
	return s.core.TxnWithOptions(ctx, o, fn)
}

// AtomicSetMany writes every item or none: SetMany's statements, in one
// statement or one transaction. An invalid item, or a batch beyond
// Config.MaxBatchOps or MaxBatchBytes, refuses the whole batch before
// anything is sent.
func (s *Store) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	return s.core.AtomicSetMany(ctx, items)
}

// AtomicDeleteMany removes every key or none, in one REPEATABLE READ
// transaction.
func (s *Store) AtomicDeleteMany(ctx context.Context, keys []string) error {
	return s.core.AtomicDeleteMany(ctx, keys)
}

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

// classify maps a server or client error to the core's class. The numbers
// are MySQL's and MariaDB's own; both flavours share every one used here.
func classify(err error) sqlkv.Class {
	var me *gomysql.MySQLError
	if errors.As(err, &me) {
		switch me.Number {
		case 1213, 1020, 1180:
			return sqlkv.ClassConflict
		case 1205, 3024:
			return sqlkv.ClassLockTimeout
		case 1062, 1586:
			return sqlkv.ClassUniqueViolation
		case 1290, 1792, 1836:
			return sqlkv.ClassReadOnly
		case 1243, 1615:
			return sqlkv.ClassSchemaDrift
		case 1146, 1054, 1142, 1143, 1044, 1049:
			return sqlkv.ClassSchema
		case 1045, 1251, 3159:
			return sqlkv.ClassAuth
		case 1406, 1153, 1301:
			return sqlkv.ClassTooLarge
		case 1690:
			return sqlkv.ClassNumericOverflow
		case 1048, 1366, 1292:
			return sqlkv.ClassInvalidInput
		case 1114, 1021, 1041, 1461, 1135:
			return sqlkv.ClassCapacity
		case 1040, 1053, 1077, 1152, 1158, 1159, 1160, 1161, 1927:
			return sqlkv.ClassUnavailable
		}
		return sqlkv.ClassUnknown
	}
	// ErrNoTLS is a server whose greeting offers no TLS to a connection that
	// demands it, which fails rather than step down: a connection Open's pool
	// dials at a TLS floor, which floorConnector reports as the floor's
	// refusal, or one of a borrowed pool whose caller set TLS without a
	// fallback. The same configuration meets the same refusal however long a
	// caller waits, so it is an authentication failure, never retried, as
	// the SQL driver design has a connection below the floor fail. go-sql-driver returns
	// it while it reads the greeting, before anything is sent, so no write it
	// fails was applied.
	if errors.Is(err, gomysql.ErrNoTLS) {
		return sqlkv.ClassAuth
	}
	if errors.Is(err, gomysql.ErrInvalidConn) || errors.Is(err, driver.ErrBadConn) || errors.Is(err, gomysql.ErrPktSync) ||
		errors.Is(err, gomysql.ErrPktSyncMul) || errors.Is(err, gomysql.ErrBusyBuffer) {
		return sqlkv.ClassUnavailable
	}
	if errors.As(err, new(net.Error)) {
		return sqlkv.ClassUnavailable
	}
	return sqlkv.ClassUnknown
}

// code is the server's error number, for an error's text.
func code(err error) string {
	var me *gomysql.MySQLError
	if errors.As(err, &me) {
		return strconv.Itoa(int(me.Number))
	}
	return ""
}

// prepareRefused recognises the server's refusal to prepare a statement for
// want of room (max_prepared_stmt_count), raised at PREPARE before anything
// runs.
func prepareRefused(err error) bool {
	var me *gomysql.MySQLError
	ok := errors.As(err, &me)
	return ok && me.Number == 1461
}
