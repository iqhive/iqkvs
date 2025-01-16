package sqlkv

// The enumeration statements, identifiers 200 to 249. A page is keyset paged:
// a forward page starts at @lo inclusive and a reverse page ends before @hi,
// so that the next page needs only the last key of the one before.
const (
	// StmtScanFwd reads live rows' keys, values, lives, counters and
	// deadlines in [@lo, @hi), ascending, at most @limit.
	StmtScanFwd StmtID = 200
	// StmtScanFwdOpen is StmtScanFwd with no upper bound.
	StmtScanFwdOpen StmtID = 201
	// StmtScanRev is StmtScanFwd descending.
	StmtScanRev StmtID = 202
	// StmtScanRevOpen is StmtScanRev with no upper bound.
	StmtScanRevOpen StmtID = 203
	// StmtKeysFwd is StmtScanFwd without the values.
	StmtKeysFwd StmtID = 204
	// StmtKeysFwdOpen is StmtScanFwdOpen without the values.
	StmtKeysFwdOpen StmtID = 205
	// StmtKeysRev is StmtScanRev without the values.
	StmtKeysRev StmtID = 206
	// StmtKeysRevOpen is StmtScanRevOpen without the values.
	StmtKeysRevOpen StmtID = 207
	// StmtLen counts the live rows and sums their keys' and values' bytes.
	StmtLen StmtID = 208
	// StmtClear deletes every row.
	StmtClear StmtID = 209
	// StmtDeleteRange deletes the rows in [@lo, @hi).
	StmtDeleteRange StmtID = 210
	// StmtDeleteFrom deletes the rows at or after @lo.
	StmtDeleteFrom StmtID = 211
	// StmtLenRange counts the live rows in [@lo, @hi): LenPrefix.
	StmtLenRange StmtID = 212
	// StmtLenFrom counts the live rows at or after @lo.
	StmtLenFrom StmtID = 213
)

// scanCatalog is the enumeration statements' share of the catalogue.
func scanCatalog() []CatalogEntry {
	return []CatalogEntry{
		{ID: StmtScanFwd, Name: "scan_fwd", Rows: true},
		{ID: StmtScanFwdOpen, Name: "scan_fwd_open", Rows: true},
		{ID: StmtScanRev, Name: "scan_rev", Rows: true},
		{ID: StmtScanRevOpen, Name: "scan_rev_open", Rows: true},
		{ID: StmtKeysFwd, Name: "keys_fwd", Rows: true},
		{ID: StmtKeysFwdOpen, Name: "keys_fwd_open", Rows: true},
		{ID: StmtKeysRev, Name: "keys_rev", Rows: true},
		{ID: StmtKeysRevOpen, Name: "keys_rev_open", Rows: true},
		{ID: StmtLen, Name: "len", Rows: true},
		{ID: StmtClear, Name: "clear", Write: true},
		{ID: StmtDeleteRange, Name: "delete_range", Write: true},
		{ID: StmtDeleteFrom, Name: "delete_from", Write: true},
		{ID: StmtLenRange, Name: "len_range", Rows: true},
		{ID: StmtLenFrom, Name: "len_from", Rows: true},
	}
}

// The batch statements, identifiers 250 to 279: row-group statements, for an
// engine with no array parameters (MySQL). An engine that supplies none runs
// its batches as point statements inside one transaction, or in a pipeline.
const (
	// StmtGetManyRows reads the live rows among a row group of keys.
	StmtGetManyRows StmtID = 250
	// StmtSetManyRows upserts a row group of keys, values, lives and
	// expiries in milliseconds (0 for none), with Set's reclaim of a lapsed
	// row.
	StmtSetManyRows StmtID = 251
	// StmtDeleteManyRows deletes a row group of keys.
	StmtDeleteManyRows StmtID = 252
	// StmtGetManyArray reads the live rows among an array of keys, @keys,
	// in one statement (PostgreSQL).
	StmtGetManyArray StmtID = 253
	// StmtDeleteManyArray deletes an array of keys, @keys (PostgreSQL).
	StmtDeleteManyArray StmtID = 254
)

// batchCatalog is the batch statements' share of the catalogue.
func batchCatalog() []CatalogEntry {
	return []CatalogEntry{
		{ID: StmtGetManyRows, Name: "get_many_rows", Rows: true, RowGroup: true},
		{ID: StmtSetManyRows, Name: "set_many_rows", Write: true, RowGroup: true},
		{ID: StmtDeleteManyRows, Name: "delete_many_rows", Write: true, RowGroup: true},
		{ID: StmtGetManyArray, Name: "get_many_array", Rows: true},
		{ID: StmtDeleteManyArray, Name: "delete_many_array", Write: true},
	}
}

// The foundation's statements, identifiers 1 to 49: what every store has.
const (
	// StmtPing is a liveness check that touches no table.
	StmtPing StmtID = 1
	// StmtMeta reads the meta row: schema_version, store_id, layout.
	StmtMeta StmtID = 2
	// StmtGet reads a live key's value.
	StmtGet StmtID = 3
	// StmtSet writes a value with no deadline, reclaiming a lapsed row with
	// a fresh life and ver 1.
	StmtSet StmtID = 4
	// StmtDelete removes a key.
	StmtDelete StmtID = 5
)

// pointCatalog is the foundation's share of the catalogue.
func pointCatalog() []CatalogEntry {
	return []CatalogEntry{
		{ID: StmtPing, Name: "ping", Rows: true},
		{ID: StmtMeta, Name: "meta", Rows: true},
		{ID: StmtGet, Name: "get", Rows: true},
		{ID: StmtSet, Name: "set", Write: true},
		{ID: StmtDelete, Name: "delete", Write: true},
	}
}

// The expiry statements, identifiers 100 to 149.
const (
	// StmtSetTTL writes a value with a deadline of now plus @ttl
	// milliseconds, reclaiming a lapsed row as Set does.
	StmtSetTTL StmtID = 100
	// StmtExists reads whether a live row exists, without its value.
	StmtExists StmtID = 101
	// StmtExpiration reads a live row's deadline and the now that judged it
	// live, in Unix milliseconds: one reading of the clock, so that the
	// remaining time of a row it returns is never zero or less.
	StmtExpiration StmtID = 102
	// StmtTouch sets a live row's deadline to now plus @ttl and moves its
	// write counter.
	StmtTouch StmtID = 103
	// StmtPersist clears a live row's deadline and moves its write counter.
	StmtPersist StmtID = 104
	// StmtSweep deletes at most @limit rows whose deadline is at or before
	// now less @grace milliseconds, earliest first, re-checking the deadline
	// on each row it deletes, so a key written again meanwhile survives.
	StmtSweep StmtID = 105
)

// ttlCatalog is the expiry statements' share of the catalogue.
func ttlCatalog() []CatalogEntry {
	return []CatalogEntry{
		{ID: StmtSetTTL, Name: "set_ttl", Write: true},
		{ID: StmtExists, Name: "exists", Rows: true},
		{ID: StmtExpiration, Name: "expiration", Rows: true},
		{ID: StmtTouch, Name: "touch", Write: true},
		{ID: StmtPersist, Name: "persist", Write: true},
		{ID: StmtSweep, Name: "sweep", Write: true},
	}
}

// The transaction statements, identifiers 280 to 299 of the batches-txn
// group's range (the batch statements take 250 to 279).
const (
	// StmtTxnGetLocking reads a live row's value and deadline, locking the
	// row, and an absent key's gap, until the transaction ends: MySQL's
	// Txn reads, whose locks are what make its transactions serializable.
	StmtTxnGetLocking StmtID = 280
	// StmtTxnLock locks every row of @keys in ascending key order and
	// returns how many it locked and the engine's clock read after the
	// locks were granted: PostgreSQL's Txn flush, where a row changed since
	// the transaction's snapshot fails with a serialization failure, and
	// its atomic delete, which locks the rows a concurrent writer would
	// otherwise change under it.
	StmtTxnLock StmtID = 281
	// StmtClock returns the engine's clock in Unix milliseconds, or @now
	// when it is bound: the instant a networked engine's Txn flush holds
	// its reads to, and a consistent scan judges every page by.
	StmtClock StmtID = 282
)

// txnCatalog is the transaction statements' share of the catalogue.
func txnCatalog() []CatalogEntry {
	return []CatalogEntry{
		{ID: StmtTxnGetLocking, Name: "txn_get_locking", Rows: true},
		{ID: StmtTxnLock, Name: "txn_lock", Rows: true},
		{ID: StmtClock, Name: "clock", Rows: true},
	}
}

// The versioned-write statements, identifiers 150 to 199.
const (
	// StmtGetVersioned reads a live row's value, life and write counter.
	StmtGetVersioned StmtID = 150
	// StmtCreate inserts a row, or reclaims a lapsed one with a fresh life
	// and a write counter of one, in one statement that changes no live
	// row: one row affected means created. SQLite and PostgreSQL supply it.
	StmtCreate StmtID = 151
	// StmtInsert is a plain INSERT with a write counter of one and a
	// deadline when @ttl is not zero. A duplicate key is its only refusal
	// that means the key exists. Increment's insert arm uses it, and so does
	// MySQL's Create, whose upsert would read its rows-affected count through
	// clientFoundRows.
	StmtInsert StmtID = 152
	// StmtDeleteLapsed deletes a row only if it has lapsed (MySQL's Create).
	StmtDeleteLapsed StmtID = 153
	// StmtReplace rewrites a live row's value and deadline by @expmode and
	// moves its write counter.
	StmtReplace StmtID = 154
	// StmtCompareAndSwap is StmtReplace conditioned on @life and @ver.
	StmtCompareAndSwap StmtID = 155
	// StmtCompareAndDelete deletes a live row whose life and write counter
	// are @life and @ver.
	StmtCompareAndDelete StmtID = 156
	// StmtRowForUpdate reads a row, lapsed or not, with whether it is live,
	// locking it where the engine locks rows: the read of every composed
	// read-modify-write.
	StmtRowForUpdate StmtID = 157
	// StmtRowRewrite writes a row's life, write counter and value as given
	// and its deadline by @expmode: the write of a composed
	// read-modify-write over a row StmtRowForUpdate found.
	StmtRowRewrite StmtID = 158
	// StmtIncrementReturning is Increment in one statement that returns the
	// counter's new value: an upsert that inserts @v (the delta's text) with
	// a deadline when @ttl is not zero, resets a lapsed row the same way
	// with a fresh life and ver 1, and adds @delta to a live row's value,
	// keeping its deadline and moving ver, only when that value is a
	// canonical decimal int64 and the sum is one too. A live row that is not
	// returns no row and is left alone. SQLite and PostgreSQL supply it; the
	// core drains its rows before it resets it.
	StmtIncrementReturning StmtID = 159
	// StmtIncrementInsertID is StmtIncrementReturning for an engine with no
	// RETURNING (MySQL): it reports one row affected for an insert, whose
	// value is the delta, and two for an update, whose new value is the
	// statement's LAST_INSERT_ID(expr); a live row that is not a counter, or
	// whose sum would overflow, fails the statement with a numeric overflow
	// and changes nothing.
	StmtIncrementInsertID StmtID = 160
	// StmtRevision reads a live row's write counter: Revision.
	StmtRevision StmtID = 161
	// StmtCompareAndSwapValue is StmtReplace conditioned on the live row's
	// value being @old, byte for byte.
	StmtCompareAndSwapValue StmtID = 162
	// StmtGetAndTouch sets a live row's deadline to now plus @ttl, moves its
	// write counter and returns its value, in one statement (PostgreSQL's
	// UPDATE ... RETURNING). An engine without it composes GetAndTouch from
	// StmtTouch and StmtGet in one write transaction.
	StmtGetAndTouch StmtID = 163
	// StmtSwapLocked rewrites an existing row, locked by a FOR UPDATE
	// subquery, returning the value it replaced and whether that was live;
	// no row when the key has none: SwapLockedUpdateThenInsert (PostgreSQL
	// 15 to 17), whose insert arm is StmtCreate.
	StmtSwapLocked StmtID = 165
	// StmtGetTouched reads the value of the row a StmtTouch earlier in the
	// same transaction rewrote and holds, without judging its liveness
	// again: the Touch judged it, and a deadline shorter than one round trip
	// may have passed by the time a second statement reads its own clock.
	// GetAndTouch's composed form reads with it when the engine supplies it,
	// and with StmtGet otherwise, which is right only on an engine whose
	// two statements share one bound clock (SQLite).
	StmtGetTouched StmtID = 166
)

// versionCatalog is the versioned-write statements' share of the catalogue.
func versionCatalog() []CatalogEntry {
	return []CatalogEntry{
		{ID: StmtGetVersioned, Name: "get_versioned", Rows: true},
		{ID: StmtCreate, Name: "create", Write: true},
		{ID: StmtInsert, Name: "insert", Write: true},
		{ID: StmtDeleteLapsed, Name: "delete_lapsed", Write: true},
		{ID: StmtReplace, Name: "replace", Write: true},
		{ID: StmtCompareAndSwap, Name: "compare_and_swap", Write: true},
		{ID: StmtCompareAndDelete, Name: "compare_and_delete", Write: true},
		{ID: StmtRowForUpdate, Name: "row_for_update", Rows: true},
		{ID: StmtRowRewrite, Name: "row_rewrite", Write: true},
		{ID: StmtIncrementReturning, Name: "increment_returning", Write: true, Rows: true},
		{ID: StmtIncrementInsertID, Name: "increment_insert_id", Write: true},
		{ID: StmtRevision, Name: "revision", Rows: true},
		{ID: StmtCompareAndSwapValue, Name: "compare_and_swap_value", Write: true},
		{ID: StmtGetAndTouch, Name: "get_and_touch", Write: true, Rows: true},

		{ID: StmtSwapLocked, Name: "swap_locked", Write: true, Rows: true},
		{ID: StmtGetTouched, Name: "get_touched", Rows: true},
	}
}
