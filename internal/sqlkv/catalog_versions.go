package sqlkv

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
	// StmtSwap is Set's upsert, its deadline by @expmode, returning the row
	// it replaced, the value and whether it was live, or no previous value
	// when it inserted: SwapReturningOld (PostgreSQL 18's RETURNING old).
	StmtSwap StmtID = 164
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
		{ID: StmtSwap, Name: "swap", Write: true, Rows: true},
		{ID: StmtSwapLocked, Name: "swap_locked", Write: true, Rows: true},
		{ID: StmtGetTouched, Name: "get_touched", Rows: true},
	}
}
