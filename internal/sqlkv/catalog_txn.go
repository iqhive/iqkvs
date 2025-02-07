package sqlkv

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
