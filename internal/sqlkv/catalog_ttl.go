package sqlkv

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
