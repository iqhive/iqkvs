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
