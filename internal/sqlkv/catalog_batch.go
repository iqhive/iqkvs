package sqlkv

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
