package sqlkv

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
