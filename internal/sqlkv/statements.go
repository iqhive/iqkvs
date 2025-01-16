package sqlkv

import "slices"

// StmtID identifies a statement in the catalogue. The core owns the meaning
// of each; an engine supplies only its text.
type StmtID uint16

// CatalogEntry is what the core knows about a statement: what it is called
// and how it runs. The engine knows nothing of this and the core knows
// nothing of the text, which is what lets several groups and several engines
// add statements without editing each other's files.
type CatalogEntry struct {
	// ID is the statement's identifier.
	ID StmtID
	// Name is a short snake_case name, unique in the catalogue, used in
	// golden files, plans, the fake driver's statement text and the audit.
	Name string
	// Write says the statement changes the table.
	Write bool
	// Rows says the statement returns rows, including a RETURNING clause,
	// which must be drained before the statement is reset.
	Rows bool
	// RowGroup says the statement's text has one row group,
	// {rows}...{/rows}, rendered once per row bucket of the engine's
	// dialect: a multi-row statement for an engine with no array
	// parameters (MySQL). The renderer refuses a group the entry does not
	// declare and an entry that declares one its text lacks.
	RowGroup bool
}

// Statement is an engine's text for one catalogue entry, in slot SQL.
type Statement struct {
	// ID is the catalogue entry this text implements.
	ID StmtID
	// SQL is the text, in slot SQL: identifiers {t}, {meta} and
	// {exp_index}, parameters @name, for a row-group statement one
	// {rows}...{/rows}, and in MySQL's dialect the session variable
	// {lapsed}. It must be a constant.
	SQL string
}

// catalogGroup is one group's share of the catalogue: its range of
// identifiers and its entries. The ranges are fixed so that groups working in
// parallel never choose the same identifier.
type catalogGroup struct {
	name    string
	lo, hi  StmtID
	entries func() []CatalogEntry
}

// catalogGroups returns every group's share, in identifier order. Each
// group's entries are in a file of its own, catalog_<group>.go.
func catalogGroups() []catalogGroup {
	return []catalogGroup{
		{"foundation", 1, 49, pointCatalog},
		{"ttl-point", 100, 149, ttlCatalog},
		{"versions", 150, 199, versionCatalog},
		{"scans", 200, 249, scanCatalog},
		{"batches-txn", 250, 299, func() []CatalogEntry { return slices.Concat(batchCatalog(), txnCatalog()) }},
		{"sqlite-durability", 300, 329, durabilityCatalog},
		{"pg-ops-a", 400, 449, pgACatalog},
		{"pg-ops-b", 450, 499, pgBCatalog},
		{"mysql-ops-a", 500, 549, myACatalog},
		{"mysql-ops-b", 550, 599, myBCatalog},
	}
}

// Catalog returns every statement the core knows, in identifier order.
func Catalog() []CatalogEntry {
	var out []CatalogEntry
	for _, g := range catalogGroups() {
		out = append(out, g.entries()...)
	}
	slices.SortFunc(out, func(a, b CatalogEntry) int { return int(a.ID) - int(b.ID) })
	return out
}

// maxStmtID bounds the identifiers, so that a rendered table can be a slice
// indexed by identifier.
const maxStmtID = 599
