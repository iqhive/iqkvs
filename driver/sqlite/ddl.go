package sqlite

import (
	"errors"
	"fmt"

	"github.com/ncruces/go-sqlite3"

	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// DDL returns the statements that provision a store's tables, for the
// configuration's table name, in the order they run. Open runs them only
// under Config.Create; an administrator who provisions the file instead runs
// these, and then sets the journal mode with PRAGMA journal_mode = WAL.
//
// The data table is a rowid table, STRICT, keyed by the BLOB k, with a
// partial index on the deadline; the meta table holds one row naming the
// layout's version and the store's identity, 16 random bytes whose first
// eight are in every version token and cursor. Every statement is
// idempotent: a table or index that exists is kept, and a meta row that
// exists keeps its store_id.
//
// It is pure: it reads only Config.Table, and performs no input or output.
func DDL(cfg Config) ([]string, error) {
	table := cfg.Table
	if table == "" {
		table = DefaultTable
	}
	if err := (sqlkv.Names{Table: table}).Validate(); err != nil {
		return nil, invalidConfig("Table", "must match ^[A-Za-z_][A-Za-z0-9_]{0,46}$")
	}
	t := `"` + table + `"`
	meta := `"` + table + `_meta"`
	exp := `"` + table + `_exp"`
	return []string{
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (k BLOB NOT NULL PRIMARY KEY, v BLOB NOT NULL, `+
			`life INTEGER NOT NULL, ver INTEGER NOT NULL, exp INTEGER) STRICT`, t),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON %s (exp) WHERE exp IS NOT NULL`, exp, t),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (id INTEGER NOT NULL PRIMARY KEY CHECK (id = 1), `+
			`schema_version INTEGER NOT NULL, store_id BLOB NOT NULL CHECK (length(store_id) = 16), `+
			`layout TEXT NOT NULL) STRICT`, meta),
		fmt.Sprintf(`INSERT INTO %s (id, schema_version, store_id, layout) `+
			`VALUES (1, 1, randomblob(16), 'row-per-key') ON CONFLICT (id) DO NOTHING`, meta),
	}, nil
}

// execDDL runs provisioning statements in one write transaction, so that a
// failure leaves nothing half made. It is the one function in this package
// that hands ncruces text that is not a constant or a rendered statement,
// and the text it hands over is what DDL built from a validated table name.
func execDDL(conn *sqlite3.Conn, stmts []string) error {
	if err := conn.Exec(sqlBeginImmediate); err != nil {
		return err
	}
	for _, s := range stmts {
		if err := conn.Exec(s); err != nil {
			return errors.Join(err, conn.Exec(sqlRollback))
		}
	}
	return conn.Exec(sqlCommit)
}
