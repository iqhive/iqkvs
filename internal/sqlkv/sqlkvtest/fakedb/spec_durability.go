package fakedb

import "github.com/iqhive/iqkvs/internal/sqlkv"

// durabilitySpec returns the sqlite-durability group's strategies for an engine. Every engine's
// are unset until its group fills them:
//   - SQLite: sqlite-durability.
//   - PostgreSQL: none: Flush is withdrawn on PostgreSQL.
//   - MySQL: none: Flush is withdrawn on MySQL.
func durabilitySpec(sqlkv.Engine) sqlkv.DurabilitySpec { return sqlkv.DurabilitySpec{} }
