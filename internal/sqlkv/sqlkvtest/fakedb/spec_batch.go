package fakedb

import "github.com/iqhive/iqkvs/internal/sqlkv"

// batchSpec returns the batches-txn group's strategies for an engine. Every engine's
// are unset until its group fills them:
//   - SQLite: batches-txn.
//   - PostgreSQL: batches-txn, confirmed by pg-ops-b.
//   - MySQL: batches-txn, confirmed by mysql-ops-b.
func batchSpec(sqlkv.Engine) sqlkv.BatchSpec { return sqlkv.BatchSpec{} }
