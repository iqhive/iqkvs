package fakedb

import "github.com/iqhive/iqkvs/internal/sqlkv"

// scanSpec returns the scans group's strategies for an engine. Every engine's
// are unset until its group fills them:
//   - SQLite: scans.
//   - PostgreSQL: scans, confirmed by pg-ops-b.
//   - MySQL: scans, confirmed by mysql-ops-b.
func scanSpec(sqlkv.Engine) sqlkv.ScanSpec { return sqlkv.ScanSpec{} }
