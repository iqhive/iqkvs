package fakedb

import "github.com/iqhive/iqkvs/internal/sqlkv"

// ttlSpec returns the ttl-point group's strategies for an engine: SQLite's
// sweep deletes what a LIMIT subquery on the expiry index names, inside the
// write transaction; PostgreSQL's skips locked rows and re-checks the deadline
// on each; MySQL's is DELETE ... ORDER BY exp LIMIT n in a READ COMMITTED
// transaction of its own (New; Open runs it as one autocommit statement on
// its READ COMMITTED sessions, which Variants sets).
func ttlSpec(e sqlkv.Engine) sqlkv.TTLSpec {
	switch e {
	case sqlkv.EngineSQLite:
		return sqlkv.TTLSpec{Sweep: sqlkv.SweepLimitSubquery}
	case sqlkv.EnginePostgres:
		return sqlkv.TTLSpec{Sweep: sqlkv.SweepSkipLocked}
	case sqlkv.EngineMySQL:
		return sqlkv.TTLSpec{Sweep: sqlkv.SweepOrderLimit}
	default:
		return sqlkv.TTLSpec{}
	}
}
