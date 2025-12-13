package fakedb

import "github.com/iqhive/iqkvs/internal/sqlkv"

// versionsSpec returns the versions group's strategies for an engine: every
// engine's Increment is one guarded statement; Swap is a read and an upsert
// in the write transaction on SQLite, the upsert returning the row it
// replaced on PostgreSQL 18 (Variants sets the locked rewrite PostgreSQL 15
// to 17 run), and a locking read-modify-write on MySQL.
func versionsSpec(e sqlkv.Engine) sqlkv.VersionSpec {
	switch e {
	case sqlkv.EngineSQLite:
		return sqlkv.VersionSpec{Counter: sqlkv.CounterGuarded, Swap: sqlkv.SwapGoRMW}
	case sqlkv.EnginePostgres:
		return sqlkv.VersionSpec{Counter: sqlkv.CounterGuarded, Swap: sqlkv.SwapReturningOld}
	case sqlkv.EngineMySQL:
		return sqlkv.VersionSpec{Counter: sqlkv.CounterGuarded, Swap: sqlkv.SwapLockingRMW}
	default:
		return sqlkv.VersionSpec{}
	}
}
