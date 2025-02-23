package postgres

import "github.com/iqhive/iqkvs/internal/sqlkv"

// CounterFallbacks reads the core's count of Increments its guarded
// statement refused, for the shared suite's differential.
func CounterFallbacks(s *Store) int64 { return s.core.CounterFallbacks() }

// Statements returns every statement the store renders, for the shared
// suite's plan check.
func Statements(s *Store) sqlkv.Table { return s.core.Table() }

// SpecFor is the spec a store builds for a server of the given
// server_version_num, for the shared suite's check that the fake's
// PostgreSQL variants run what ships.
func SpecFor(version int) sqlkv.Spec { return spec(Config{}.normalise(), version) }
