package mysql

import (
	"context"

	"github.com/iqhive/iqkvs/internal/sqlkv"
)

// CounterFallbacks reads the core's count of Increments its guarded
// statement refused, for the shared suite's differential.
func CounterFallbacks(s *Store) int64 { return s.core.CounterFallbacks() }

// Statements returns every statement the store renders, for the shared
// suite's plan check.
func Statements(s *Store) sqlkv.Table { return s.core.Table() }

// HotSetSize is how many statements the store's hot set keeps prepared on
// each connection, for the shared suite's item 25.
func HotSetSize(s *Store) int { return int(s.hotSize) }

// OpenWithPreparedRoom opens a store as Open does, sizing its hot set
// against room rather than against the server's own room, which a test on a
// shared server cannot take from everyone else.
func OpenWithPreparedRoom(ctx context.Context, c Config, room int64) (*Store, error) {
	return Open(context.WithValue(ctx, preparedRoomKey{}, room), c)
}

// SpecFor is the spec a store builds, through Open (owned) or New, for the
// shared suite's check that the fake's MySQL variants run what ships.
func SpecFor(owned bool) sqlkv.Spec {
	sp := spec(Config{}.normalise(), flavourMySQL)
	if owned {
		sp.TTL.Sweep = sqlkv.SweepOrderLimitSession
	}
	return sp
}
