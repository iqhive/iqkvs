package sharded_test

import (
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/middleware/sharded"
)

// clockControlAdapter lets a memory engine take the run's clock.
type clockControlAdapter struct{ c kvtest.ClockControl }

func (a clockControlAdapter) Now() time.Time { return a.c.Now() }

// engine builds one memory engine on the run's clock, with expiry decided by
// the clock rather than by a resolution the run cannot see.
func engine(clock kvtest.ClockControl) iqkvs.Store {
	return memory.NewReadMostly(memory.Config{
		Clock:      clockControlAdapter{clock},
		Expiration: memory.ExpirationConfig{ClockResolution: -1},
	})
}

// FuzzSharded_Differential runs a router over several memory engines against
// one memory engine and asks whether they ever answer differently.
//
// It is the strongest single statement available about a shard router, and it
// costs no server: whatever the ring does with a key, the answer a caller sees
// must be the answer one store would have given. A placement that lost a key,
// a batch grouped into the wrong member, or a scan that skipped a member all
// show up here as a divergence rather than as a property somebody remembered
// to assert.
func FuzzSharded_Differential(f *testing.F) {
	kvtest.FuzzDifferential(f,
		kvtest.NamedFactory{Name: "one-engine", New: func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store {
			return engine(clock)
		}},
		kvtest.NamedFactory{Name: "sharded-2", New: func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store {
			return sharded.New([]iqkvs.Store{engine(clock), engine(clock)})
		}},
		kvtest.NamedFactory{Name: "sharded-5", New: func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store {
			return sharded.New([]iqkvs.Store{
				engine(clock), engine(clock), engine(clock), engine(clock), engine(clock),
			})
		}},
		kvtest.NamedFactory{Name: "sharded-3-few-replicas", New: func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store {
			// A ring with few points per member puts far more keys on one
			// member than an even spread would, which is the shape a grouping
			// bug hides in: with a hundred and twenty-eight points almost
			// every batch spans every member, and with four almost none does.
			return sharded.New(
				[]iqkvs.Store{engine(clock), engine(clock), engine(clock)},
				sharded.WithReplicas(4),
			)
		}},
	)
}
