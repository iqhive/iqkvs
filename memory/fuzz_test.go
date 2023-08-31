package memory_test

import (
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
)

func FuzzReadMostlyAgainstModel(f *testing.F) {
	kvtest.Fuzz(f, func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store {
		return memory.NewReadMostly(memory.Config{
			Clock:      clockControlAdapter{clock},
			Expiration: memory.ExpirationConfig{ClockResolution: -1},
		})
	})
}

func FuzzBalancedAgainstModel(f *testing.F) {
	kvtest.Fuzz(f, func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store {
		return memory.NewBalanced(memory.Config{
			Clock:      clockControlAdapter{clock},
			Expiration: memory.ExpirationConfig{ClockResolution: -1},
		})
	})
}

// A single shard removes the luck that many shards bring to a lock-ordering or
// batch-planning mistake.
func FuzzSingleShardAgainstModel(f *testing.F) {
	kvtest.Fuzz(f, func(tb testing.TB, clock kvtest.ClockControl) iqkvs.Store {
		return memory.NewBalanced(memory.Config{
			Shards:     1,
			Clock:      clockControlAdapter{clock},
			Expiration: memory.ExpirationConfig{ClockResolution: -1},
		})
	})
}

type clockControlAdapter struct{ c kvtest.ClockControl }

func (a clockControlAdapter) Now() time.Time { return a.c.Now() }
