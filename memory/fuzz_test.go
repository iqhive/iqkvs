package memory_test

import (
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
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

// FuzzMemoryConnectionString checks that arbitrary input is safe to parse.
// Every accepted memory configuration must also be safe to pass to the
// constructor for the selected engine.
func FuzzMemoryConnectionString(f *testing.F) {
	for _, seed := range []string{
		"memory://readmostly",
		"memory://balanced",
		"memory://readmostly?entries=1000000",
		"memory://balanced?shards=64&maxentries=1000000&evict=s3fifo",
		"memory://readmostly?maxentries=10&evict=lru",
		"memory://balanced?evict=reject",
		"memory://",
		"memory://nosuch?entries=1",
		"memory://readmostly?entries=-1",
		"memory://readmostly?shards=99999999999999999999",
		"memory://readmostly?entires=1",
		"memory://user:pass@readmostly",
		"memory://readmostly/path?entries=1",
	} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, raw string) {
		u, err := dsn.Parse(raw)
		if err != nil {
			return
		}
		if u.Scheme != memory.Scheme {
			return
		}
		cfg, err := memory.ConfigFromDSN(u)
		if err != nil {
			return
		}
		// A configuration this package accepted is one it will open. The
		// constructors panic on an invalid configuration by design, so a
		// string that reached here and then panicked would be a parser that
		// let something through.
		var store iqkvs.Store
		switch cfg.Front {
		case memory.FrontReadMostly:
			store = memory.NewReadMostly(cfg)
		case memory.FrontBalanced:
			store = memory.NewBalanced(cfg)
		default:
			t.Fatalf("ConfigFromDSN accepted the selector %q, which OpenDSN has no store for", cfg.Front)
		}
		if err := iqkvs.Close(store); err != nil {
			t.Fatalf("closing a store built from %q: %v", u.Raw, err)
		}
	})
}
