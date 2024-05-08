package memory_test

import (
	"context"
	"strconv"
	"testing"

	"github.com/iqhive/iqkvs/memory"
)

// The occupancy a directory widens on is one shard's, and the entry count a
// caller can read is the whole store's.
//
// [memory.Config.MaxShardEntries] is a per-shard bound and [iqkvs.Stats.Entries]
// is a store-wide statistic, so a caller who reads the statistic and compares it
// with the field is out by the shard count, and the calculation they are out in
// is the one they size a store with. A store holding exactly as many entries as
// the field names has widened nothing: each shard is holding its share.
//
// Both directory kinds are asked, because they are the two the field reaches,
// and the shard count and the occupancy are set because a bound that is
// compared against a divided number cannot be shown to be divided at one shard.
// Everything else is the default configuration.
func TestTheSegmentOccupancyIsPerShardAndTheEntryCountIsStoreWide(t *testing.T) {
	const (
		shards    = 4
		occupancy = 64
	)
	ctx := context.Background()

	for _, kind := range []memory.EngineKind{memory.EngineDirSwiss, memory.EngineDirMap} {
		t.Run(kind.String(), func(t *testing.T) {
			s := memory.NewReadMostly(memory.Config{
				Engine:          kind,
				Shards:          shards,
				MaxShardEntries: occupancy,
			})
			t.Cleanup(func() { _ = s.Close() })

			write := func(from, to int) {
				t.Helper()
				for i := from; i < to; i++ {
					if err := s.Set(ctx, "key-"+strconv.Itoa(i), []byte("v")); err != nil {
						t.Fatal(err)
					}
				}
			}

			write(0, occupancy)
			st := s.Stats()
			if st.Entries != occupancy {
				t.Fatalf("Entries = %d after %d writes of distinct keys, want %d",
					st.Entries, occupancy, occupancy)
			}
			if st.Resizes != 0 {
				t.Errorf("the store has widened %d directories while holding %d entries, which is "+
					"the occupancy of one shard spread over %d of them: the bound is per shard and "+
					"this statistic is the store's", st.Resizes, st.Entries, shards)
			}

			// Enough that every shard is past the occupancy however unevenly
			// the hash spread the keys, so a widening has to have happened.
			write(occupancy, 8*shards*occupancy)
			if st := s.Stats(); st.Resizes == 0 {
				t.Errorf("no directory has widened with %d entries over %d shards, which is far past "+
					"the %d each shard's segments may average: the bound is not being applied at all",
					st.Entries, shards, occupancy)
			}
		})
	}
}
