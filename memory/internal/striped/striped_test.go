package striped_test

import (
	"strconv"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/engine/enginetest"
	"github.com/iqhive/iqkvs/memory/internal/striped"
)

func TestTable(t *testing.T) {
	enginetest.Run(t, func(t *testing.T) engine.Engine {
		return striped.New(striped.Config{Shards: 8})
	})
}

func TestSingleShardTable(t *testing.T) {
	// One shard maximises contention, which is where a lock-ordering mistake
	// shows up rather than hiding behind luck.
	enginetest.Run(t, func(t *testing.T) engine.Engine {
		return striped.New(striped.Config{Shards: 1})
	})
}

// This table cannot offer a snapshot, and must not claim to: a snapshot of a
// structure that is mutated in place would either be a copy of everything or a
// lie.
func TestNoSnapshotIsClaimed(t *testing.T) {
	var e engine.Engine = striped.New(striped.Config{Shards: 4})
	if _, ok := e.(engine.Snapshotter); ok {
		t.Error("the striped table claims snapshots it cannot provide consistently")
	}
	if e.Traits().Snapshot {
		t.Error("the traits claim a snapshot capability")
	}
}

// Writers waiting for a shard lock is this design's failure mode, so it is
// counted rather than left to be inferred from tail latency.
func TestContentionIsCounted(t *testing.T) {
	e := striped.New(striped.Config{Shards: 1})

	done := make(chan struct{})
	go func() {
		defer close(done)

		count := 2000
		for i := 0; i < count; i++ {

			set(t, e, "k"+strconv.Itoa(i%8), "v")

		}

	}()

	count2 := 2000
	for i := 0; i < count2; i++ {

		set(t, e, "k"+strconv.Itoa(i%8), "v")

	}

	<-done

	stats := &iqkvs.Stats{}
	e.Stats(stats)
	// Two goroutines hammering one shard should collide at least once; if this
	// is ever zero the counter has stopped working.
	if stats.ShardLockContentions == 0 {
		t.Error("no contention was recorded despite two writers sharing one shard")
	}
}

func set(t *testing.T, e engine.Engine, key, value string) {
	t.Helper()
	_, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value}, engine.ActionSet, nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
