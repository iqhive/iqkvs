package striped_test

import (
	"runtime"
	"testing"
	"time"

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
//
// The collision is arranged rather than hoped for. An earlier version of this
// test ran two goroutines over one shard and expected them to collide, which
// they usually did and occasionally did not: the scheduler is free to run one
// to completion before starting the other, and it does exactly that often
// enough to fail a build for no reason.
//
// Here one writer holds the shard lock inside its own callback, which is where
// the lock is held, while a second writer tries to take it. The second must
// record a contention, so the test waits for the count to rise rather than
// sampling it once.
func TestContentionIsCounted(t *testing.T) {
	e := striped.New(striped.Config{Shards: 1})

	holding := make(chan struct{})
	release := make(chan struct{})
	held := make(chan struct{})

	go func() {
		defer close(held)
		_, err := e.Update(e.Hash("k"), "k", 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
			close(holding)
			<-release
			return engine.Record{Val: "v"}, engine.ActionSet, nil
		})
		if err != nil {
			t.Error(err)
		}
	}()
	<-holding

	blocked := make(chan struct{})
	go func() {
		defer close(blocked)
		set(t, e, "k", "second")
	}()

	stats := &iqkvs.Stats{}
	deadline := time.After(10 * time.Second)
	for {
		e.Stats(stats)
		if stats.ShardLockContentions > 0 {
			break
		}
		select {
		case <-deadline:
			close(release)
			<-held
			<-blocked
			t.Fatal("a writer waited for a held shard lock and no contention was recorded")
		default:
			runtime.Gosched()
		}
	}

	close(release)
	<-held
	<-blocked
}

func set(t *testing.T, e engine.Engine, key, value string) {
	t.Helper()
	_, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value}, engine.ActionSet, nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
