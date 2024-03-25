package mutexmap_test

import (
	"runtime"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/engine/enginetest"
	"github.com/iqhive/iqkvs/memory/internal/mutexmap"
)

func TestTable(t *testing.T) {
	enginetest.Run(t, func(_ *testing.T) engine.Engine {
		return mutexmap.New(mutexmap.Config{Shards: 4})
	})
}

func TestSingleShardTable(t *testing.T) {
	// One shard maximises contention, which is where a lock-ordering mistake
	// shows up rather than hiding behind luck. It matters more here than in
	// B-A, because under a plain mutex a reader can be the goroutine that
	// deadlocks, and a single shard is where that would happen.
	enginetest.Run(t, func(_ *testing.T) engine.Engine {
		return mutexmap.New(mutexmap.Config{Shards: 1})
	})
}

// This table cannot offer a snapshot, and must not claim to: a snapshot of a
// structure that is mutated in place would either be a copy of everything or a
// lie.
func TestNoSnapshotIsClaimed(t *testing.T) {
	var e engine.Engine = mutexmap.New(mutexmap.Config{Shards: 4})
	if _, ok := e.(engine.Snapshotter); ok {
		t.Error("the plain-mutex table claims snapshots it cannot provide consistently")
	}
	if e.Traits().Snapshot {
		t.Error("the traits claim a snapshot capability")
	}
}

// The traits are what the bake-off ranks on, and this table is the control for
// one question only, so a trait that drifted away from B-A's would make the
// comparison say something other than what it is supposed to say.
func TestTraitsClaimNothingTheTableDoesNotDo(t *testing.T) {
	tr := mutexmap.New(mutexmap.Config{Shards: 4}).Traits()
	if tr.Name == "" {
		t.Error("the table has no name for the descriptor")
	}
	if tr.Ordered {
		t.Error("a Go map does not yield keys in bytewise order, and Range does not sort")
	}
	if tr.RangeIsConsistent {
		t.Error("Range releases each shard lock before taking the next, so it sees one instant per shard")
	}
	if tr.MaxEntries != 0 {
		t.Errorf("MaxEntries is %d; a Go map has no structural limit this table reaches first", tr.MaxEntries)
	}
}

// Writers waiting for a shard lock is this design's failure mode, so it is
// counted rather than left to be inferred from tail latency.
//
// The collision is arranged rather than hoped for. Running two goroutines over
// one shard and expecting them to collide usually works and occasionally does
// not: the scheduler is free to run one to completion before starting the
// other, and it does exactly that often enough to fail a build for no reason.
//
// Here one writer holds the shard lock inside its own callback, which is where
// the lock is held, while a second writer tries to take it. The second must
// record a contention, so the test waits for the count to rise rather than
// sampling it once.
func TestContentionIsCounted(t *testing.T) {
	e := mutexmap.New(mutexmap.Config{Shards: 1})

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

// The read path must stay uninstrumented, and that is a property rather than an
// oversight. This candidate exists so that a difference between it and B-A is
// attributable to the lock type and to nothing else; a counter increment on the
// read path would be a second difference, and it would sit on the very line the
// comparison is about. If a later change adds one, the two engines stop being
// one edit apart and the bake-off result stops meaning what it claims to mean.
func TestReadsDoNotTouchTheContentionCounter(t *testing.T) {
	e := mutexmap.New(mutexmap.Config{Shards: 1})
	set(t, e, "k", "v")

	before := &iqkvs.Stats{}
	e.Stats(before)

	for range 1000 {
		if _, ok := e.Get(e.Hash("k"), "k", 0); !ok {
			t.Fatal("the entry vanished")
		}
		e.Get(e.Hash("absent"), "absent", 0)
	}

	after := &iqkvs.Stats{}
	e.Stats(after)
	if after.ShardLockContentions != before.ShardLockContentions {
		t.Errorf("reading moved the contention counter from %d to %d: the read path has been instrumented, "+
			"and this table is no longer one edit away from B-A",
			before.ShardLockContentions, after.ShardLockContentions)
	}
}

// Overwriting an expired entry with a shorter value is where the two views of
// an entry pull hardest in opposite directions. The shared suite overwrites
// with a value of the same length, which catches an engine that charges for the
// key twice; this catches one that measures the value delta against what the
// caller saw, which is the empty record, rather than against the bytes that are
// physically there. Such an engine grows its byte count on a write that
// shrinks the table, and the error never comes back.
func TestOverwritingAnExpiredEntryWithAShorterValueAccountsForTheBytesThatAreThere(t *testing.T) {
	const expiry = 100
	e := mutexmap.New(mutexmap.Config{Shards: 4})

	put(t, e, "key", "a much longer value", expiry, 1)
	put(t, e, "key", "short", 0, expiry+1)

	if got, want := e.Len(), int64(1); got != want {
		t.Errorf("Len = %d, want %d: the expired entry was counted a second time", got, want)
	}
	if gotKeys, gotValues := e.Bytes(); gotKeys != int64(len("key")) || gotValues != int64(len("short")) {
		t.Errorf("the table reports %d bytes of keys and %d of values, want %d and %d",
			gotKeys, gotValues, len("key"), len("short"))
	}
}

// An expired entry no sweep has reached is invisible and still occupying space,
// and the table has to keep both facts at once: Get and Range must not show it,
// while Len and Bytes must still account for it, because it is the sweeper's
// job to give the space back and nobody else's. An engine that reconciles the
// two by having a read delete would put a write on the read path, which is the
// one thing every candidate here is forbidden to do.
func TestAnUnsweptExpiredEntryIsInvisibleAndStillCounted(t *testing.T) {
	const expiry = 100
	e := mutexmap.New(mutexmap.Config{Shards: 4})
	put(t, e, "key", "value", expiry, 1)

	if _, ok := e.Get(e.Hash("key"), "key", expiry); ok {
		t.Error("an expired entry was visible to Get")
	}
	seen := 0
	e.Range(expiry, func(string, engine.Record) bool { seen++; return true })
	if seen != 0 {
		t.Errorf("Range yielded %d expired entries", seen)
	}

	if got := e.Len(); got != 1 {
		t.Errorf("Len = %d after reading an expired entry, want 1: a read removed it", got)
	}
	if gotKeys, gotValues := e.Bytes(); gotKeys != int64(len("key")) || gotValues != int64(len("value")) {
		t.Errorf("the table reports %d bytes of keys and %d of values, want %d and %d: "+
			"the space an expired entry occupies is still occupied",
			gotKeys, gotValues, len("key"), len("value"))
	}

	var reclaimed int
	for i := range e.Shards() {
		n, _ := e.SweepShard(i, expiry, 100, nil)
		reclaimed += n
	}
	if reclaimed != 1 {
		t.Errorf("the sweep reclaimed %d entries, want 1", reclaimed)
	}
	if keys, values := e.Bytes(); e.Len() != 0 || keys != 0 || values != 0 {
		t.Errorf("after the sweep, Len=%d and %d bytes of keys and %d of values", e.Len(), keys, values)
	}
}

// A shard count of zero or less has to mean something, because the front end
// may pass a configuration through unchecked, and a table with no shards would
// divide by zero on the first key rather than fail visibly at construction.
func TestAnUnsetShardCountGetsADefault(t *testing.T) {
	e := mutexmap.New(mutexmap.Config{})
	if e.Shards() <= 0 {
		t.Fatalf("Shards = %d", e.Shards())
	}
	set(t, e, "k", "v")
	if r, ok := e.Get(e.Hash("k"), "k", 0); !ok || r.Val != "v" {
		t.Errorf("the default-configured table lost a write: %q found=%v", r.Val, ok)
	}
}

func set(t *testing.T, e engine.Engine, key, value string) {
	t.Helper()
	put(t, e, key, value, 0, 0)
}

func put(t *testing.T, e engine.Engine, key, value string, exp, now int64) {
	t.Helper()
	_, err := e.Update(e.Hash(key), key, now, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value, Exp: exp}, engine.ActionSet, nil
	})
	if err != nil {
		t.Fatalf("writing %q: %v", key, err)
	}
}
