package seqlock_test

import (
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/engine/enginetest"
	"github.com/iqhive/iqkvs/memory/internal/seqlock"
)

func TestTable(t *testing.T) {
	enginetest.Run(t, func(t *testing.T) engine.Engine {
		return seqlock.New(seqlock.Config{Shards: 4})
	})
}

// One shard puts every key behind one sequence counter, so every write
// invalidates every read in flight. That is where a retry that returns the
// wrong state shows up, rather than hiding behind a shard count that keeps
// readers and writers apart by luck.
func TestSingleShardTable(t *testing.T) {
	enginetest.Run(t, func(t *testing.T) engine.Engine {
		return seqlock.New(seqlock.Config{Shards: 1})
	})
}

// A table told how many entries to expect must still be correct while it grows
// past that, and a table told nothing must still work.
func TestPresizedTable(t *testing.T) {
	enginetest.Run(t, func(t *testing.T) engine.Engine {
		return seqlock.New(seqlock.Config{Shards: 4, ExpectedEntries: 1024})
	})
}

func set(t *testing.T, e engine.Engine, key, value string) {
	t.Helper()
	_, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value}, engine.ActionSet, nil
	})
	if err != nil {
		t.Fatalf("writing %q: %v", key, err)
	}
}

func del(t *testing.T, e engine.Engine, key string) {
	t.Helper()
	_, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{}, engine.ActionDelete, nil
	})
	if err != nil {
		t.Fatalf("deleting %q: %v", key, err)
	}
}

// This table is mutated in place, so a point-in-time view would mean copying
// everything. Claiming one would put a capability in the store's descriptor
// that the front end would then offer to callers.
func TestNoSnapshotIsClaimed(t *testing.T) {
	tbl := seqlock.New(seqlock.Config{Shards: 2})
	if _, ok := any(tbl).(engine.Snapshotter); ok {
		t.Error("the table implements Snapshotter")
	}
	if tbl.Traits().Snapshot {
		t.Error("the table advertises a snapshot it cannot take")
	}
	if tbl.Traits().Ordered {
		t.Error("the table advertises bytewise ordering it does not have")
	}
	if tbl.Traits().RangeIsConsistent {
		t.Error("the table advertises a consistent range, but it walks one shard at a time")
	}
}

// Growing replaces the array under readers and rehashes every key into it, so
// it is the operation most able to lose one. A key that survives the write that
// caused the rebuild but not the rebuild itself would be invisible until it was
// written again.
func TestEveryKeySurvivesGrowth(t *testing.T) {
	const keys = 4096
	tbl := seqlock.New(seqlock.Config{Shards: 2})

	for i := range keys {
		set(t, tbl, "k"+strconv.Itoa(i), "v"+strconv.Itoa(i))
		// Checked as it goes rather than at the end, so that a key lost by one
		// rebuild is not hidden by a later one putting the count right.
		if int64(i+1) != tbl.Len() {
			t.Fatalf("after writing %d keys the table holds %d", i+1, tbl.Len())
		}
	}
	for i := range keys {
		k := "k" + strconv.Itoa(i)
		r, ok := tbl.Get(tbl.Hash(k), k, 0)
		if !ok || r.Val != "v"+strconv.Itoa(i) {
			t.Fatalf("%q reads back as %q found=%v", k, r.Val, ok)
		}
	}

	var stats iqkvs.Stats
	tbl.Stats(&stats)
	if stats.Resizes == 0 {
		t.Error("no rebuild happened, so this test grew nothing")
	}
	if stats.IndexBytes <= 0 {
		t.Error("the table reports no index memory, although it has thousands of slots")
	}
}

// A deletion leaves a tombstone, which costs a slot and lengthens the probe run
// through it. Without a rebuild that reclaims them, a table that is written and
// deleted in equal measure grows without bound while holding nothing.
func TestTombstonesAreReclaimedByGrowth(t *testing.T) {
	const keys = 512
	tbl := seqlock.New(seqlock.Config{Shards: 1})

	for round := range 8 {
		for i := range keys {
			set(t, tbl, "k"+strconv.Itoa(i), "v")
		}
		for i := range keys {
			del(t, tbl, "k"+strconv.Itoa(i))
		}
		if keys, values := tbl.Bytes(); tbl.Len() != 0 || keys != 0 || values != 0 {
			t.Fatalf("round %d left Len=%d and %d bytes of keys and %d of values",
				round, tbl.Len(), keys, values)
		}
	}

	var stats iqkvs.Stats
	tbl.Stats(&stats)
	// Eight rounds of writing and deleting every key would need eight times the
	// slots if a tombstone were never reclaimed.
	if stats.IndexBytes > 4*keys*48 {
		t.Errorf("the index has grown to %d bytes for an empty table: tombstones are not being reclaimed", stats.IndexBytes)
	}
}

// A read returns a value the caller may keep. The value is a string precisely
// so that nobody can change it afterwards, and this says so rather than leaving
// it to be assumed: a table that handed back a buffer it later reused would
// pass every other test here.
func TestAReturnedValueSurvivesLaterWrites(t *testing.T) {
	tbl := seqlock.New(seqlock.Config{Shards: 1})
	set(t, tbl, "k", "first")

	r, ok := tbl.Get(tbl.Hash("k"), "k", 0)
	if !ok {
		t.Fatal("the key was not found")
	}
	for i := range 100 {
		set(t, tbl, "k", "later"+strconv.Itoa(i))
	}
	if r.Val != "first" {
		t.Errorf("the value handed to the caller became %q", r.Val)
	}
}

// The whole design rests on reading without a lock while writers run, so this
// is the case that has to hold under the race detector. It asserts three
// things: no read ever produces a value nobody wrote, every write is visible to
// a read that follows it, and the retry path is actually taken rather than
// being dead code that the other tests never reach.
//
// A retry needs a read and a write in the same shard at the same instant, which
// is a matter of how many goroutines the machine runs at once. With sixteen
// processors the fixed rounds overlap thousands of times; on a CI runner with
// two, twelve goroutines take turns on two processors and the rounds finished
// without one read retrying, on Linux without the race detector and on Windows
// with it. So each writer goes on past its rounds while no read has retried,
// for up to overlap from the moment its rounds end: a counter that is never
// checked still counts nothing however long they write, and a machine that
// runs two goroutines at once overlaps them within that. The overlap is timed
// from the end of each writer's rounds rather than from the start of the test,
// because the rounds alone can take longer than any overlap worth waiting for
// on a slow runner, and a deadline taken at the start would then add nothing.
func TestReadsAreCorrectAndRetryWhileWritersRun(t *testing.T) {
	const (
		writers = 4
		readers = 8
		keys    = 64
		rounds  = 2000
		// overlap is how long each writer goes on past its rounds while no
		// read has retried.
		overlap = 10 * time.Second
	)
	tbl := seqlock.New(seqlock.Config{Shards: 2})
	// With one processor nothing overlaps and the retry count is not asserted
	// below, so the writers stop at their rounds.
	extend := runtime.GOMAXPROCS(0) >= 2

	var writeWG, readWG sync.WaitGroup
	stop := make(chan struct{})
	var torn, stale atomic.Int64

	// Each writer owns a disjoint set of keys, so that a value it reads back
	// can only be one it wrote. Sharing the keys would make a different value
	// legitimate and the visibility assertion below meaningless.
	for w := range writers {
		writeWG.Go(func() {
			var until time.Time
			for i := 0; ; i++ {
				if i == rounds {
					if !extend {
						break
					}
					until = time.Now().Add(overlap)
				}
				if i >= rounds && (tbl.Retries() != 0 || !time.Now().Before(until)) {
					break
				}
				k := "k" + strconv.Itoa(w+writers*(i%(keys/writers)))
				value := strconv.Itoa(w*rounds + i)
				set(t, tbl, k, value)
				// A write must be visible to every later read, and this
				// goroutine's own next read is the earliest one there is.
				if r, ok := tbl.Get(tbl.Hash(k), k, 0); !ok || r.Val != value {
					stale.Add(1)
				}
			}
		})
	}
	for range readers {
		readWG.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				for i := range keys {
					k := "k" + strconv.Itoa(i)
					if r, ok := tbl.Get(tbl.Hash(k), k, 0); ok {
						// Every value written here is a number, so anything
						// else was assembled from two different writes.
						if _, err := strconv.Atoi(r.Val); err != nil {
							torn.Add(1)
							return
						}
					}
				}
			}
		})
	}

	writeWG.Wait()
	close(stop)
	readWG.Wait()

	if n := torn.Load(); n != 0 {
		t.Errorf("%d reads returned a value that was never written", n)
	}
	if n := stale.Load(); n != 0 {
		t.Errorf("%d writes were not visible to the read that followed them", n)
	}
	if runtime.GOMAXPROCS(0) < 2 {
		t.Log("one processor, so readers and writers barely overlap and the retry count means little")
		return
	}
	if tbl.Retries() == 0 {
		t.Errorf("not one read retried during two thousand rounds of writing per writer and %v more from the end of each writer's rounds, "+
			"so either the counter is not being checked or the readers never overlapped a write", overlap)
	}
}

// Sweeping runs while readers do, and it is the only writer that removes
// entries it was not asked about. A reader must never see a swept entry, and
// must never fail to see one that is not due to expire.
func TestSweepingDoesNotDisturbConcurrentReads(t *testing.T) {
	const keys = 256
	tbl := seqlock.New(seqlock.Config{Shards: 4})

	for i := range keys {
		k := "k" + strconv.Itoa(i)
		exp := int64(0)
		if i%2 == 0 {
			exp = 1000
		}
		_, err := tbl.Update(tbl.Hash(k), k, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
			return engine.Record{Val: k, Exp: exp}, engine.ActionSet, nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	var wrong atomic.Int64

	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				for i := 1; i < keys; i += 2 {
					k := "k" + strconv.Itoa(i)
					if r, ok := tbl.Get(tbl.Hash(k), k, 2000); !ok || r.Val != k {
						wrong.Add(1)
						return
					}
				}
			}
		})
	}

	var reclaimed int
	for i := range tbl.Shards() {
		n, _ := tbl.SweepShard(i, 2000, keys, nil)
		reclaimed += n
	}
	close(stop)
	wg.Wait()

	if reclaimed != keys/2 {
		t.Errorf("the sweep reclaimed %d entries, want %d", reclaimed, keys/2)
	}
	if n := wrong.Load(); n != 0 {
		t.Errorf("%d reads of an entry with no expiry failed while a sweep ran", n)
	}
	if tbl.Len() != keys/2 {
		t.Errorf("the table holds %d entries after the sweep, want %d", tbl.Len(), keys/2)
	}
}

// The counters an operator would look at have to mean what they say, because
// they are how the choice between this engine and the striped map is made
// after the fact.
func TestStatsReportWhatThisTableKnows(t *testing.T) {
	tbl := seqlock.New(seqlock.Config{Shards: 1})
	for i := range 100 {
		set(t, tbl, "k"+strconv.Itoa(i), "v")
	}
	for i := range 40 {
		del(t, tbl, "k"+strconv.Itoa(i))
	}

	var stats iqkvs.Stats
	tbl.Stats(&stats)
	if stats.Tombstones == 0 {
		t.Error("forty deletions left no tombstones, although a deletion cannot free its slot")
	}
	if stats.GCPointersPerEntry != tbl.Traits().GCPointersPerEntry {
		t.Errorf("Stats says %v pointers per entry and Traits says %v",
			stats.GCPointersPerEntry, tbl.Traits().GCPointersPerEntry)
	}
	if stats.ReadAccounting {
		t.Error("this table counts no reads, so it must not claim read accounting")
	}
}

// The read path exists to touch as little as possible, and an allocation on it
// would put a read back in the way of the collector, which is one of the two
// costs this whole design is trying to remove. This measures it rather than
// arguing it.
func TestAReadAllocatesNothing(t *testing.T) {
	tbl := seqlock.New(seqlock.Config{Shards: 1})
	set(t, tbl, "k", "v")
	h := tbl.Hash("k")

	var sink engine.Record
	n := testing.AllocsPerRun(100, func() {
		sink, _ = tbl.Get(h, "k", 0)
	})
	if sink.Val != "v" {
		t.Fatalf("the measured read returned %q", sink.Val)
	}
	if n != 0 {
		t.Errorf("a read allocated %v times", n)
	}
}

// The write path allocates, and the package doc says how much, so the number is
// held here rather than left as a claim. The one object is the string header
// the slot's atomic pointer leads to, which is what a value costs when it
// cannot be stored in a word.
func TestAWriteAllocatesOneObject(t *testing.T) {
	tbl := seqlock.New(seqlock.Config{Shards: 1})
	set(t, tbl, "k", "v")
	h := tbl.Hash("k")

	fn := func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: "w"}, engine.ActionSet, nil
	}
	n := testing.AllocsPerRun(100, func() {
		if _, err := tbl.Update(h, "k", 0, fn); err != nil {
			t.Error(err)
		}
	})
	if n != 1 {
		t.Errorf("overwriting a key allocated %v objects, want the one string header the value needs", n)
	}
}
