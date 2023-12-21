package clht_test

import (
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"

	"github.com/iqhive/iqkvs/memory/internal/clht"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/engine/enginetest"
)

func TestTable(t *testing.T) {
	enginetest.Run(t, func(t *testing.T) engine.Engine {
		return clht.New(clht.Config{Shards: 4})
	})
}

// One shard is the configuration that shares every counter and every sweep
// between all the buckets, so an accounting mistake that several shards would
// hide shows up here.
func TestSingleShardTable(t *testing.T) {
	enginetest.Run(t, func(t *testing.T) engine.Engine {
		return clht.New(clht.Config{Shards: 1})
	})
}

// Sizing the first generation for a known store must not change what the table
// does, only how many times it grows on the way there.
func TestPresizedTable(t *testing.T) {
	enginetest.Run(t, func(t *testing.T) engine.Engine {
		return clht.New(clht.Config{Shards: 4, ExpectedEntries: 4096})
	})
}

// The buckets are mutated in place under their own locks, so a snapshot would
// have to copy the whole table. Claiming the capability and then serving a live
// view would give a caller a consistent enumeration that is not one.
func TestNoSnapshotIsClaimed(t *testing.T) {
	var e engine.Engine = clht.New(clht.Config{Shards: 4})
	if _, ok := e.(engine.Snapshotter); ok {
		t.Error("the table claims snapshots it cannot provide consistently")
	}
	if e.Traits().Snapshot {
		t.Error("the traits claim a snapshot capability")
	}
	// Ordering and consistency are the other two the descriptor is built from,
	// and neither is true here.
	if e.Traits().Ordered {
		t.Error("the traits claim bytewise ordering, and Range walks buckets in hash order")
	}
	if e.Traits().RangeIsConsistent {
		t.Error("the traits claim a consistent walk, and Range takes no lock at all")
	}
}

// A key that is present before a run starts and is never deleted must be
// findable at every instant during it, including while the table is growing
// underneath the reader and its bucket is being frozen.
//
// This is the property the whole moved-marker protocol exists to preserve, and
// it is the one a subtle mistake breaks: a redirect that is missing, or a marker
// set before the copy rather than after it, loses the key for a window nobody
// notices in a single-threaded test.
func TestAKeyPresentThroughoutIsNeverLost(t *testing.T) {
	e := clht.New(clht.Config{Shards: 4})
	const sentinel = "sentinel"
	put(t, e, sentinel, "kept", 0)

	var (
		churn sync.WaitGroup
		look  sync.WaitGroup
		lost  atomic.Int64
		wrong atomic.Int64
		miss  atomic.Int64
	)
	stop := make(chan struct{})

	count :=

		// Enough distinct keys to force several generations while the readers run.
		4
	for w := 0; w < count; w++ {
		w := w
		churn.Add(1)
		go func() {
			defer churn.Done()

			count2 := 12000
			for i := 0; i < count2; i++ {

				k := "w" + strconv.Itoa(w) + "-" + strconv.Itoa(i)
				put(t, e, k, "v", 0)
				if i%3 == 2 {
					del(t, e, "w"+strconv.Itoa(w)+"-"+strconv.Itoa(i-2))
				}

			}

		}()

	}

	for remaining := 4; remaining > 0; remaining-- {
		look.Add(1)
		go func() {
			defer look.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				r, ok := e.Get(e.Hash(sentinel), sentinel, 0)
				switch {
				case !ok:
					lost.Add(1)
				case r.Val != "kept":
					wrong.Add(1)
				}
			}
		}()

	}
	look.Add(1)
	go

	// A walk must not miss it either, which is the harder half: the walk crosses
	// generations mid-flight rather than restarting in the newest one.
	func() {
		defer look.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			seen := false
			e.Range(0, func(k string, r engine.Record) bool {
				if k == sentinel {
					seen = true
					if r.Val != "kept" {
						wrong.Add(1)
					}
				}
				return true
			})
			if !seen {
				miss.Add(1)
			}
		}
	}()

	churn.Wait()
	close(stop)
	look.Wait()

	if n := lost.Load(); n != 0 {
		t.Errorf("%d reads did not find a key that was present throughout", n)
	}
	if n := wrong.Load(); n != 0 {
		t.Errorf("%d reads returned a value that was never written for that key", n)
	}
	if n := miss.Load(); n != 0 {
		t.Errorf("%d walks missed a key that was present throughout", n)
	}
	if r, ok := e.Get(e.Hash(sentinel), sentinel, 0); !ok || r.Val != "kept" {
		t.Errorf("after the run, the sentinel reads back as %q found=%v", r.Val, ok)
	}
}

// Growth must not lose, duplicate or corrupt anything. Counting the entries at
// the end is what catches a migration that inserted a key twice, which a
// per-key read cannot see.
func TestGrowthPreservesEveryEntry(t *testing.T) {
	e := clht.New(clht.Config{Shards: 4})
	const n = 20000

	count3 := n
	for i := 0; i < count3; i++ {

		put(t, e, "k"+strconv.Itoa(i), "v"+strconv.Itoa(i), 0)

	}

	count4 := n
	for i := 0; i < count4; i++ {

		k := "k" + strconv.Itoa(i)
		r, ok := e.Get(e.Hash(k), k, 0)
		if !ok || r.Val != "v"+strconv.Itoa(i) {
			t.Fatalf("Get(%q) returned %q found=%v after the table grew", k, r.Val, ok)
		}

	}

	if got := e.Len(); got != n {
		t.Errorf("Len is %d after %d distinct writes: growth duplicated or dropped entries", got, n)
	}

	seen := make(map[string]int, n)
	e.Range(0, func(k string, _ engine.Record) bool { seen[k]++; return true })
	if len(seen) != n {
		t.Errorf("Range yielded %d distinct keys, want %d", len(seen), n)
	}
	for k, c := range seen {
		if c != 1 {
			t.Fatalf("Range yielded %q %d times, so the walk visits a migrated bucket twice", k, c)
		}
	}

	stats := &iqkvs.Stats{}
	e.Stats(stats)
	if stats.Resizes == 0 {
		t.Error("twenty thousand entries did not resize the table, so this test grew nothing")
	}
}

// Writers waiting for a lock is this design's failure mode, exactly as it is the
// baseline's, and it is counted rather than left to be inferred from tail
// latency. The difference is the granularity: this waits for a bucket, not for a
// shard.
//
// The collision is arranged rather than hoped for: one writer holds the bucket
// inside its own callback, which is where the lock is held, while a second
// writer tries to take the same bucket. Sampling the counter once would fail
// whenever the scheduler ran the two in sequence, so this waits for it to rise.
func TestBucketContentionIsCounted(t *testing.T) {
	e := clht.New(clht.Config{Shards: 1})

	holding := make(chan struct{})
	release := make(chan struct{})
	held := make(chan struct{})

	go func() {
		defer close(held)
		_, err := e.Update(e.Hash("k"), "k", 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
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
		put(t, e, "k", "second", 0)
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
			t.Fatal("a writer waited for a held bucket lock and no contention was recorded")
		default:
			runtime.Gosched()
		}
	}

	close(release)
	<-held
	<-blocked
}

// Two batches taking overlapping bucket sets in opposite key order is the shape
// that deadlocks a table which locks in the order the keys arrive. This one
// sorts, so it must finish.
func TestOverlappingBatchesDoNotDeadlock(t *testing.T) {
	e := clht.New(clht.Config{Shards: 4})
	keys := make([]string, 32)
	for i := range keys {
		keys[i] = "b" + strconv.Itoa(i)
	}
	reversed := make([]string, len(keys))
	for i, k := range keys {
		reversed[len(keys)-1-i] = k
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		var wg sync.WaitGroup
		for _, order := range [][]string{keys, reversed} {
			order := order
			{
				wg.Add(1)
				go func() {
					defer wg.Done()

					for remaining2 := 200; remaining2 > 0; remaining2-- {

						hs := make([]uint64, len(order))
						for i, k := range order {
							hs[i] = e.Hash(k)
						}
						if _, err := e.UpdateMany(hs, order, 0, func(_ int, _ engine.Record, _ bool) (engine.Record, engine.Action, error) {
							return engine.Record{Val: "v"}, engine.ActionSet, nil
						}, true); err != nil {
							t.Error(err)
							return
						}

					}

				}()
			}
		}
		wg.Wait()
	}()

	select {
	case <-done:
	case <-time.After(60 * time.Second):
		t.Fatal("two batches locking overlapping buckets in opposite orders did not finish")
	}
}

// Clearing a table other goroutines are still writing to must leave it usable
// rather than leaving a writer inside an array nobody will read again.
func TestClearUnderConcurrentWrites(t *testing.T) {
	e := clht.New(clht.Config{Shards: 4})

	var wg sync.WaitGroup
	stop := make(chan struct{})

	count5 := 4
	for w := 0; w < count5; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				put(t, e, "c"+strconv.Itoa(w)+"-"+strconv.Itoa(i%500), "v", 0)
			}
		}()

	}

	for remaining3 := 20; remaining3 > 0; remaining3-- { // What the totals say and what the table holds must agree even after a
		// clear raced writes: a clear that zeroed the counters would have erased
		// whatever the writers that overtook it had counted.

		e.Clear()
		runtime.Gosched()

	}

	close(stop)
	wg.Wait()

	live := 0
	e.Range(0, func(string, engine.Record) bool { live++; return true })
	if got := e.Len(); got != int64(live) {
		t.Errorf("Len is %d but the table holds %d entries after a clear raced writes", got, live)
	}

	e.Clear()
	if got := e.Len(); got != 0 {
		t.Errorf("Len is %d after a final Clear with no writers, want 0", got)
	}
	put(t, e, "after", "v", 0)
	if r, ok := e.Get(e.Hash("after"), "after", 0); !ok || r.Val != "v" {
		t.Errorf("the table is unusable after being cleared under load: %q found=%v", r.Val, ok)
	}
}

func put(t *testing.T, e engine.Engine, key, value string, exp int64) {
	t.Helper()
	_, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value, Exp: exp}, engine.ActionSet, nil
	})
	if err != nil {
		t.Fatalf("writing %q: %v", key, err)
	}
}

func del(t *testing.T, e engine.Engine, key string) {
	t.Helper()
	_, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{}, engine.ActionDelete, nil
	})
	if err != nil {
		t.Fatalf("deleting %q: %v", key, err)
	}
}

// An expiry recorded while a sweep is walking must not be overwritten by what
// that walk found. A lost expiry is an entry that is never reclaimed and a shard
// that reports nothing pending, so the space is gone and nothing in the store
// explains where.
//
// The race is arranged by sweeping continuously while writers add entries that
// are already expired, and then proved by draining: once the writers have
// stopped, sweeping until every partition reports nothing pending must leave the
// table empty. A forgotten expiry shows up as a partition that says it is idle
// while still holding an entry.
func TestSweepDoesNotForgetAnExpiryRecordedWhileItRuns(t *testing.T) {
	e := clht.New(clht.Config{Shards: 4})
	const expired = 1000

	var writers sync.WaitGroup
	stop := make(chan struct{})

	count6 := 4
	for w := 0; w < count6; w++ {
		w := w
		writers.Add(1)
		go func() {
			defer writers.Done()

			count7 := 4000
			for i := 0; i < count7; i++ {

				put(t, e, "e"+strconv.Itoa(w)+"-"+strconv.Itoa(i), "value", expired)

			}

		}()

	}

	sweeping := make(chan struct{})
	go func() {
		defer close(sweeping)
		for {
			select {
			case <-stop:
				return
			default:
			}

			count8 := e.Shards()
			for i := 0; i < count8; i++ {

				e.SweepShard(i, expired+1, 16, nil)

			}

		}
	}()

	writers.Wait()
	close(stop)
	<-sweeping

	// Drain: keep sweeping until every partition says it has nothing pending.

	for remaining4 := 10000; remaining4 > 0; remaining4-- {

		pending := false

		count9 := e.Shards()
		for i := 0; i < count9; i++ {

			if _, next := e.SweepShard(i, expired+1, 1024, nil); next != 0 {
				pending = true
			}

		}

		if !pending {
			break
		}

	}

	if got := e.Len(); got != 0 {
		t.Errorf("Len is %d after every partition reported nothing pending: an expiry was forgotten", got)
	}
	if got := e.Bytes(); got != 0 {
		t.Errorf("Bytes is %d after everything expired was reclaimed, want 0", got)
	}
}

// Each partition must sweep its own buckets and only its own. A partition that
// reached into another's would report a key twice, and one that missed part of
// its own would leave entries nothing ever reclaims.
func TestEveryExpiredEntryIsReclaimedExactlyOnce(t *testing.T) {
	e := clht.New(clht.Config{Shards: 8})
	const n = 3000

	count10 := n
	for i := 0; i < count10; i++ {

		put(t, e, "x"+strconv.Itoa(i), "v", 500)

	}

	put(t, e, "permanent", "v", 0)

	seen := make(map[string]int, n)

	for remaining5 := 100; remaining5 > 0; remaining5-- {

		total := 0

		count11 := e.Shards()
		for i := 0; i < count11; i++ {

			reclaimed, _ := e.SweepShard(i, 1000, 64, func(k string, _ engine.Record) {
				seen[k]++
			})
			total += reclaimed

		}

		if total == 0 {
			break
		}

	}

	if len(seen) != n {
		t.Errorf("%d distinct keys were reclaimed, want %d", len(seen), n)
	}
	for k, c := range seen {
		if c != 1 {
			t.Fatalf("%q was reclaimed %d times, so two partitions swept the same bucket", k, c)
		}
	}
	if got := e.Len(); got != 1 {
		t.Errorf("Len is %d after the sweep, want 1: only the entry with no expiry should remain", got)
	}
	if _, ok := e.Get(e.Hash("permanent"), "permanent", 1000); !ok {
		t.Error("the sweep removed an entry with no expiry")
	}
}

// An atomic batch here is indivisible to other writers and not to readers, and
// that asymmetry is a cost of the design rather than an accident of it: a
// reader takes no lock, so it can fall between two of a batch's stores and see
// half of it. The seam's wording, that the whole batch is invisible until it
// completes, is stronger than this table provides, and the package
// documentation now says so.
//
// This test is what makes that statement checkable rather than a claim. One
// half proves the guarantee that is real, by reading the batch's keys from
// inside another atomic batch, which is to say under the same bucket locks:
// those reads must never see a mixture, and they would if the lock set were
// ever narrowed. The other half demonstrates the guarantee that is not, by
// reading with an ordinary Get. If that stops being observable, the design has
// acquired an isolation it does not claim, and both the package documentation
// and the descriptor that reports MultiKey atomicity need revisiting rather
// than leaving a reader to guess which of them is true.
func TestAnAtomicBatchIsIndivisibleToWritersAndNotToReaders(t *testing.T) {
	e := clht.New(clht.Config{Shards: 4})
	const width = 8
	keys := make([]string, width)
	hs := make([]uint64, width)
	for i := range keys {
		keys[i] = "batch-" + strconv.Itoa(i)
		hs[i] = e.Hash(keys[i])
		put(t, e, keys[i], "g0", 0)
	}

	var (
		writer  sync.WaitGroup
		checker sync.WaitGroup
		mixed   atomic.Int64
		torn    atomic.Int64
	)
	stop := make(chan struct{})
	writer.Add(1)
	go func() {
		defer writer.Done()
		for gen := 1; ; gen++ {
			select {
			case <-stop:
				return
			default:
			}
			val := "g" + strconv.Itoa(gen)
			if _, err := e.UpdateMany(hs, keys, 0, func(_ int, _ engine.Record, _ bool) (engine.Record, engine.Action, error) {
				return engine.Record{Val: val}, engine.ActionSet, nil
			}, true); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	checker.Add(1)

	// The locked reader. Its callback runs in the batch's own critical section,
	// with every one of these buckets held, so it observes one instant. It runs
	// a fixed number of times rather than until the probe below is satisfied,
	// because the probe is satisfied within microseconds and a check that has
	// not run is not a check.
	go func() {
		defer checker.Done()
		seen := make([]string, width)

		for remaining6 := 20000; remaining6 > 0; remaining6-- {

			if _, err := e.UpdateMany(hs, keys, 0, func(i int, cur engine.Record, _ bool) (engine.Record, engine.Action, error) {
				seen[i] = cur.Val
				return engine.Record{}, engine.ActionNone, nil
			}, true); err != nil {
				t.Error(err)
				return
			}
			for _, v := range seen {
				if v != seen[0] {
					mixed.Add(1)
				}
			}

		}

	}()

	// The lock-free reader. If the first and the last key hold different values
	// while the first has not changed across the pair of reads, a batch is half
	// applied at the middle read: every completed batch leaves all of these keys
	// equal, and the values only ever move forwards.
	if runtime.GOMAXPROCS(0) > 1 {

		for remaining7 := 5_000_000; remaining7 > 0; remaining7-- {

			if torn.Load() != 0 {
				break
			}
			first, _ := e.Get(hs[0], keys[0], 0)
			last, _ := e.Get(hs[width-1], keys[width-1], 0)
			again, _ := e.Get(hs[0], keys[0], 0)
			if first.Val == again.Val && last.Val != first.Val {
				torn.Add(1)
			}

		}

	}

	checker.Wait()
	close(stop)
	writer.Wait()

	if n := mixed.Load(); n != 0 {
		t.Errorf("%d reads taken under the batch's own bucket locks saw a mixture of two batches: the batch is not indivisible to writers", n)
	}
	if runtime.GOMAXPROCS(0) > 1 && torn.Load() == 0 {
		t.Error("no lock-free read fell inside a batch, so the isolation this package documents itself as giving up may no longer be given up: check the package documentation and memory/descriptor.go before deleting this")
	}
}
