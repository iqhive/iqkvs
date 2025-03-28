package generic

import (
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
)

// keyForShard returns a key that lands in the named shard, so that a test can
// say which partition a write goes to without the store exposing one.
func keyForShard(t *testing.T, tbl table[string, int], want int) string {
	t.Helper()
	for i := range 1 << 22 {
		k := "k" + strconv.Itoa(i)
		if ihash.Shard(tbl.hash(k), tbl.shards()) == want {
			return k
		}
	}
	t.Fatalf("no key among four million landed in shard %d of %d", want, tbl.shards())
	return ""
}

// A snapshot says it is a single instant, and a caller who is told that is
// entitled to an order that some instant of the store actually had.
//
// The defect this protects against collected the shards' published generations
// one at a time with nothing holding the writers off, so a write that landed in
// a shard the collection had not reached yet was included while an earlier
// write to a shard it had already passed was not. The view then showed the
// second of two ordered writes without the first, which is a state the store
// was never in.
//
// The writer here always writes first and then second, so at any instant of the
// store the value under first is the one under second or one ahead of it. A
// view showing second ahead of first is a view of two different moments.
func TestASnapshotIsOneInstantAcrossShards(t *testing.T) {
	// Enough shards that collecting them takes long enough for a writer to get
	// between the first and the last, which is what makes a defect that is
	// always present also observable.
	const shards = 512
	s := NewReadMostly[string, int](Config[int]{Memory: memory.Config{Shards: shards}})
	t.Cleanup(func() { _ = s.Close() })

	first := keyForShard(t, s.tbl, 0)
	second := keyForShard(t, s.tbl, shards-1)
	if err := s.Set(first, 0); err != nil {
		t.Fatal(err)
	}
	if err := s.Set(second, 0); err != nil {
		t.Fatal(err)
	}

	var (
		stop  atomic.Bool
		wg    sync.WaitGroup
		torn  atomic.Int64
		saw   atomic.Int64
		wrote atomic.Int64
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for n := 1; !stop.Load(); n++ {
			if err := s.Set(first, n); err != nil {
				return
			}
			if err := s.Set(second, n); err != nil {
				return
			}
			wrote.Store(int64(n))
		}
	}()

	for range 20000 {
		snap := s.Snapshot()
		a, aok := snap.Get(first)
		b, bok := snap.Get(second)
		snap.Release()
		if !aok || !bok {
			t.Fatal("a key written before the snapshot was taken was missing from it")
		}
		saw.Add(1)
		if b > a {
			torn.Add(1)
		}
	}
	stop.Store(true)
	wg.Wait()

	if n := torn.Load(); n != 0 {
		t.Errorf("%d of %d snapshots showed the later of two ordered writes without the earlier one",
			n, saw.Load())
	}
	if wrote.Load() < 100 {
		t.Fatalf("the writer only managed %d rounds, so the test proved nothing", wrote.Load())
	}
}

// Counting what is in the store must not copy what is in the store.
//
// The defect this protects against materialised every live entry of a shard
// into a slice before yielding any of them, which is the price of letting a
// caller's callback write to the store from inside a walk. Len has no callback
// worth protecting: it counts. Paying a copy of the whole store to add up a
// number is a cost with nothing on the other side of it.
//
// Zero is the assertion rather than some allowance, because an allowance is a
// number that grows quietly. A count reads what is there and returns an
// integer, and nothing about that needs the heap.
func TestCountingTheStoreDoesNotCopyIt(t *testing.T) {
	// Both kinds of store, because they take different routes through the
	// count. One that has never held an expiring entry can answer from the
	// maps' own lengths; one that has must look at every entry against the
	// deadline. Only the second route is where a copy could creep back in.
	for _, expiring := range []bool{false, true} {
		for _, engine := range []memory.EngineKind{memory.EngineCOW, memory.EngineStriped} {
			name := engine.String() + "/permanent"
			if expiring {
				name = engine.String() + "/expiring"
			}
			t.Run(name, func(t *testing.T) {
				const entries = 10000
				clock := kvtest.NewClock()
				cfg := Config[int]{Memory: memory.Config{
					Shards:          8,
					ExpectedEntries: entries,
					Clock:           testClock{clock},
					// A precise clock and an hourly sweep, so that nothing of
					// this store's own runs during the measurement and the
					// allocations counted are the ones the count made.
					Expiration: memory.ExpirationConfig{ClockResolution: -1, SweepInterval: time.Hour},
				}}
				s := newStore[string, int](cfg, engine)
				t.Cleanup(func() { _ = s.Close() })

				for i := range entries {
					var err error
					switch {
					case expiring:
						err = s.SetTTL("k"+strconv.Itoa(i), i, time.Hour)
					default:
						err = s.Set("k"+strconv.Itoa(i), i)
					}
					if err != nil {
						t.Fatal(err)
					}
				}
				if n := s.Len(); n != entries {
					t.Fatalf("the store counts %d entries and holds %d", n, entries)
				}
				if allocs := testing.AllocsPerRun(5, func() { s.Len() }); allocs != 0 {
					t.Errorf("counting %d entries allocated %v times", entries, allocs)
				}
			})
		}
	}
}

// Counting a snapshot must not copy the snapshot either.
//
// This is the same property as [TestCountingTheStoreDoesNotCopyIt] guards for
// the store, and it needs its own test because for a while it was not true.
// count was added to the table interface and not to the view, so the store
// stopped walking to count and the snapshot went on doing it, allocating a
// closure on every call to arrive at a single number. That left the one
// counting path in the package that the store's own test could never reach.
//
// The shard count is left at the default. The property holds at any of them, so
// there is no reason to pin one, and the default is the number a caller will
// actually meet.
func TestCountingASnapshotDoesNotCopyIt(t *testing.T) {
	// Both routes through the count, as for the store: a snapshot of a store
	// that has never held an expiring entry can answer from the generations'
	// own lengths, while one taken from a store that has must check every
	// entry against the deadline. A copy could creep back into either.
	for _, expiring := range []bool{false, true} {
		name := "permanent"
		if expiring {
			name = "expiring"
		}
		t.Run(name, func(t *testing.T) {
			const entries = 10000
			clock := kvtest.NewClock()
			cfg := Config[int]{Memory: memory.Config{
				ExpectedEntries: entries,
				Clock:           testClock{clock},
				// A precise clock and an hourly sweep, so that nothing of this
				// store's own runs during the measurement and the allocations
				// counted are the ones the count made.
				Expiration: memory.ExpirationConfig{ClockResolution: -1, SweepInterval: time.Hour},
			}}
			s := NewReadMostly[string, int](cfg)
			t.Cleanup(func() { _ = s.Close() })

			for i := range entries {
				var err error
				switch {
				case expiring:
					err = s.SetTTL("k"+strconv.Itoa(i), i, time.Hour)
				default:
					err = s.Set("k"+strconv.Itoa(i), i)
				}
				if err != nil {
					t.Fatal(err)
				}
			}

			snap := s.Snapshot()
			t.Cleanup(snap.Release)
			if n := snap.Len(); n != entries {
				t.Fatalf("the snapshot counts %d entries and the store holds %d", n, entries)
			}
			if allocs := testing.AllocsPerRun(5, func() { snap.Len() }); allocs != 0 {
				t.Errorf("counting a snapshot of %d entries allocated %v times", entries, allocs)
			}
		})
	}
}

// benchEntries scales a key count down under -short.
//
// The smoke run in this repository's verify target passes -short, and
// populating a copy-on-write store costs a shard copy per write, so a hundred
// thousand keys is half a minute of setup to measure a count that takes
// nanoseconds. It divides rather than caps, so the sizes stay distinct and the
// two cases keep separate names.
func benchEntries(n int) int {
	if testing.Short() {
		return max(n/100, 100)
	}
	return n
}

// BenchmarkLen measures what counting costs on each structure, which is the
// number the finding about materialising a walk is made of.
//
// The two expiry cases are separate because two different savings are in play
// and reporting their sum as one would overstate what not copying a shard is
// worth. A store that has never held an expiring entry can answer from the
// maps' own lengths, so it never looks at an entry at all. A store that has
// held one must examine every entry against the deadline, and there the only
// saving is the copy.
func BenchmarkLen(b *testing.B) {
	for _, engine := range []memory.EngineKind{memory.EngineCOW, memory.EngineStriped} {
		for _, size := range []int{1000, 100000} {
			entries := benchEntries(size)
			for _, expiring := range []bool{false, true} {
				name := engine.String() + "/" + strconv.Itoa(entries) + "/permanent"
				if expiring {
					name = engine.String() + "/" + strconv.Itoa(entries) + "/expiring"
				}
				b.Run(name, func(b *testing.B) {
					cfg := Config[int]{Memory: memory.Config{Shards: 8, ExpectedEntries: entries}}
					s := newStore[string, int](cfg, engine)
					b.Cleanup(func() { _ = s.Close() })
					for i := range entries {
						var err error
						switch {
						case expiring:
							err = s.SetTTL("k"+strconv.Itoa(i), i, time.Hour)
						default:
							err = s.Set("k"+strconv.Itoa(i), i)
						}
						if err != nil {
							b.Fatal(err)
						}
					}
					if n := s.Len(); n != int64(entries) {
						b.Fatalf("the store counts %d of %d entries before the run", n, entries)
					}
					b.ReportAllocs()
					b.ResetTimer()
					var sink int64
					for b.Loop() {
						sink += s.Len()
					}
					if sink == 0 {
						b.Fatal("the store counted nothing")
					}
				})
			}
		}
	}
}

// A snapshot holds every lock it has taken until it has taken the last one, and
// that is what a writer's wait is actually made of.
//
// The defect this protects against was a sentence rather than a statement: the
// collection's doc comment said writers wait for the length of one atomic load
// per shard, about a microsecond at the default shard count. That was the cost
// of the unlocked collection that came before it, and it survived the change
// that added the locks. A writer whose shard was collected first is held until
// the last shard is in hand, and each acquisition can queue behind a whole
// shard clone, so the wait compounds along the shards instead of summing loads
// across them.
//
// It is written without timings on purpose. A percentile measured on a shared
// machine says nothing worth pinning a test to, so this blocks the collection
// on one shard by force and then shows that a writer to a different shard, one
// the collection passed long ago, is still waiting on it.
// BenchmarkSnapshotUnderWrites is where the cost is measured; this is where the
// mechanism is held in place.
func TestASnapshotHoldsEveryLockUntilItHasThemAll(t *testing.T) {
	// The default shard count, because the claim the comment made was about the
	// default. Any count above one exhibits the mechanism, so there is nothing
	// to gain by pinning a different one.
	s := NewReadMostly[string, int](Config[int]{})
	t.Cleanup(func() { _ = s.Close() })
	tbl, ok := s.tbl.(*cowTable[string, int])
	if !ok {
		t.Fatalf("a read-mostly store is %T and not the copy-on-write table", s.tbl)
	}
	if tbl.shards() < 2 {
		t.Fatalf("the default shard count is %d, and this needs a shard the collection reaches after the writer's", tbl.shards())
	}

	// The writer's shard is collected first and the blocked one last, so what
	// separates them is the entire collection.
	const writerShard = 0
	blockedShard := tbl.shards() - 1
	writerKey := keyForShard(t, tbl, writerShard)

	var wg sync.WaitGroup
	// Registered first so that it runs last: the goroutines below must be let
	// go before anything waits for them, and Close must not run until they have
	// finished with the store.
	defer wg.Wait()

	var unblockOnce sync.Once
	unblock := func() { unblockOnce.Do(tbl.parts[blockedShard].mu.Unlock) }
	tbl.parts[blockedShard].mu.Lock()
	defer unblock()

	snapshotDone := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(snapshotDone)
		s.Snapshot().Release()
	}()

	// Wait until the collection has taken the writer's shard. Once it has, it
	// cannot give it back before it reaches the shard this test is holding.
	deadline := time.Now().Add(30 * time.Second)
	for tbl.parts[writerShard].mu.TryLock() {
		tbl.parts[writerShard].mu.Unlock()
		if time.Now().After(deadline) {
			t.Fatal("the collection never took the first shard")
		}
	}

	writeDone := make(chan struct{})
	var writeErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(writeDone)
		writeErr = s.Set(writerKey, 1)
	}()

	// The writer is not waiting for its own shard, which nothing else is
	// writing to, and it is not waiting for an atomic load. It is waiting for a
	// shard it has nothing to do with, for as long as that shard takes.
	select {
	case <-writeDone:
		t.Fatal("a write completed while a snapshot held its shard and waited for another")
	case <-time.After(100 * time.Millisecond):
	}
	select {
	case <-snapshotDone:
		t.Fatal("the collection finished without the shard this test is holding")
	default:
	}

	// Letting the far shard go releases the writer, which is what says the two
	// were joined by the collection and not by something else.
	unblock()
	select {
	case <-writeDone:
	case <-time.After(30 * time.Second):
		t.Fatal("the write never completed once the collection was let through")
	}
	if writeErr != nil {
		t.Errorf("the write failed: %v", writeErr)
	}
	<-snapshotDone
}

// BenchmarkSnapshot measures what taking a point-in-time view costs when
// nothing else is writing to the store.
//
// That is a floor and not a bound, which is the whole reason this benchmark is
// not left on its own. With no writer running, every lock the collection takes
// is uncontended, so what this reports is the cost of the loads and the slice
// and nothing else. A writer changes the shape of it entirely: the collection
// holds each lock until it holds them all, and can queue behind a shard clone
// at any one of them. BenchmarkSnapshotUnderWrites is where that case is
// measured. Readers are in neither: they never take these locks.
func BenchmarkSnapshot(b *testing.B) {
	for _, shards := range []int{64, 512} {
		b.Run(strconv.Itoa(shards)+"shards", func(b *testing.B) {
			entries := benchEntries(10000)
			cfg := Config[int]{Memory: memory.Config{Shards: shards, ExpectedEntries: entries}}
			s := NewReadMostly[string, int](cfg)
			b.Cleanup(func() { _ = s.Close() })
			for i := range entries {
				if err := s.Set("k"+strconv.Itoa(i), i); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				snap := s.Snapshot()
				snap.Release()
			}
		})
	}
}

// BenchmarkSnapshotUnderWrites measures what a writer pays while somebody is
// taking snapshots, which is the case the collection's cost is really about and
// the one nothing here used to measure.
//
// BenchmarkSnapshot times an uncontended collection, and a reader who had only
// that number would conclude a writer waits about as long as the loads take.
// It does not: the collection holds every lock it has taken until it has the
// last one, and each acquisition can queue behind a whole shard clone. The two
// cases are run under the same name so that the pair can be compared directly,
// and the unit is the write rather than the snapshot because the writer is who
// is being asked about.
//
// Two shard counts, because the direction is genuinely unsettled. More shards
// mean more acquisitions and so more places to queue, while each shard is
// smaller and so each clone is shorter, and which of those wins is a question
// for the B-RM suites on a quiet machine rather than for a comment.
func BenchmarkSnapshotUnderWrites(b *testing.B) {
	for _, shards := range []int{64, 512} {
		for _, snapshotting := range []bool{false, true} {
			name := strconv.Itoa(shards) + "shards/writes-alone"
			if snapshotting {
				name = strconv.Itoa(shards) + "shards/writes-with-a-snapshotter"
			}
			b.Run(name, func(b *testing.B) {
				entries := benchEntries(10000)
				cfg := Config[int]{Memory: memory.Config{Shards: shards, ExpectedEntries: entries}}
				s := NewReadMostly[string, int](cfg)
				b.Cleanup(func() { _ = s.Close() })
				keys := make([]string, entries)
				for i := range entries {
					keys[i] = "k" + strconv.Itoa(i)
					if err := s.Set(keys[i], i); err != nil {
						b.Fatal(err)
					}
				}

				var stop atomic.Bool
				var wg sync.WaitGroup
				if snapshotting {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for !stop.Load() {
							s.Snapshot().Release()
						}
					}()
				}

				b.ResetTimer()
				i := 0
				for b.Loop() {
					if err := s.Set(keys[i%entries], i); err != nil {
						b.Fatal(err)
					}
					i++
				}
				b.StopTimer()

				stop.Store(true)
				wg.Wait()
			})
		}
	}
}
