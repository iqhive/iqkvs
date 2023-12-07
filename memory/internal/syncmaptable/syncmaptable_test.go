package syncmaptable_test

import (
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/engine/enginetest"
	"github.com/iqhive/iqkvs/memory/internal/syncmaptable"
)

func TestTable(t *testing.T) {
	enginetest.Run(t, func(t *testing.T) engine.Engine {
		return syncmaptable.New(syncmaptable.Config{Shards: 4})
	})
}

// The descriptor the front end publishes is built from Traits, so a trait that
// overstates the table becomes a promise the store makes to its callers. This
// table cannot take a point-in-time view of sync.Map, so it must neither
// implement the interface nor claim the capability, and the two must agree:
// claiming the trait without the interface would advertise a snapshot nobody
// can take.
func TestSnapshotsAreNeitherImplementedNorClaimed(t *testing.T) {
	tbl := syncmaptable.New(syncmaptable.Config{})

	if _, ok := any(tbl).(engine.Snapshotter); ok {
		t.Error("the table implements engine.Snapshotter, which sync.Map cannot support")
	}
	traits := tbl.Traits()
	if traits.Snapshot {
		t.Error("the traits claim a snapshot")
	}
	if traits.Ordered {
		t.Error("the traits claim bytewise ordering, which a hash trie does not give")
	}
	if traits.RangeIsConsistent {
		t.Error("the traits claim a consistent range, which sync.Map's walk is not")
	}
	if traits.Name == "" {
		t.Error("the traits carry no name, so the descriptor cannot say which table it has")
	}
	// The bake-off has a column for this, and a zero would read as a
	// pointer-free layout rather than as an unanswered question.
	if traits.GCPointersPerEntry <= 0 {
		t.Errorf("the traits report %v pointers per entry", traits.GCPointersPerEntry)
	}
	if got := tbl.Shards(); got != 1 {
		t.Errorf("Shards is %d; this table has no partition the sweeper can name", got)
	}
}

// Len and Bytes are kept by this wrapper rather than by sync.Map, so a single
// lost or duplicated adjustment leaves the store permanently miscounted, and
// nothing else in the system would ever correct it. This is the test that
// protects the counters against the concurrency they are exposed to.
func TestCountersStayExactUnderConcurrentWriters(t *testing.T) {
	tbl := syncmaptable.New(syncmaptable.Config{})

	const (
		writers      = 8
		perWriter    = 200
		value        = "value"
		deletedShare = 2
	)

	var (
		wg       sync.WaitGroup
		failures atomic.Int64
	)

	count := writers
	for w := 0; w < count; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()

			count2 := perWriter
			for i := 0; i < count2; i++ {

				k := "w" + strconv.Itoa(w) + "-" + strconv.Itoa(i)
				if set(tbl, k, value, 0) != nil {
					failures.Add(1)
					return
				}
				// Writing a second time is deliberate: overwriting must change
				// the size by the difference, not by the whole value.
				if set(tbl, k, value, 0) != nil {
					failures.Add(1)
					return
				}
				if i%deletedShare == 0 && erase(tbl, k) != nil {
					failures.Add(1)
					return
				}

			}

		}()

	}

	wg.Wait()
	if n := failures.Load(); n != 0 {
		t.Fatalf("%d writer(s) failed", n)
	}

	var (
		wantEntries int64
		wantBytes   int64
	)

	count3 := writers
	for w := 0; w < count3; w++ {

		count4 := perWriter
		for i := 0; i < count4; i++ {

			if i%deletedShare == 0 {
				continue
			}
			k := "w" + strconv.Itoa(w) + "-" + strconv.Itoa(i)
			wantEntries++
			wantBytes += int64(len(k) + len(value))

		}

	}

	if got := tbl.Len(); got != wantEntries {
		t.Errorf("Len is %d, want %d", got, wantEntries)
	}
	if got := tbl.Bytes(); got != wantBytes {
		t.Errorf("Bytes is %d, want %d", got, wantBytes)
	}

	// The counter must agree with the table itself, not merely with the
	// arithmetic above.
	var walked int64
	tbl.Range(0, func(string, engine.Record) bool {
		walked++
		return true
	})
	if walked != wantEntries {
		t.Errorf("Range visited %d entries while Len reports %d", walked, wantEntries)
	}
}

// The sweep stops when its budget is spent, and sync.Map's walk cannot be
// resumed where the last one stopped. If the walk ever failed to make progress
// from one call to the next, expired entries beyond the stopping point would
// never be reclaimed: reads would still hide them, so the only symptom would be
// memory that grows and never comes back.
func TestBudgetedSweepsEventuallyReclaimEverything(t *testing.T) {
	tbl := syncmaptable.New(syncmaptable.Config{})

	const (
		expiring  = 100
		permanent = 10
		budget    = 7
		expiry    = 1000
		now       = 2000
	)

	count5 := expiring
	for i := 0; i < count5; i++ {

		putExpiring(t, tbl, "e"+strconv.Itoa(i), "v", expiry)

	}

	count6 := permanent
	for i := 0; i < count6; i++ {

		put(t, tbl, "p"+strconv.Itoa(i), "v")

	}

	var (
		total int64
		calls int
		next  int64
	)
	for {
		calls++
		if calls > expiring {
			t.Fatalf("after %d budgeted sweeps, %d of %d entries had been reclaimed: the walk is not making progress",
				calls, total, expiring)
		}
		reclaimed, n := tbl.SweepShard(0, now, budget, nil)
		if reclaimed > budget {
			t.Fatalf("a sweep reclaimed %d entries on a budget of %d", reclaimed, budget)
		}
		total += int64(reclaimed)
		next = n
		if next == 0 {
			break
		}
		if next > now {
			t.Fatalf("the sweeper was told the next expiry is %d, which is in the future, while expired entries remain", next)
		}
	}

	if total != expiring {
		t.Errorf("the sweeps reclaimed %d entries, want %d", total, expiring)
	}
	if got := tbl.Len(); got != permanent {
		t.Errorf("%d entries remain, want the %d that never expire", got, permanent)
	}
	// A table with nothing left to expire must report no pending expiry, or the
	// sweeper walks it forever for nothing.
	reclaimed, n := tbl.SweepShard(0, now, budget, nil)
	if reclaimed != 0 || n != 0 {
		t.Errorf("a swept table reports reclaimed=%d next=%d", reclaimed, n)
	}
}

// Range walking a structure that changes underneath it is the hazard of not
// having a snapshot. The guarantee this table does make, and that the front
// end's scans depend on, is that a key present for the whole walk is visited:
// a scan that silently skipped live keys would corrupt anything built from it.
func TestRangeVisitsEveryKeyPresentThroughout(t *testing.T) {
	tbl := syncmaptable.New(syncmaptable.Config{})

	const (
		stable = 64
		churn  = 256
		rounds = 50
	)

	count7 := stable
	for i := 0; i < count7; i++ {

		put(t, tbl, "stable-"+strconv.Itoa(i), "v")

	}

	stop := make(chan struct{})
	var (
		wg       sync.WaitGroup
		failures atomic.Int64
	)

	count8 := 4
	for w := 0; w < count8; w++ {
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
				k := "churn-" + strconv.Itoa((w*churn+i)%churn)
				if set(tbl, k, "v", 0) != nil || erase(tbl, k) != nil {
					failures.Add(1)
					return
				}
			}
		}()

	}

	for remaining := rounds; remaining > 0; remaining-- {

		seen := make(map[string]struct{}, stable)
		tbl.Range(0, func(k string, _ engine.Record) bool {
			if _, dup := seen[k]; dup {
				t.Errorf("Range visited %q twice in one walk", k)
			}
			seen[k] = struct{}{}
			return true
		})

		count9 := stable
		for i := 0; i < count9; i++ {

			k := "stable-" + strconv.Itoa(i)
			if _, ok := seen[k]; !ok {
				close(stop)
				wg.Wait()
				t.Fatalf("Range missed %q, which was present for the whole walk", k)
			}

		}

	}

	close(stop)
	wg.Wait()
}

// A revision that went backwards after Clear would let a client holding a stale
// revision believe its copy is current, which is exactly what a compare-and-set
// built on revisions must never allow.
func TestRevisionsKeepIncreasingAcrossClear(t *testing.T) {
	tbl := syncmaptable.New(syncmaptable.Config{})

	put(t, tbl, "k", "before")
	before, _ := tbl.Get(0, "k", 0)

	tbl.Clear()
	if got := tbl.Len(); got != 0 {
		t.Fatalf("Clear left %d entries", got)
	}

	put(t, tbl, "k", "after")
	after, _ := tbl.Get(0, "k", 0)
	if after.Ver <= before.Ver {
		t.Errorf("the revision after Clear is %d, which does not increase past %d", after.Ver, before.Ver)
	}
}

func put(t *testing.T, tbl *syncmaptable.Table, key, value string) {
	t.Helper()
	putExpiring(t, tbl, key, value, 0)
}

func putExpiring(t *testing.T, tbl *syncmaptable.Table, key, value string, exp int64) {
	t.Helper()
	if err := set(tbl, key, value, exp); err != nil {
		t.Fatalf("writing %q: %v", key, err)
	}
}

// set and erase return their error rather than failing the test, because the
// concurrent tests call them from goroutines that are not the test's own, where
// Fatalf is not allowed.
func set(tbl *syncmaptable.Table, key, value string, exp int64) error {
	_, err := tbl.Update(tbl.Hash(key), key, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value, Exp: exp}, engine.ActionSet, nil
	})
	return err
}

func erase(tbl *syncmaptable.Table, key string) error {
	_, err := tbl.Update(tbl.Hash(key), key, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{}, engine.ActionDelete, nil
	})
	return err
}
