package freeze_test

import (
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/iqhive/iqkvs"

	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/engine/enginetest"
	"github.com/iqhive/iqkvs/memory/internal/freeze"
)

func TestTable(t *testing.T) {
	enginetest.Run(t, func(t *testing.T) engine.Engine {
		return freeze.New(freeze.Config{Shards: 4})
	})
}

// The default overlay limit is large enough that most of the suite never
// reaches a merge, so the whole contract is checked again with a limit of one,
// where every single write rebuilds the shard it touched. Every ordering
// question this design has lives in the merge, and this is the configuration
// that asks all of them on every operation.
func TestTableMergingOnEveryWrite(t *testing.T) {
	enginetest.Run(t, func(t *testing.T) engine.Engine {
		return freeze.New(freeze.Config{Shards: 4, OverlayLimit: 1})
	})
}

// One shard is the worst case for merge cost and the best for exposing an
// ordering bug that many shards would hide by spreading the keys.
func TestSingleShardTable(t *testing.T) {
	enginetest.Run(t, func(t *testing.T) engine.Engine {
		return freeze.New(freeze.Config{Shards: 1, OverlayLimit: 4})
	})
}

// A key that lives in both structures must be read from the overlay, because
// the overlay is where every write since the last merge went. Reading the
// frozen table first would return the value the merge froze rather than the one
// most recently written, which is a stale read dressed up as a fast one.
func TestTheOverlayShadowsTheFrozenTable(t *testing.T) {
	e := freeze.New(freeze.Config{Shards: 1, OverlayLimit: 4})

	set(t, e, "k", "frozen")
	mergeShard(t, e, "filler")

	set(t, e, "k", "overlaid")

	r, ok := e.Get(e.Hash("k"), "k", 0)
	if !ok || r.Val != "overlaid" {
		t.Errorf("Get returned %q found=%v; the frozen table shadowed the overlay", r.Val, ok)
	}
}

// A deletion cannot remove anything from the frozen table, so it leaves a
// tombstone. The tombstone must hide the key completely, and the merge that
// discards it must not let the key underneath come back.
func TestATombstoneHidesAFrozenEntryAcrossAMerge(t *testing.T) {
	e := freeze.New(freeze.Config{Shards: 1, OverlayLimit: 4})

	set(t, e, "gone", "v")
	set(t, e, "kept", "v")
	mergeShard(t, e, "filler")

	del(t, e, "gone")
	if _, ok := e.Get(e.Hash("gone"), "gone", 0); ok {
		t.Fatal("a tombstoned key was still readable")
	}

	// Enough writes to fold the tombstone into a new frozen table.
	mergeShard(t, e, "more-filler")

	if _, ok := e.Get(e.Hash("gone"), "gone", 0); ok {
		t.Error("the merge resurrected a deleted key: the tombstone was dropped without dropping the entry it hid")
	}
	if r, ok := e.Get(e.Hash("kept"), "kept", 0); !ok || r.Val != "v" {
		t.Errorf("the merge lost an untouched key: %q found=%v", r.Val, ok)
	}
}

// A deletion frees its bytes at once even though it frees no memory until the
// merge. Reporting the space a tombstoned entry still occupies would be honest
// about memory and wrong about the store's contents, and Bytes is documented as
// the size of what is held, not of what is allocated.
func TestDeletionAccountsForItsBytesBeforeTheMergeReclaimsThem(t *testing.T) {
	e := freeze.New(freeze.Config{Shards: 1, OverlayLimit: 64})

	set(t, e, "key", "value")
	if want := int64(len("key") + len("value")); e.Bytes() != want {
		t.Fatalf("Bytes = %d, want %d", e.Bytes(), want)
	}
	del(t, e, "key")
	if e.Bytes() != 0 || e.Len() != 0 {
		t.Errorf("after a deletion, Bytes=%d Len=%d", e.Bytes(), e.Len())
	}
}

// Overwriting a key that only the frozen table holds changes the size by the
// difference, not by the whole value. The difference is against the record the
// frozen table holds, which is the one the overlay is about to shadow, and
// getting that wrong compounds silently for as long as the store runs.
func TestOverwritingAcrossTheFreezeLineAccountsForTheDifference(t *testing.T) {
	e := freeze.New(freeze.Config{Shards: 1, OverlayLimit: 4})

	set(t, e, "key", "short")
	mergeShard(t, e, "filler")

	before := e.Bytes()
	set(t, e, "key", "a much longer value")
	if want := before + int64(len("a much longer value")-len("short")); e.Bytes() != want {
		t.Errorf("Bytes = %d, want %d", e.Bytes(), want)
	}
}

// The merge is the whole design, and it must be invisible. A key that is
// present throughout must be readable at every instant, with a value that was
// actually written, however many merges run underneath the reader. A reader
// that loaded the frozen table before the overlay would lose keys here, and it
// would lose them only under this exact interleaving, which is why the test
// runs one.
func TestAMergeNeverHidesAKeyFromAConcurrentReader(t *testing.T) {
	const (
		stable  = 200
		churn   = 64
		readers = 8
		writes  = 4000
	)

	e := freeze.New(freeze.Config{Shards: 2, OverlayLimit: 8})

	count := stable
	for i := 0; i < count; i++ {

		set(t, e, "stable"+strconv.Itoa(i), "constant")

	}

	var (
		missing atomic.Int64
		wrong   atomic.Int64
		readWG  sync.WaitGroup
		writeWG sync.WaitGroup
	)
	stop := make(chan struct{})
	writeWG.Add(1)
	go func() {
		defer writeWG.Done()

		count2 := writes
		for i := 0; i < count2; i++ {
			i := i

			k := "churn" + strconv.Itoa(i%churn)
			if i%3 == 2 {
				_, err := e.Update(e.Hash(k), k, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
					return engine.Record{}, engine.ActionDelete, nil
				})
				if err != nil {
					t.Error(err)
					return
				}
				continue
			}
			_, err := e.Update(e.Hash(k), k, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
				return engine.Record{Val: strconv.Itoa(i)}, engine.ActionSet, nil
			})
			if err != nil {
				t.Error(err)
				return
			}

		}

	}()

	for remaining := readers; remaining > 0; remaining-- {
		readWG.Add(1)
		go func() {
			defer readWG.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}

				count3 := stable
				for i := 0; i < count3; i++ {

					k := "stable" + strconv.Itoa(i)
					r, ok := e.Get(e.Hash(k), k, 0)
					switch {
					case !ok:
						missing.Add(1)
						return
					case r.Val != "constant":
						wrong.Add(1)
						return
					}

				}

			}
		}()

	}

	writeWG.Wait()
	close(stop)
	readWG.Wait()

	if n := missing.Load(); n != 0 {
		t.Errorf("%d read(s) lost a key that was present throughout: a merge was visible to a reader", n)
	}
	if n := wrong.Load(); n != 0 {
		t.Errorf("%d read(s) returned a value that was never written", n)
	}
}

// The same property for Range, which has the same two-load hazard and one
// extra: a key can be yielded twice if the frozen pass does not skip what the
// overlay pass already yielded.
func TestRangeSeesEveryKeyExactlyOnceWhileMergesRun(t *testing.T) {
	const (
		stable = 150
		churn  = 64
		walks  = 200
		writes = 4000
	)

	e := freeze.New(freeze.Config{Shards: 2, OverlayLimit: 8})

	count4 := stable
	for i := 0; i < count4; i++ {

		set(t, e, "stable"+strconv.Itoa(i), "constant")

	}

	var (
		writeWG sync.WaitGroup
		readWG  sync.WaitGroup
	)
	stop := make(chan struct{})
	writeWG.Add(1)
	go func() {
		defer writeWG.Done()

		count5 := writes
		for i := 0; i < count5; i++ {
			i := i

			k := "churn" + strconv.Itoa(i%churn)
			_, err := e.Update(e.Hash(k), k, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
				if i%3 == 2 {
					return engine.Record{}, engine.ActionDelete, nil
				}
				return engine.Record{Val: "v"}, engine.ActionSet, nil
			})
			if err != nil {
				t.Error(err)
				return
			}

		}

	}()
	readWG.Add(1)
	go func() {
		defer readWG.Done()

		for remaining2 := walks; remaining2 > 0; remaining2-- {

			select {
			case <-stop:
				return
			default:
			}
			seen := make(map[string]int, stable)
			e.Range(0, func(k string, r engine.Record) bool {
				seen[k]++
				return true
			})

			count6 := stable
			for i := 0; i < count6; i++ {

				k := "stable" + strconv.Itoa(i)
				if n := seen[k]; n != 1 {
					t.Errorf("Range visited %q %d times while a merge was running, want once", k, n)
					return
				}

			}

		}

	}()

	writeWG.Wait()
	close(stop)
	readWG.Wait()
}

// A snapshot is a moment. Both generations it holds are immutable, so later
// writes and later merges must be invisible in it, and the entry count must
// account for the overlay's tombstones and insertions rather than reporting the
// frozen table's length.
func TestSnapshotIsUnaffectedByLaterWritesAndMerges(t *testing.T) {
	e := freeze.New(freeze.Config{Shards: 1, OverlayLimit: 4})

	set(t, e, "frozen", "original")
	mergeShard(t, e, "filler")
	set(t, e, "overlaid", "original")

	view := e.Snapshot()
	defer view.Release()
	want := view.Len()

	set(t, e, "frozen", "changed")
	set(t, e, "overlaid", "changed")
	del(t, e, "frozen")
	mergeShard(t, e, "more-filler")

	for _, k := range []string{"frozen", "overlaid"} {
		r, ok := view.Get(e.Hash(k), k, 0)
		if !ok || r.Val != "original" {
			t.Errorf("the snapshot shows %q for %q, found=%v", r.Val, k, ok)
		}
	}
	if view.Len() != want {
		t.Errorf("the snapshot holds %d entries, want the %d it was taken with", view.Len(), want)
	}

	var n int64
	view.Range(0, func(string, engine.Record) bool {
		n++
		return true
	})
	if n != want {
		t.Errorf("the snapshot ranged over %d entries but reports %d", n, want)
	}
}

// The counters are how the bake-off sees what this design cost. The ratio of
// publications to merges is the amortisation factor the whole design is betting
// on, so a table whose merge count tracks its write count is a table configured
// to be the copy-on-write table with extra steps.
func TestTheAmortisationFactorIsReported(t *testing.T) {
	const (
		limit  = 8
		writes = 200
	)
	e := freeze.New(freeze.Config{Shards: 1, OverlayLimit: limit})

	count7 := writes
	for i := 0; i < count7; i++ {

		set(t, e, "k"+strconv.Itoa(i), "v")

	}

	stats := &iqkvs.Stats{}
	e.Stats(stats)

	if stats.Compactions != stats.StructuralPublications {
		t.Errorf("Compactions = %d, StructuralPublications = %d; a merge is both", stats.Compactions, stats.StructuralPublications)
	}
	if want := uint64(writes / limit); stats.StructuralPublications != want {
		t.Errorf("%d merges for %d writes at a limit of %d, want %d", stats.StructuralPublications, writes, limit, want)
	}
	if stats.Publications <= stats.StructuralPublications {
		t.Errorf("Publications = %d is not more than the %d merges; every write publishes an overlay too",
			stats.Publications, stats.StructuralPublications)
	}
	if stats.OverlayEntries >= limit {
		t.Errorf("the overlay holds %d entries at rest, which is not below the limit of %d", stats.OverlayEntries, limit)
	}
	if stats.RebuildNanosTotal == 0 || stats.RebuildNanosMax == 0 {
		t.Errorf("rebuild time was not recorded: total=%d max=%d", stats.RebuildNanosTotal, stats.RebuildNanosMax)
	}
}

// Expiry crosses the freeze line: an entry can expire while it is in the frozen
// table, where the sweeper cannot delete it and must tombstone it instead. The
// entry has to disappear from every view at its deadline whatever the sweeper
// has yet to do, and the sweep must not lose the permanent entries around it.
func TestSweepReclaimsAcrossTheFreezeLine(t *testing.T) {
	const deadline = 1000

	e := freeze.New(freeze.Config{Shards: 1, OverlayLimit: 8})
	setWithExpiry(t, e, "frozen-expiring", "v", deadline)
	set(t, e, "frozen-permanent", "v")
	mergeShard(t, e, "filler")
	setWithExpiry(t, e, "overlay-expiring", "v", deadline)
	set(t, e, "overlay-permanent", "v")

	for _, k := range []string{"frozen-expiring", "overlay-expiring"} {
		if _, ok := e.Get(e.Hash(k), k, deadline); ok {
			t.Errorf("%q was visible at its expiry, before any sweep", k)
		}
	}

	// The filler that forced the merge is still in the table, so the count that
	// means anything is the change across the sweep, not its absolute value.
	before := e.Len()
	expired := map[string]bool{}
	var reclaimed int

	for remaining3 := 10; remaining3 > 0; remaining3-- {

		n, next := e.SweepShard(0, deadline, 100, func(k string, _ engine.Record) {
			expired[k] = true
		})
		reclaimed += n
		if next == 0 {
			break
		}

	}

	if reclaimed != 2 {
		t.Errorf("the sweep reclaimed %d entries, want 2", reclaimed)
	}
	if !expired["frozen-expiring"] || !expired["overlay-expiring"] {
		t.Errorf("the sweep reported %v, want both expiring keys", expired)
	}
	for _, k := range []string{"frozen-permanent", "overlay-permanent"} {
		if _, ok := e.Get(e.Hash(k), k, deadline); !ok {
			t.Errorf("the sweep removed %q, which has no expiry", k)
		}
	}
	if want := before - 2; e.Len() != want {
		t.Errorf("Len = %d after reclaiming both expiring entries, want %d", e.Len(), want)
	}
}

// The sweeper must never report an expiry for a key that is not expired. A
// frozen entry whose deadline has passed can be shadowed by a live overlay
// entry written after it, and a sweeper that walked the frozen table on its own
// would announce the death of a key that is perfectly alive.
func TestSweepDoesNotReclaimAFrozenEntryThatTheOverlayHasReplaced(t *testing.T) {
	const deadline = 1000

	e := freeze.New(freeze.Config{Shards: 1, OverlayLimit: 8})
	setWithExpiry(t, e, "k", "expiring", deadline)
	mergeShard(t, e, "filler")
	set(t, e, "k", "renewed")

	var announced []string
	n, _ := e.SweepShard(0, deadline, 100, func(k string, _ engine.Record) {
		announced = append(announced, k)
	})
	if n != 0 || len(announced) != 0 {
		t.Errorf("the sweep reclaimed %d entries and announced %v; the overlay had already replaced the expiring one", n, announced)
	}
	if r, ok := e.Get(e.Hash("k"), "k", deadline); !ok || r.Val != "renewed" {
		t.Errorf("Get returned %q found=%v after the sweep", r.Val, ok)
	}
}

func set(t *testing.T, e engine.Engine, key, value string) {
	t.Helper()
	setWithExpiry(t, e, key, value, 0)
}

func setWithExpiry(t *testing.T, e engine.Engine, key, value string, exp int64) {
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

// mergeShard writes enough throwaway keys to push the overlay past its limit,
// so that a test can put a key on the far side of a merge without reaching into
// the package. The keys are named after the caller's prefix so that two calls
// in one test do not collide.
func mergeShard(t *testing.T, e engine.Engine, prefix string) {
	t.Helper()
	before := merges(t, e)
	for i := 0; merges(t, e) == before; i++ {
		if i > 4096 {
			t.Fatal("no merge happened after 4096 writes; the overlay limit is not being enforced")
		}
		set(t, e, prefix+"-"+strconv.Itoa(i), "v")
	}
}

func merges(t *testing.T, e engine.Engine) uint64 {
	t.Helper()
	stats := &iqkvs.Stats{}
	e.Stats(stats)
	return stats.StructuralPublications
}
