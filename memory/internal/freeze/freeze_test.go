package freeze_test

import (
	"strconv"
	"testing"
	"time"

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
	if keys, values := e.Bytes(); keys != int64(len("key")) || values != int64(len("value")) {
		t.Fatalf("the table reports %d bytes of keys and %d of values, want %d and %d",
			keys, values, len("key"), len("value"))
	}
	del(t, e, "key")
	if keys, values := e.Bytes(); keys != 0 || values != 0 || e.Len() != 0 {
		t.Errorf("after a deletion, the table reports %d bytes of keys, %d of values and Len=%d",
			keys, values, e.Len())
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

	beforeKeys, beforeValues := e.Bytes()
	set(t, e, "key", "a much longer value")
	// The key is unchanged, so its half must be, which is the other way this
	// goes wrong: an engine that added the key's bytes again on a write across
	// the line would have passed on the total.
	wantValues := beforeValues + int64(len("a much longer value")-len("short"))
	if keys, values := e.Bytes(); keys != beforeKeys || values != wantValues {
		t.Errorf("the table reports %d bytes of keys and %d of values, want %d and %d",
			keys, values, beforeKeys, wantValues)
	}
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
	for i := range writes {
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
	if stats.RebuildNanosMax > stats.RebuildNanosTotal {
		t.Errorf("the longest rebuild took %dns and all of them %dns", stats.RebuildNanosMax, stats.RebuildNanosTotal)
	}
	// Where the monotonic clock steps more coarsely than a rebuild takes, as
	// on Windows, every rebuild can measure zero, so the time is required
	// only where the clock could have seen it.
	if (stats.RebuildNanosTotal == 0 || stats.RebuildNanosMax == 0) && clockStep() < time.Microsecond {
		t.Errorf("rebuild time was not recorded: total=%d max=%d", stats.RebuildNanosTotal, stats.RebuildNanosMax)
	}
}

// clockStep is the smallest step the monotonic clock took in five tries.
func clockStep() time.Duration {
	best := time.Duration(1<<63 - 1)
	for range 5 {
		start := time.Now()
		for {
			if d := time.Since(start); d > 0 {
				best = min(best, d)
				break
			}
		}
	}
	return best
}

// A threshold larger than a shard's working set can leave every key in the
// overlay. Exercise a small store to ensure writes actually trigger a merge.
func TestAStoreOfADeclaredSizeActuallyMerges(t *testing.T) {
	const (
		shards  = 64
		entries = 10_000
	)

	e := freeze.New(freeze.Config{Shards: shards, ExpectedEntries: entries})
	for i := range entries {
		set(t, e, "k"+strconv.Itoa(i), "v")
	}

	stats := &iqkvs.Stats{}
	e.Stats(stats)

	if stats.StructuralPublications == 0 {
		t.Fatalf("a store of %d entries over %d shards never merged: the overlay limit is larger than a shard will ever be",
			entries, shards)
	}
	if stats.RebuildNanosTotal == 0 {
		t.Errorf("no rebuild time was recorded across %d merges", stats.StructuralPublications)
	}

	// The overlay is meant to be the small generation. Holding an eighth of the
	// store would already mean the frozen table is not carrying the store.
	if want := uint64(entries / 8); stats.OverlayEntries > want {
		t.Errorf("the overlays hold %d of the %d entries at rest, want no more than %d",
			stats.OverlayEntries, entries, want)
	}

	// The amortisation factor is publications per merge, and the derivation
	// asks for the square root of a shard, which is 13 for this store. A factor
	// far above that is a table that is merging too rarely to keep its frozen
	// table current; far below it is the copy-on-write table with extra steps.
	if factor := stats.Publications / stats.StructuralPublications; factor < 4 || factor > 32 {
		t.Errorf("%d publications per merge, want near the 13 the square root of a shard of %d entries asks for",
			factor, entries/shards)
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
	for range 10 {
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
	_, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value, Exp: exp}, engine.ActionSet, nil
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

func TestASnapshotIsOneInstantAcrossShards(t *testing.T) {
	enginetest.RunSnapshotIsOneInstant(t, func(*testing.T) engine.Engine {
		return freeze.New(freeze.Config{Shards: enginetest.SnapshotShards})
	})
}
