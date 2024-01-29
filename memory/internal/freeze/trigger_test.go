package freeze_test

import (
	"strconv"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/freeze"
)

// A merge is the only thing in this table that returns memory: the sweeper and
// a deletion can both only write tombstones, and a tombstone costs the overlay
// slot plus the frozen entry it hides. Three paths publish an overlay and so
// three paths have to test whether it has reached the threshold, and only one
// of them, the ordinary write, was tested. Deleting either of the other two
// left the whole suite green while making the store that uses that path leak:
// entries that leave by expiry rather than by deletion, and stores written only
// through batches, would then grow an unbounded overlay and pin every dead
// frozen entry for the life of the process.

// overlayEntries reports how many entries the table's overlays hold in total,
// which is the number a missing merge trigger leaves climbing.
func overlayEntries(t *testing.T, e engine.Engine) uint64 {
	t.Helper()
	stats := &iqkvs.Stats{}
	e.Stats(stats)
	return stats.OverlayEntries
}

// A sweep that tombstones more entries than the overlay limit must merge. The
// sweeper cannot remove a frozen entry, so a store whose entries leave by
// expiry reclaims nothing at all until a merge folds those tombstones away, and
// nothing else on that path will ever fold them: the expired entries are gone
// from every view and still occupying memory. The existing sweep test reclaims
// two entries against a limit of eight, so it never reaches the threshold.
func TestASweepThatFillsTheOverlayMerges(t *testing.T) {
	const (
		deadline = 1000
		limit    = 4
		expiring = 8
	)

	e := freeze.New(freeze.Config{Shards: 1, OverlayLimit: limit})

	count := expiring
	for i := 0; i < count; i++ {

		setWithExpiry(t, e, "exp"+strconv.Itoa(i), "value", deadline)

	}

	set(t, e, "permanent", "value")
	// Everything into the frozen table, so that the sweep has nothing it can do
	// but tombstone, which is the case this test exists for.
	mergeShard(t, e, "filler")

	before := merges(t, e)
	n, _ := e.SweepShard(0, deadline, 100, nil)
	if n != expiring {
		t.Fatalf("the sweep reclaimed %d entries, want %d", n, expiring)
	}

	if got := merges(t, e) - before; got != 1 {
		t.Errorf("%d merges after a sweep that wrote %d tombstones against a limit of %d, want 1",
			got, expiring, limit)
	}
	if n := overlayEntries(t, e); n != 0 {
		t.Errorf("%d entries left in the overlay after the sweep: the tombstones were never folded away, so the memory they hide is pinned",
			n)
	}
	if _, ok := e.Get(e.Hash("permanent"), "permanent", deadline); !ok {
		t.Error("the merge that the sweep triggered lost an entry that had no expiry")
	}
}

// An atomic batch publishes one overlay per shard it touches and must check
// that overlay against the threshold, because a batch is the one write that can
// carry a shard past the limit in a single publication. A store written only
// through batches would otherwise never merge: its frozen table would stay as
// the last ordinary write left it and every batch would copy an overlay holding
// the whole store.
func TestAnAtomicBatchThatFillsTheOverlayMerges(t *testing.T) {
	const (
		limit = 4
		keys  = 8
	)

	e := freeze.New(freeze.Config{Shards: 1, OverlayLimit: limit})
	ks := make([]string, keys)
	hs := make([]uint64, keys)
	for i := range ks {
		ks[i] = "b" + strconv.Itoa(i)
		hs[i] = e.Hash(ks[i])
	}

	before := merges(t, e)
	if _, err := e.UpdateMany(hs, ks, 0, func(int, engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: "value"}, engine.ActionSet, nil
	}, true); err != nil {
		t.Fatalf("writing the batch: %v", err)
	}

	if got := merges(t, e) - before; got != 1 {
		t.Errorf("%d merges after a batch of %d keys against a limit of %d, want 1", got, keys, limit)
	}
	if n := overlayEntries(t, e); n != 0 {
		t.Errorf("%d entries left in the overlay after the batch: the batch path never tests the threshold, so the overlay grows without bound",
			n)
	}
	for _, k := range ks {
		if r, ok := e.Get(e.Hash(k), k, 0); !ok || r.Val != "value" {
			t.Errorf("the merge the batch triggered lost %q: %q found=%v", k, r.Val, ok)
		}
	}
}
