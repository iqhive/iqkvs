package freeze_test

import (
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/freeze"
)

// The overlay-before-frozen ordering appears three times in this package:
// once in Table.Get, once in Table.Range, and once in lookup, which is what the
// write path and the snapshot use. Only the first had a test, so reversing
// lookup left the whole suite green except for one fuzz seed that caught it in
// one run of twelve, by the luck of where a randomly seeded hash put a key.
// The tests here assert the other two, and the tombstone and shadow skips that
// go with them, on a table nobody else is touching, so each of them fails on
// the reversal every time rather than sometimes.

// An update reads through lookup, so reversing that ordering makes every
// read-modify-write the front end offers, which is every compare-and-swap,
// increment, create and conditional replace, evaluate its condition against the
// value the last merge froze and write the result back as though it were
// current. That is the one place in this table where a stale read becomes a
// corrupted write rather than a stale answer, and Table.Get's own copy of the
// ordering means the existing shadowing test says nothing about it.
func TestAnUpdateReadsTheOverlayRatherThanTheFrozenTable(t *testing.T) {
	e := freeze.New(freeze.Config{Shards: 1, OverlayLimit: 4})

	set(t, e, "k", "frozen")
	mergeShard(t, e, "filler")
	set(t, e, "k", "overlaid")

	var (
		seen  string
		found bool
	)
	res, err := e.Update(e.Hash("k"), "k", 0, func(cur engine.Record, ok, _ bool) (engine.Record, engine.Action, error) {
		seen, found = cur.Val, ok
		return engine.Record{Val: cur.Val + "!"}, engine.ActionSet, nil
	})
	if err != nil {
		t.Fatalf("updating: %v", err)
	}
	if !found || seen != "overlaid" {
		t.Errorf("the update was given %q found=%v to decide on, want the overlay's %q", seen, found, "overlaid")
	}
	if res.Next.Val != "overlaid!" {
		t.Errorf("the update wrote %q, so it computed its result from a superseded value", res.Next.Val)
	}

	// snapshot.Get is the same function again, and the existing snapshot test
	// takes its view before anything shadows anything.
	view := e.Snapshot()
	defer view.Release()
	if r, ok := view.Get(e.Hash("k"), "k", 0); !ok || r.Val != "overlaid!" {
		t.Errorf("the snapshot returned %q found=%v, want the overlay's %q", r.Val, ok, "overlaid!")
	}
}

// A key that both generations hold must be yielded once by a snapshot walk, and
// with the overlay's value. The frozen pass skips what the overlay pass has
// already yielded, and without that skip a snapshot reports the superseded
// record beside the current one, which is a view of a store that never existed.
// The existing snapshot test walks a view in which no key is in both
// generations, so it cannot see this.
func TestASnapshotYieldsAShadowedKeyOnlyOnce(t *testing.T) {
	e := freeze.New(freeze.Config{Shards: 1, OverlayLimit: 4})

	set(t, e, "k", "frozen")
	mergeShard(t, e, "filler")
	set(t, e, "k", "overlaid")

	view := e.Snapshot()
	defer view.Release()

	var (
		yielded []string
		ranged  int64
	)
	view.Range(0, func(key string, r engine.Record) bool {
		ranged++
		if key == "k" {
			yielded = append(yielded, r.Val)
		}
		return true
	})

	if len(yielded) != 1 || yielded[0] != "overlaid" {
		t.Errorf("the snapshot yielded %q for a key both generations hold, want [%q] once", yielded, "overlaid")
	}
	if ranged != view.Len() {
		t.Errorf("the snapshot yielded %d entries and counts %d", ranged, view.Len())
	}
}

// A tombstone must be invisible to a snapshot and must not be counted by it.
// The snapshot's own Len subtracts the tombstones that stand over a frozen
// entry, because that entry is still in the frozen table's length, and its
// Range skips them; nothing tested either, because the existing snapshot test
// takes its view before the delete and so holds no tombstone at all.
func TestASnapshotHidesATombstoneAndDoesNotCountIt(t *testing.T) {
	e := freeze.New(freeze.Config{Shards: 1, OverlayLimit: 8})

	set(t, e, "gone", "value")
	set(t, e, "kept", "value")
	// Both keys into the frozen table, so that deleting one has to tombstone it
	// rather than remove it.
	mergeShard(t, e, "filler")
	del(t, e, "gone")

	view := e.Snapshot()
	defer view.Release()

	if r, ok := view.Get(e.Hash("gone"), "gone", 0); ok {
		t.Errorf("the snapshot returned %q for a deleted key", r.Val)
	}

	var (
		sawGone bool
		ranged  int64
	)
	view.Range(0, func(k string, r engine.Record) bool {
		ranged++
		if k == "gone" {
			sawGone = true
			t.Errorf("the snapshot yielded the tombstoned key %q with value %q", k, r.Val)
		}
		return true
	})
	if !sawGone && ranged != view.Len() {
		t.Errorf("the snapshot yielded %d entries and counts %d: the tombstone is counted but not yielded", ranged, view.Len())
	}
	if view.Len() != e.Len() {
		t.Errorf("the snapshot counts %d entries and the table it was taken from counts %d", view.Len(), e.Len())
	}
}

// The same property for the table's own walk. A tombstone is an overlay entry
// carrying no record, so a Range that does not skip it yields the deleted key
// with an empty value, which is worse than yielding the value that was deleted:
// it is a key the store says it does not have.
func TestRangeHidesATombstone(t *testing.T) {
	e := freeze.New(freeze.Config{Shards: 1, OverlayLimit: 8})

	set(t, e, "gone", "value")
	set(t, e, "kept", "value")
	mergeShard(t, e, "filler")
	del(t, e, "gone")

	var (
		sawGone bool
		ranged  int64
	)
	e.Range(0, func(k string, r engine.Record) bool {
		ranged++
		if k == "gone" {
			sawGone = true
			t.Errorf("Range yielded the tombstoned key %q with value %q", k, r.Val)
		}
		return true
	})
	if !sawGone && ranged != e.Len() {
		t.Errorf("Range yielded %d entries and Len reports %d", ranged, e.Len())
	}
}
