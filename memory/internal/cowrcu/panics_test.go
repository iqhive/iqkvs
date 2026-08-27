package cowrcu_test

import (
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/cowrcu"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

func write(t *testing.T, tbl *cowrcu.Table, key string, exp int64) {
	t.Helper()
	if _, err := tbl.Update(tbl.Hash(key), key, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: "v", Exp: exp}, engine.ActionSet, nil
	}); err != nil {
		t.Fatalf("writing an entry: %v", err)
	}
}

// panicking runs fn and reports whether it panicked.
func panicking(fn func()) (panicked bool) {
	defer func() { panicked = recover() != nil }()
	fn()
	return false
}

// A reclamation whose callback panics still gives back the publication slot
// it reserved. The callback is the front end's notification, which is
// somebody else's code. A slot a pass kept would never be published or
// retired, so no writer could reserve it again and the ring would allocate a
// generation to replace it: a copy of the shard lost for every panic. So the
// table is held to the floor [cowrcu.Table.GenerationsAllocated] documents,
// three generations per shard, after panics on both reclamation paths and the
// writes that follow them.
func TestAReclamationWhoseCallbackPanicsGivesItsSlotBack(t *testing.T) {
	tbl := cowrcu.New(cowrcu.Config{Shards: 1})
	boom := func(string, engine.Record) { panic("the subscriber's code failed") }

	for round := range 4 {
		write(t, tbl, "sweep", 1000)
		write(t, tbl, "named", 1000)
		if !panicking(func() { tbl.SweepShard(0, 2000, 1, boom) }) {
			t.Fatalf("round %d: the sweep's callback did not run", round)
		}
		if !panicking(func() { tbl.ExpireKeys(0, 2000, []string{"named"}, boom) }) {
			t.Fatalf("round %d: the named reclamation's callback did not run", round)
		}
	}
	write(t, tbl, "after", 0)
	if _, ok := tbl.Get(tbl.Hash("after"), "after", 0); !ok {
		t.Error("the write after the panics did not land")
	}
	if n := tbl.GenerationsAllocated(); n != 3 {
		t.Errorf("a one-shard table has allocated %d generations after eight panicking reclamations, "+
			"want the three it starts with: a slot a panic kept was replaced rather than reused", n)
	}
}

// A snapshot is one instant of the table and not of the clock: an entry whose
// deadline passes after it was taken is absent to a later walk of it. Once it
// is released it holds nothing.
func TestASnapshotWalkLeavesOutWhatHasExpiredSinceItWasTaken(t *testing.T) {
	tbl := cowrcu.New(cowrcu.Config{Shards: 2})
	write(t, tbl, "due", 1000)
	write(t, tbl, "permanent", 0)

	view := tbl.Snapshot()
	walk := func(now int64) (n int, permanent bool) {
		view.Range(now, func(k string, _ engine.Record) bool {
			n++
			permanent = permanent || k == "permanent"
			return true
		})
		return n, permanent
	}
	if n, _ := walk(999); n != 2 {
		t.Errorf("before the deadline a walk of the snapshot visited %d of its 2 entries", n)
	}
	if n, permanent := walk(1000); n != 1 || !permanent {
		t.Errorf("at the deadline a walk of the snapshot visited %d entries, want only the one with no deadline", n)
	}

	view.Release()
	if _, ok := view.Get(tbl.Hash("permanent"), "permanent", 0); ok {
		t.Error("a released snapshot still reads an entry")
	}
}

// An atomic batch in which one position decides to change nothing applies the
// others and leaves that one as it was.
func TestAnAtomicBatchSkipsAPositionThatChangesNothing(t *testing.T) {
	tbl := cowrcu.New(cowrcu.Config{Shards: 2})
	write(t, tbl, "left alone", 0)

	keys := []string{"written", "left alone", "also written"}
	hs := make([]uint64, len(keys))
	for i, k := range keys {
		hs[i] = tbl.Hash(k)
	}
	res, err := tbl.UpdateMany(hs, keys, 0, func(i int, _ engine.Record, _, _ bool) (engine.Record, engine.Action, error) {
		if i == 1 {
			return engine.Record{Val: "changed"}, engine.ActionNone, nil
		}
		return engine.Record{Val: "batched"}, engine.ActionSet, nil
	}, true)
	if err != nil {
		t.Fatal(err)
	}
	if res[1].Action != engine.ActionNone {
		t.Errorf("the declining position reported action %v", res[1].Action)
	}
	for i, k := range keys {
		r, ok := tbl.Get(hs[i], k, 0)
		want := "batched"
		if i == 1 {
			want = "v"
		}
		if !ok || r.Val != want {
			t.Errorf("position %d of the batch reads back found=%v and its expected value=%v", i, ok, r.Val == want)
		}
	}
}

// A table built with no shard count gets the default one.
func TestAShardCountOfZeroTakesTheDefault(t *testing.T) {
	if n := cowrcu.New(cowrcu.Config{}).Shards(); n != 64 {
		t.Errorf("a table built with no shard count has %d shards, want the default 64", n)
	}
}
