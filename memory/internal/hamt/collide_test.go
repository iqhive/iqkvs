package hamt

import (
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// chosenHasher hashes each key to the hash a test chose for it, which is how a
// test reaches the parts of a trie that only colliding hashes build. A key the
// test did not choose a hash for hashes to zero, which none of the tests here
// write.
type chosenHasher map[string]uint64

func (c chosenHasher) String(s string) uint64 { return c[s] }
func (c chosenHasher) Bytes(b []byte) uint64  { return c[string(b)] }

func write(t *testing.T, tbl *Table, key, val string, exp int64) {
	t.Helper()
	if _, err := tbl.Update(tbl.Hash(key), key, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: val, Exp: exp}, engine.ActionSet, nil
	}); err != nil {
		t.Fatalf("writing entry: %v", err)
	}
}

func remove(t *testing.T, tbl *Table, key string) {
	t.Helper()
	res, err := tbl.Update(tbl.Hash(key), key, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{}, engine.ActionDelete, nil
	})
	if err != nil || !res.PrevPresent {
		t.Fatalf("deleting an entry the table holds: present=%v, %v", res.PrevPresent, err)
	}
}

func value(tbl *Table, key string) (string, bool) {
	r, ok := tbl.Get(tbl.Hash(key), key, 0)
	return r.Val, ok
}

// Keys whose whole sixty-four bit hashes are equal share one node below the
// last level the hash can index, and are told apart there by the key. An
// overwrite of one replaces that one, a new key joins them, and a deletion
// removes exactly the key it names, down to the last of them.
func TestKeysWhoseWholeHashesCollideAreKeptApart(t *testing.T) {
	const h = 0x0123456789abcdef
	tbl := New(Config{Hasher: chosenHasher{"a": h, "b": h, "c": h}})

	write(t, tbl, "a", "1", 0)
	write(t, tbl, "b", "2", 0)
	write(t, tbl, "a", "3", 0)
	if v, ok := value(tbl, "a"); !ok || v != "3" {
		t.Error("an overwrite of one of two colliding keys did not read back")
	}
	if v, ok := value(tbl, "b"); !ok || v != "2" {
		t.Error("an overwrite of one colliding key changed the other")
	}
	if n := tbl.Len(); n != 2 {
		t.Errorf("two colliding keys, one overwritten, are counted as %d entries", n)
	}

	write(t, tbl, "c", "4", 0)
	remove(t, tbl, "b")
	for key, want := range map[string]string{"a": "3", "c": "4"} {
		if v, ok := value(tbl, key); !ok || v != want {
			t.Error("deleting one of three colliding keys disturbed another")
		}
	}
	if _, ok := value(tbl, "b"); ok {
		t.Error("a deleted colliding key is still there")
	}

	remove(t, tbl, "a")
	if v, ok := value(tbl, "c"); !ok || v != "4" {
		t.Error("the last of three colliding keys did not survive the deletion of the others")
	}
	walked := 0
	tbl.Range(0, func(string, engine.Record) bool { walked++; return true })
	if n := tbl.Len(); n != 1 || walked != 1 {
		t.Errorf("one key is left and the table counts %d and walks %d", n, walked)
	}
}

// A deletion leaves the trie in the shape an insertion of what is left would
// have built, which is the promise dissoc's documentation makes: two keys whose
// hashes agree for two levels are stored at the bottom of a chain of nodes,
// and deleting one of them lifts the other back to the root rather than
// leaving it at the bottom of a chain nothing else is on.
func TestADeletionAtTheBottomOfAChainCollapsesTheChain(t *testing.T) {
	// Equal in the first two five-bit levels and different in the third.
	const shared = 1 | 1<<stride
	hashes := chosenHasher{"x": shared | 2<<(2*stride), "y": shared | 3<<(2*stride)}

	tbl := New(Config{Hasher: hashes})
	write(t, tbl, "x", "kept", 0)
	write(t, tbl, "y", "deleted", 0)
	if root := tbl.published.Load().root; len(root.children) != 1 || root.children[0].sub == nil {
		t.Fatal("two keys agreeing for two levels were not stored below the root, so there is no chain to collapse")
	}

	remove(t, tbl, "y")
	if v, ok := value(tbl, "x"); !ok || v != "kept" {
		t.Fatal("the key left behind by the deletion does not read back")
	}
	root := tbl.published.Load().root
	if len(root.children) != 1 || root.children[0].leaf == nil || root.children[0].leaf.key != "x" {
		t.Error("after the deletion the remaining key is not a leaf of the root, which is where an insertion of it alone puts it")
	}

	alone := New(Config{Hasher: hashes})
	write(t, alone, "x", "kept", 0)
	if want := alone.published.Load().root; root.bitmap != want.bitmap {
		t.Errorf("the collapsed root's bitmap is %#x and an insertion of the one key builds %#x", root.bitmap, want.bitmap)
	}
}

// There is one partition, so a sweep of any other names nothing: it reclaims
// nothing, reports nothing pending, and leaves what partition zero holds for a
// sweep of partition zero.
func TestASweepOfAPartitionThatDoesNotExistTakesNothing(t *testing.T) {
	tbl := New(Config{})
	write(t, tbl, "due", "v", 1000)

	if n, next := tbl.SweepShard(1, 2000, 100, nil); n != 0 || next != 0 {
		t.Errorf("a sweep of partition 1 of a table with one reclaimed %d and reported %d pending", n, next)
	}
	if tbl.Len() != 1 {
		t.Error("a sweep of a partition that does not exist removed an entry")
	}
	if n, _ := tbl.SweepShard(0, 2000, 100, nil); n != 1 {
		t.Errorf("a sweep of partition 0 reclaimed %d of the one entry due", n)
	}
}

// A snapshot is one instant of the tree and not of the clock: an entry it holds
// whose deadline passes after it was taken is absent to a later walk of it, as
// it is to a later read of the table.
func TestASnapshotWalkLeavesOutWhatHasExpiredSinceItWasTaken(t *testing.T) {
	tbl := New(Config{})
	write(t, tbl, "due", "v", 1000)
	write(t, tbl, "permanent", "v", 0)

	view := tbl.Snapshot()
	defer view.Release()

	walk := func(now int64) (keys []string) {
		view.Range(now, func(k string, _ engine.Record) bool {
			keys = append(keys, k)
			return true
		})
		return keys
	}
	if n := len(walk(999)); n != 2 {
		t.Errorf("before the deadline a walk of the snapshot visited %d of its 2 entries", n)
	}
	after := walk(1000)
	if len(after) != 1 || after[0] != "permanent" {
		t.Errorf("at the deadline a walk of the snapshot visited %d entries, want only the one with no deadline", len(after))
	}
	if _, ok := view.Get(tbl.Hash("due"), "due", 1000); ok {
		t.Error("the snapshot read an entry at its deadline as present")
	}
}
