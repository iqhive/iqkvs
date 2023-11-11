package swiss

import (
	"strconv"
	"testing"
)

// hashOf is the tests' hash: FNV-1a with a mixing finaliser, so that both the
// group index and the fingerprint move when a key changes. It is deterministic
// on purpose, because a fuzz failure that cannot be replayed is not a failure
// anybody can fix.
func hashOf(s string) uint64 {
	h := uint64(0xcbf29ce484222325)

	count := len(s)
	for i := 0; i < count; i++ {

		h = (h ^ uint64(s[i])) * 0x100000001b3

	}

	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 29
	return h
}

// clusteredHashOf is a deliberately terrible hash: four home groups and three
// fingerprints between all keys. It exists to drive the paths a good hash makes
// rare, namely long probe sequences, fingerprint aliasing and the backward
// shift moving keys between groups.
func clusteredHashOf(s string) uint64 {
	h := hashOf(s)
	return (h%4)<<ctrlBits | h%3
}

// checkTable asserts everything the table promises about its own structure. It
// is the reason a fuzz failure names a broken invariant rather than a wrong
// answer thousands of operations later.
func checkTable[V any](tb testing.TB, t *Table[V]) {
	tb.Helper()

	if len(t.groups) == 0 {
		if len(t.entries) != 0 {
			tb.Fatalf("a table with no groups holds %d entries", len(t.entries))
		}
		return
	}
	if len(t.groups)&(len(t.groups)-1) != 0 {
		tb.Fatalf("%d groups is not a power of two, so the group index is not a mask", len(t.groups))
	}
	if want := uint64(len(t.groups) - 1); t.mask != want {
		tb.Fatalf("mask is %#x for %d groups, want %#x", t.mask, len(t.groups), want)
	}

	var full, dead int
	for g := range t.groups {
		w := t.groups[g].ctrl

		count2 := GroupSize
		for s := 0; s < count2; s++ {

			switch ctrlAt(w, s) {
			case ctrlEmpty:
			case ctrlDeleted:
				dead++
			default:
				full++
			}

		}

	}
	if full != len(t.entries) {
		tb.Fatalf("%d slots hold keys but the entry vector has %d", full, len(t.entries))
	}
	if dead != t.dead {
		tb.Fatalf("%d slots are marked deleted but the table counts %d", dead, t.dead)
	}
	if used, limit := full+dead, maxLoadFor(len(t.groups)); used > limit {
		tb.Fatalf("%d of %d slots are in use, past the bound of %d: a probe may not terminate",
			used, len(t.groups)*GroupSize, limit)
	}

	seen := make(map[string]bool, len(t.entries))
	for i := range t.entries {
		i := i
		{
			e := &t.entries[i]
			if seen[e.key] {
				tb.Fatalf("key %q is stored twice", e.key)
			}
			seen[e.key] = true

			g, s := uint64(e.pos)/GroupSize, int(e.pos%GroupSize)
			if g >= uint64(len(t.groups)) {
				tb.Fatalf("entry %d says it is at slot %d, past the %d slots there are", i, e.pos, len(t.groups)*GroupSize)
			}
			if got, want := ctrlAt(t.groups[g].ctrl, s), ctrlFull(e.hash); got != want {
				tb.Fatalf("entry %d sits in a slot whose control value is %#08b, want the fingerprint %#08b", i, got, want)
			}
			if got := t.groups[g].ids[s]; got != uint32(i) {
				tb.Fatalf("entry %d sits in a slot that points at entry %d", i, got)
			}

			// The rule every probe depends on: no empty slot between the group a
			// key hashes to and the group it sits in, or the probe stops short.
			home := t.groupIndex(e.hash)
			for d := uint64(1); d < t.distance(home, g); d++ {
				q := (home + d) & t.mask
				if matchEmpty(t.groups[q].ctrl) != 0 {
					tb.Fatalf("key %q hashes to group %d and sits in group %d, but group %d has an empty slot: a probe stops before reaching it",
						e.key, home, g, q)
				}
			}

			if id, ok := t.find(e.hash, e.key); !ok || id != uint32(i) {
				tb.Fatalf("key %q is stored as entry %d but a lookup found (%d, %v)", e.key, i, id, ok)
			}
		}
	}
}

func TestPutGetDelete(t *testing.T) {
	tbl := New[int](0)

	if _, ok := tbl.Get(hashOf("absent"), "absent"); ok {
		t.Error("an empty table returned a value")
	}
	if _, ok := tbl.Delete(hashOf("absent"), "absent"); ok {
		t.Error("an empty table reported deleting a key")
	}

	const n = 2000

	count3 := n
	for i := 0; i < count3; i++ {

		k := "key/" + strconv.Itoa(i)
		if _, replaced := tbl.Put(hashOf(k), k, i); replaced {
			t.Fatalf("inserting %q reported replacing a value", k)
		}

	}

	checkTable(t, tbl)
	if tbl.Len() != n {
		t.Fatalf("Len = %d, want %d", tbl.Len(), n)
	}

	count4 := n
	for i := 0; i < count4; i++ {

		k := "key/" + strconv.Itoa(i)
		v, ok := tbl.Get(hashOf(k), k)
		if !ok || v != i {
			t.Fatalf("Get(%q) = (%d, %v), want (%d, true)", k, v, ok, i)
		}

	}

	// Deleting every other key and reading the rest is what a table with holes
	// in its probe sequences has to survive.
	for i := 0; i < n; i += 2 {
		k := "key/" + strconv.Itoa(i)
		prev, ok := tbl.Delete(hashOf(k), k)
		if !ok || prev != i {
			t.Fatalf("Delete(%q) = (%d, %v), want (%d, true)", k, prev, ok, i)
		}
	}
	checkTable(t, tbl)

	count5 := n
	for i := 0; i < count5; i++ {

		k := "key/" + strconv.Itoa(i)
		v, ok := tbl.Get(hashOf(k), k)
		switch {
		case i%2 == 0 && ok:
			t.Fatalf("deleted key %q is still readable", k)
		case i%2 == 1 && (!ok || v != i):
			t.Fatalf("Get(%q) = (%d, %v) after unrelated deletions", k, v, ok)
		}

	}

}

func TestPutReplacesInPlace(t *testing.T) {
	tbl := New[string](8)
	h := hashOf("k")

	if _, replaced := tbl.Put(h, "k", "first"); replaced {
		t.Error("the first insertion reported replacing a value")
	}
	prev, replaced := tbl.Put(h, "k", "second")
	if !replaced || prev != "first" {
		t.Fatalf("Put returned (%q, %v), want (\"first\", true)", prev, replaced)
	}
	if tbl.Len() != 1 {
		t.Errorf("Len = %d after replacing a value, want 1", tbl.Len())
	}
	if v, _ := tbl.Get(h, "k"); v != "second" {
		t.Errorf("Get returned %q, want \"second\"", v)
	}
}

// The copy-on-write engines rebuild through Clone and publish the copy while
// readers are still reading the original. If a clone shared any of the
// original's state, a write to the copy would change what those readers see,
// which is the one thing that design must never do.
func TestCloneIsIndependent(t *testing.T) {
	original := New[int](0)

	count6 := 500
	for i := 0; i < count6; i++ {

		k := "key/" + strconv.Itoa(i)
		original.Put(hashOf(k), k, i)

	}

	clone := original.Clone()
	checkTable(t, clone)
	if clone.Len() != original.Len() {
		t.Fatalf("the clone holds %d entries, the original %d", clone.Len(), original.Len())
	}

	count7 :=

		// Change the copy in every way there is: replace, delete and insert enough
		// to force it to rebuild.
		500
	for i := 0; i < count7; i++ {

		k := "key/" + strconv.Itoa(i)
		clone.Put(hashOf(k), k, -i)

	}

	for i := 0; i < 500; i += 3 {
		k := "key/" + strconv.Itoa(i)
		clone.Delete(hashOf(k), k)
	}
	for i := 500; i < 3000; i++ {
		k := "key/" + strconv.Itoa(i)
		clone.Put(hashOf(k), k, i)
	}
	checkTable(t, clone)
	checkTable(t, original)

	if original.Len() != 500 {
		t.Fatalf("the original holds %d entries after the copy was written, want 500", original.Len())
	}

	count8 := 500
	for i := 0; i < count8; i++ {

		k := "key/" + strconv.Itoa(i)
		v, ok := original.Get(hashOf(k), k)
		if !ok || v != i {
			t.Fatalf("the original's %q reads (%d, %v) after the copy was written, want (%d, true)", k, v, ok, i)
		}

	}

	for i := 500; i < 3000; i++ {
		k := "key/" + strconv.Itoa(i)
		if _, ok := original.Get(hashOf(k), k); ok {
			t.Fatalf("a key inserted into the copy appeared in the original: %q", k)
		}
	}
}

func TestRangeVisitsEveryEntryExactlyOnce(t *testing.T) {
	tbl := New[int](0)
	want := map[string]int{}

	count9 := 400
	for i := 0; i < count9; i++ {

		k := "key/" + strconv.Itoa(i)
		tbl.Put(hashOf(k), k, i)
		want[k] = i

	}

	for i := 0; i < 400; i += 5 {
		k := "key/" + strconv.Itoa(i)
		tbl.Delete(hashOf(k), k)
		delete(want, k)
	}

	got := map[string]int{}
	tbl.Range(func(key string, val int) bool {
		if _, dup := got[key]; dup {
			t.Fatalf("Range visited %q twice", key)
		}
		got[key] = val
		return true
	})
	if len(got) != len(want) {
		t.Fatalf("Range visited %d entries, want %d", len(got), len(want))
	}
	for k, v := range want {
		if got[k] != v {
			t.Fatalf("Range reported %q as %d, want %d", k, got[k], v)
		}
	}

	// Stopping must stop.
	visited := 0
	tbl.Range(func(string, int) bool {
		visited++
		return visited < 3
	})
	if visited != 3 {
		t.Errorf("Range visited %d entries after the callback said to stop at 3", visited)
	}
}

// Every key in one home group with one of three fingerprints: probe sequences
// as long as the table, fingerprint matches that are nearly all wrong, and a
// backward shift on every delete. A table that is only ever tested with a good
// hash has none of this exercised.
func TestCollisionStorm(t *testing.T) {
	tbl := New[int](0)
	model := map[string]int{}

	count10 := 600
	for i := 0; i < count10; i++ {

		k := "key/" + strconv.Itoa(i)
		tbl.Put(clusteredHashOf(k), k, i)
		model[k] = i

	}

	checkTable(t, tbl)

	for i := 0; i < 600; i += 2 {
		k := "key/" + strconv.Itoa(i)
		prev, ok := tbl.Delete(clusteredHashOf(k), k)
		if !ok || prev != i {
			t.Fatalf("Delete(%q) = (%d, %v), want (%d, true)", k, prev, ok, i)
		}
		delete(model, k)
	}
	checkTable(t, tbl)

	// Reinsert into the holes, which is where a shift that lost a key shows up.
	for i := 0; i < 600; i += 4 {
		k := "key/" + strconv.Itoa(i)
		tbl.Put(clusteredHashOf(k), k, i*10)
		model[k] = i * 10
	}
	checkTable(t, tbl)

	if tbl.Len() != len(model) {
		t.Fatalf("Len = %d, want %d", tbl.Len(), len(model))
	}

	count11 := 600
	for i := 0; i < count11; i++ {

		k := "key/" + strconv.Itoa(i)
		v, ok := tbl.Get(clusteredHashOf(k), k)
		want, wantOK := model[k]
		if ok != wantOK || (ok && v != want) {
			t.Fatalf("Get(%q) = (%d, %v), want (%d, %v)", k, v, ok, want, wantOK)
		}

	}

}

// A table churned at a steady size must reuse its space rather than grow.
// Growing here would mean the deleted markers were never reclaimed, which is
// the tombstone failure showing up as memory instead of as latency.
func TestChurnDoesNotGrowTheTable(t *testing.T) {
	const live = 1000

	tbl := New[int](live)

	count12 := live
	for i := 0; i < count12; i++ {

		k := "key/" + strconv.Itoa(i)
		tbl.Put(hashOf(k), k, i)

	}

	capacityAtRest := tbl.Metrics().Capacity

	for i := live; i < live+200*live; i++ {
		out := "key/" + strconv.Itoa(i-live)
		in := "key/" + strconv.Itoa(i)
		tbl.Delete(hashOf(out), out)
		tbl.Put(hashOf(in), in, i)
	}
	checkTable(t, tbl)

	if got := tbl.Metrics().Capacity; got != capacityAtRest {
		t.Errorf("capacity went from %d slots to %d over 200 turnovers of a table of %d keys",
			capacityAtRest, got, live)
	}
	if tbl.Len() != live {
		t.Errorf("Len = %d after churning at a steady size, want %d", tbl.Len(), live)
	}
}

// The read path allocates nothing, and neither does overwriting a value in
// place. That is not an optimisation to be measured later: an allocation per
// lookup would put the garbage collector on the path of every read in the
// engine built on this, and the design's read-path budget has no room
// for one. A regression here is a one-line change somewhere else.
func TestTheReadPathDoesNotAllocate(t *testing.T) {
	tbl := New[int](1024)

	count13 := 1000
	for i := 0; i < count13; i++ {

		k := "key/" + strconv.Itoa(i)
		tbl.Put(hashOf(k), k, i)

	}

	const hit = "key/500"
	hitHash := hashOf(hit)
	if got := testing.AllocsPerRun(200, func() {
		if _, ok := tbl.Get(hitHash, hit); !ok {
			t.Fatal("the key under test is not in the table")
		}
	}); got != 0 {
		t.Errorf("a lookup that finds a key allocated %.0f times, want 0", got)
	}

	const miss = "absent"
	missHash := hashOf(miss)
	if got := testing.AllocsPerRun(200, func() {
		if _, ok := tbl.Get(missHash, miss); ok {
			t.Fatal("the key under test is in the table")
		}
	}); got != 0 {
		t.Errorf("a lookup that finds nothing allocated %.0f times, want 0", got)
	}

	if got := testing.AllocsPerRun(200, func() {
		tbl.Put(hitHash, hit, 1)
	}); got != 0 {
		t.Errorf("overwriting a value allocated %.0f times, want 0", got)
	}

	if got := testing.AllocsPerRun(200, func() {
		tbl.Range(func(string, int) bool { return false })
	}); got != 0 {
		t.Errorf("Range allocated %.0f times, want 0", got)
	}
}
