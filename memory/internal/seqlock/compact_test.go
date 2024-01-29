package seqlock

import (
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// setExpiringForTest writes a key that expires at exp, which is the shape a
// store used as a cache writes and the shape the tombstone bound below is
// about.
func setExpiringForTest(t *testing.T, tbl *Table, key, value string, exp int64) {
	t.Helper()
	_, err := tbl.Update(tbl.Hash(key), key, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value, Exp: exp}, engine.ActionSet, nil
	})
	if err != nil {
		t.Fatalf("writing %q: %v", key, err)
	}
}

// deleteForTest removes a key the way the front end would.
func deleteForTest(t *testing.T, tbl *Table, key string) {
	t.Helper()
	_, err := tbl.Update(tbl.Hash(key), key, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{}, engine.ActionDelete, nil
	})
	if err != nil {
		t.Fatalf("deleting %q: %v", key, err)
	}
}

// A shard that fills, expires and then stops taking new keys is the case the
// design got wrong: a rebuild is the only thing that drops a tombstone, growth
// was the only thing that rebuilt, and growth happens only when a write needs a
// slot the shard does not already have. Such a shard reported a length of zero
// while holding every key string it had ever been given, for the life of the
// process, and the package documentation described that as bounded by a rebuild
// interval that did not exist.
//
// This is the sequence from the report, in miniature, and it asserts what the
// documentation now promises: the sweep itself reaches the rebuild.
func TestASweptShardGivesItsDeadKeysBack(t *testing.T) {
	const keys = 2000
	tbl := New(Config{Shards: 1})
	s := &tbl.shards[0]

	count := keys
	for i := 0; i < count; i++ {

		setExpiringForTest(t, tbl, "k"+strconv.Itoa(i), "v", 1000)

	}

	grown := len(s.tab.Load().slots)
	if grown <= minSlots {
		t.Fatalf("the shard array is %d slots after %d writes, so this test grew nothing", grown, keys)
	}

	// Every entry is now expired, and no further write ever arrives.
	if n, _ := tbl.SweepShard(0, 2000, keys, nil); n != keys {
		t.Fatalf("the sweep reclaimed %d entries, want all %d", n, keys)
	}

	if got := s.live.Load(); got != 0 {
		t.Errorf("the shard reports %d live entries after everything expired", got)
	}
	if got := s.tombs.Load(); got != 0 {
		t.Errorf("%d tombstones survived the sweep that emptied the shard, and each one holds its key string "+
			"resident until a rebuild that nothing will ever ask for", got)
	}
	if got := len(s.tab.Load().slots); got != minSlots {
		t.Errorf("the empty shard still holds an array of %d slots, want the smallest array of %d: "+
			"%d bytes of index for nothing", got, minSlots, got*slotBytes)
	}
}

// The other half of the same rule, reached by deletion rather than by expiry.
// Deletion is what the documentation used to describe, and it could not reach a
// rebuild either: a caller that fills a shard and then deletes everything in it
// held the whole slot array and every key string in it while the table reported
// itself empty.
//
// What is left at the end is the floor rather than nothing, because a shard
// emptied one deletion at a time passes below [minTombs] before its last few
// entries are gone, and rebuilding for fewer dead slots than that would cost a
// nearly empty shard a new array every second deletion. The assertions are
// therefore the floor itself: a handful of slots and fewer dead keys than the
// floor, whatever the shard held before.
func TestDeletingEveryKeyGivesTheSlotArrayBack(t *testing.T) {
	const keys = 2000
	tbl := New(Config{Shards: 1})
	s := &tbl.shards[0]

	count2 := keys
	for i := 0; i < count2; i++ {

		setForTest(t, tbl, "k"+strconv.Itoa(i), "v")

	}

	if grown := len(s.tab.Load().slots); grown <= minSlots {
		t.Fatalf("the shard array is %d slots after %d writes, so this test grew nothing", grown, keys)
	}

	count3 := keys
	for i := 0; i < count3; i++ {

		deleteForTest(t, tbl, "k"+strconv.Itoa(i))

	}

	if tbl.Len() != 0 || tbl.Bytes() != 0 {
		t.Fatalf("the table reports Len=%d Bytes=%d after every key was deleted", tbl.Len(), tbl.Bytes())
	}
	if got := s.tombs.Load(); got >= minTombs {
		t.Errorf("%d tombstones survived the deletion of every key in the shard, want fewer than the %d "+
			"a rebuild waits for: the rest hold their key strings resident for good", got, minTombs)
	}
	if got := len(s.tab.Load().slots); got > 2*minSlots {
		t.Errorf("the emptied shard still holds an array of %d slots, want no more than %d: %d bytes of "+
			"index for at most a handful of dead keys", got, 2*minSlots, got*slotBytes)
	}
}

// The bound the documentation states, checked after every operation rather than
// at the end, because a bound that only holds when the churn stops is not a
// bound. A shard holds at most as many dead slots as live entries, or [minTombs]
// of them, whichever is the larger. Checking only the end state would pass a
// rule that let the dead pile up during the churn and cleared them afterwards.
func TestDeadSlotsNeverOutnumberLiveOnes(t *testing.T) {
	const keys = 1500
	tbl := New(Config{Shards: 1})
	s := &tbl.shards[0]

	check := func(what string, i int) {
		t.Helper()
		tombs, live := s.tombs.Load(), s.live.Load()
		if tombs < minTombs {
			return
		}
		if tombs >= live {
			t.Fatalf("after %s %d the shard holds %d dead slots against %d live entries, "+
				"which is past the bound the package documents", what, i, tombs, live)
		}
	}

	count4 := keys
	for i := 0; i < count4; i++ {

		setForTest(t, tbl, "k"+strconv.Itoa(i), "v")
		check("writing key", i)

	}

	// Deleted from the end backwards, so that the deletions are not walking the
	// probe runs in the order the insertions built them.
	for i := keys - 1; i >= 0; i-- {
		deleteForTest(t, tbl, "k"+strconv.Itoa(i))
		check("deleting key", i)
	}

	count5 :=
		// A second round over the same shard, which now starts from the smallest
		// array again, so the rule is exercised on a shard that has already been
		// compacted rather than only on a fresh one.
		keys
	for i := 0; i < count5; i++ {

		setForTest(t, tbl, "k"+strconv.Itoa(i), "v")
		check("rewriting key", i)

	}

	count6 := keys
	for i := 0; i < count6; i++ {

		deleteForTest(t, tbl, "k"+strconv.Itoa(i))
		check("redeleting key", i)

	}

}

// A rebuild copies every live entry into a new array and rehashes nothing, so
// it is the operation most able to lose a key. Reaching it from deletion makes
// it happen far more often than it used to, and on shards that are shrinking
// rather than growing, which is a state the growth path never rebuilt in.
//
// This holds the survivors to their values across those rebuilds. Without the
// assertion that a rebuild happened at all, a compaction that never triggered
// would pass it.
func TestACompactionKeepsEveryLiveEntry(t *testing.T) {
	const keys = 2000
	tbl := New(Config{Shards: 1})
	s := &tbl.shards[0]

	count7 := keys
	for i := 0; i < count7; i++ {

		setForTest(t, tbl, "k"+strconv.Itoa(i), "v"+strconv.Itoa(i))

	}

	grown := s.resizes.Load()

	// Half the keys go, which cannot grow anything, so every rebuild counted
	// after this point is one a deletion asked for.
	for i := 0; i < keys; i += 2 {
		deleteForTest(t, tbl, "k"+strconv.Itoa(i))
	}
	if s.resizes.Load() == grown {
		t.Fatal("deleting half the shard rebuilt it not once, so this test proves nothing about compaction")
	}

	for i := 1; i < keys; i += 2 {
		k := "k" + strconv.Itoa(i)
		r, ok := tbl.Get(tbl.Hash(k), k, 0)
		if !ok || r.Val != "v"+strconv.Itoa(i) {
			t.Fatalf("%q reads back as %q found=%v after the deletions rebuilt the shard", k, r.Val, ok)
		}
	}
	for i := 0; i < keys; i += 2 {
		k := "k" + strconv.Itoa(i)
		if _, ok := tbl.Get(tbl.Hash(k), k, 0); ok {
			t.Fatalf("%q was deleted and reads back as present after a rebuild", k)
		}
	}
	if got := tbl.Len(); got != keys/2 {
		t.Errorf("the table holds %d entries, want the %d that were not deleted", got, keys/2)
	}
}

// heapHeld returns the bytes the heap is holding, which is the number the
// defect was about: the tombstone count and the index size are proxies for the
// key strings, and this measures the strings themselves. The collector is run
// twice because the first pass can leave objects that only the second one
// finds unreachable.
func heapHeld() uint64 {
	runtime.GC()
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return ms.HeapAlloc
}

// The measurement from the report. A shard whose entries have all expired and
// been swept reported a length of zero and a byte total of zero while holding
// nineteen twentieths of everything it had ever grown by, because the key
// strings were still pinned by tombstones no rebuild would ever reach.
//
// The thresholds are wide on purpose: the fixed table gives back nearly
// everything and the broken one gives back almost nothing, so a wide margin
// still separates them and leaves no room for the collector's own variation to
// decide the result.
func TestAnEmptiedShardStopsHoldingItsKeyStrings(t *testing.T) {
	const (
		keys     = 20000
		keyBytes = 200
	)
	tbl := New(Config{Shards: 1})

	base := heapHeld()

	count8 := keys
	for i := 0;
	// Each key is its own heap object, and long enough that the strings
	// dominate the reading rather than the slot array does.
	i < count8; i++ {

		k := strconv.Itoa(i) + strings.Repeat("k", keyBytes)
		setExpiringForTest(t, tbl, k, "v", 1000)

	}

	grown := heapHeld() - base
	if grown < keys*keyBytes/2 {
		t.Fatalf("the table grew the heap by %d bytes for %d keys of %d bytes, so this measurement is not "+
			"seeing the key strings at all", grown, keys, keyBytes)
	}

	if n, _ := tbl.SweepShard(0, 2000, keys, nil); n != keys {
		t.Fatalf("the sweep reclaimed %d entries, want all %d", n, keys)
	}
	if tbl.Len() != 0 || tbl.Bytes() != 0 {
		t.Fatalf("the table reports Len=%d Bytes=%d after everything expired", tbl.Len(), tbl.Bytes())
	}

	held := heapHeld() - base
	// Kept alive across the reading, or the collector is free to free the whole
	// table and report an honest number for a dishonest reason.
	runtime.KeepAlive(tbl)
	if held > grown/3 {
		t.Errorf("the table still holds %d of the %d bytes it grew by (%d%%) while reporting itself empty",
			held, grown, 100*held/grown)
	}
}

// The third of the three places a deletion can reach a rebuild, and the one the
// suite did not hold. Removing the rebuild from the end of an atomic batch left
// every test in this package passing while the original defect was reproduced
// in full on the batch path: a shard emptied by AtomicDeleteMany kept every
// tombstone, and with it every key string, until some later write happened to
// need a slot the shard did not have. Removing either of the other two call
// sites fails a test, so the gap was the batch path and only the batch path.
//
// The assertions are the ones TestDeletingEveryKeyGivesTheSlotArrayBack makes
// for the same deletions one at a time, except that a batch takes its entries
// together, so a shard emptied in one goes all the way down rather than
// stopping at the floor of [minTombs].
func TestABatchDeletionGivesTheSlotArrayBack(t *testing.T) {
	const keys = 2000
	tbl := New(Config{Shards: 1})
	s := &tbl.shards[0]

	ks := make([]string, keys)

	count9 := keys
	for i := 0; i < count9; i++ {

		ks[i] = "k" + strconv.Itoa(i)
		setForTest(t, tbl, ks[i], "v")

	}

	if grown := len(s.tab.Load().slots); grown <= minSlots {
		t.Fatalf("the shard array is %d slots after %d writes, so this test grew nothing", grown, keys)
	}

	batchDeleteForTest(t, tbl, ks)

	if tbl.Len() != 0 || tbl.Bytes() != 0 {
		t.Fatalf("the table reports Len=%d Bytes=%d after a batch deleted every key", tbl.Len(), tbl.Bytes())
	}
	if got := s.tombs.Load(); got != 0 {
		t.Errorf("%d tombstones survived the batch that emptied the shard, and each one holds its key string "+
			"resident until a rebuild that nothing will ever ask for", got)
	}
	if got := len(s.tab.Load().slots); got != minSlots {
		t.Errorf("the empty shard still holds an array of %d slots, want the smallest array of %d: "+
			"%d bytes of index for nothing", got, minSlots, got*slotBytes)
	}
}

// The rebuild a batch reaches copies every live entry into a new array and
// rehashes nothing, exactly as the one a single deletion reaches does, so it is
// held to the same thing: the survivors survive it. A batch deletes many keys
// at once, so it reaches that rebuild with far more dead slots in hand than a
// single deletion ever does.
func TestACompactionInsideABatchKeepsEveryLiveEntry(t *testing.T) {
	const keys = 2000
	tbl := New(Config{Shards: 1})
	s := &tbl.shards[0]

	count10 := keys
	for i := 0; i < count10; i++ {

		setForTest(t, tbl, "k"+strconv.Itoa(i), "v"+strconv.Itoa(i))

	}

	grown := s.resizes.Load()

	// Half the keys go, in one batch, which cannot grow anything, so a rebuild
	// after this point is one the batch's deletions asked for.
	doomed := make([]string, 0, keys/2)
	for i := 0; i < keys; i += 2 {
		doomed = append(doomed, "k"+strconv.Itoa(i))
	}
	batchDeleteForTest(t, tbl, doomed)
	if s.resizes.Load() == grown {
		t.Fatal("deleting half the shard in one batch rebuilt it not once, so the batch path never gives a " +
			"dead key back and this test proves nothing")
	}

	for i := 1; i < keys; i += 2 {
		k := "k" + strconv.Itoa(i)
		r, ok := tbl.Get(tbl.Hash(k), k, 0)
		if !ok || r.Val != "v"+strconv.Itoa(i) {
			t.Fatalf("%q reads back as %q found=%v after a batch deletion rebuilt the shard", k, r.Val, ok)
		}
	}
	for i := 0; i < keys; i += 2 {
		k := "k" + strconv.Itoa(i)
		if _, ok := tbl.Get(tbl.Hash(k), k, 0); ok {
			t.Fatalf("%q was deleted by the batch and reads back as present after a rebuild", k)
		}
	}
	if got := tbl.Len(); got != keys/2 {
		t.Errorf("the table holds %d entries, want the %d the batch did not delete", got, keys/2)
	}
}
