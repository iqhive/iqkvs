package clht

import (
	"slices"
	"strconv"
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// setKey writes a value and fails the test if the table refuses.
func setKey(t *testing.T, tbl *Table, key, value string) {
	t.Helper()
	_, err := tbl.Update(tbl.Hash(key), key, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value}, engine.ActionSet, nil
	})
	if err != nil {
		t.Fatalf("writing %q: %v", key, err)
	}
}

// keyList returns n distinct keys.
func keyList(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = "key-" + strconv.Itoa(i)
	}
	return keys
}

// A half-migrated table is the state the whole protocol exists to survive, and
// it is a state a black-box test can only reach by luck. This one arranges it:
// a successor is published, exactly one bucket is moved, and the current
// generation is deliberately left behind. Every operation must then behave as if
// nothing had happened, because a caller cannot see generations.
//
// This is the case that catches a redirect that was written for the write path
// and forgotten on the read path, which is the most likely way this design goes
// wrong: reads would keep working for every key except the few that had already
// been migrated, and only under load.
func TestEveryOperationCrossesAHalfMigratedTable(t *testing.T) {
	// Presized so that the setup writes do not grow the table on their own, and
	// the only move in this test is the one it makes by hand.
	tbl := New(Config{Shards: 2, ExpectedEntries: 300})
	keys := keyList(200)
	for _, k := range keys {
		setKey(t, tbl, k, "before")
	}

	g := tbl.cur.Load()
	next := newGeneration(len(g.buckets)*2, false)
	g.next.Store(next)
	// Every bucket is claimed so that no helper finishes the move: the table is
	// pinned half migrated for the whole test, which is the state an ordinary
	// run passes through too quickly to check anything in.
	g.claimed.Store(int64(len(g.buckets)))
	target := int(tbl.Hash(keys[0]) & g.mask)
	tbl.migrateBucket(g, next, target)
	g.done.Store(1)

	if !g.buckets[target].moved() {
		t.Fatal("the bucket was not frozen, so this test is not testing anything")
	}
	if tbl.cur.Load() != g {
		t.Fatal("the successor was installed early, so the table is not half migrated")
	}
	moved := 0
	for _, k := range keys {
		if int(tbl.Hash(k)&g.mask) == target {
			moved++
		}
	}
	if moved == 0 {
		t.Fatal("the frozen bucket held no keys, so every assertion below would pass without the redirect")
	}
	t.Logf("%d of %d keys are on the far side of the marker", moved, len(keys))

	for _, k := range keys {
		r, ok := tbl.Get(tbl.Hash(k), k, 0)
		if !ok || r.Val != "before" {
			t.Fatalf("Get(%q) across a half-migrated table returned %q found=%v", k, r.Val, ok)
		}
	}

	var seen []string
	tbl.Range(0, func(k string, _ engine.Record) bool { seen = append(seen, k); return true })
	slices.Sort(seen)
	want := slices.Clone(keys)
	slices.Sort(want)
	if !slices.Equal(seen, want) {
		t.Fatalf("Range across a half-migrated table saw %d keys, want %d", len(seen), len(want))
	}

	// Writes must land where later reads will look for them, whichever side of
	// the marker the key is on.
	for _, k := range keys {
		setKey(t, tbl, k, "after")
	}
	for _, k := range keys {
		r, ok := tbl.Get(tbl.Hash(k), k, 0)
		if !ok || r.Val != "after" {
			t.Fatalf("after writing across a half-migrated table, Get(%q) returned %q found=%v", k, r.Val, ok)
		}
	}
	if got := tbl.Len(); got != int64(len(keys)) {
		t.Errorf("Len is %d after writing across a half-migrated table, want %d: a key was counted twice", got, len(keys))
	}

	// And the walk must report the values those writes produced, not the ones
	// frozen in the bucket they were written past. A walk that kept reading a
	// migrated bucket would find every key and every one of them stale, which is
	// the failure that looks like success until somebody checks a value.
	fresh := 0
	tbl.Range(0, func(k string, r engine.Record) bool {
		if r.Val != "after" {
			t.Fatalf("Range yielded %q as %q, want %q: the walk is reading a bucket that was frozen before that write", k, r.Val, "after")
		}
		fresh++
		return true
	})
	if fresh != len(keys) {
		t.Errorf("Range yielded %d entries across a half-migrated table, want %d", fresh, len(keys))
	}

	// And once the move finishes, nothing is left behind in the old array. The
	// claim counters are wound back so that every bucket is offered again; the
	// one already frozen is skipped rather than copied twice.
	g.claimed.Store(0)
	g.done.Store(0)
	for tbl.cur.Load() == g {
		tbl.migrateSome(g)
	}
	for _, k := range keys {
		if r, ok := tbl.Get(tbl.Hash(k), k, 0); !ok || r.Val != "after" {
			t.Fatalf("after the move completed, Get(%q) returned %q found=%v", k, r.Val, ok)
		}
	}
}

// An atomic batch must not be able to write into a bucket that has been frozen,
// because such a write would be discarded with the old array and the batch would
// report success for a key nobody can read.
func TestAnAtomicBatchRetriesRatherThanWritingIntoAFrozenBucket(t *testing.T) {
	// Sized for the keys, so that writing them starts no move of the table's
	// own. A table that grew while being filled has a successor already and
	// some of its buckets already frozen, and the arrangement below would then
	// publish a second successor over the first and freeze the rest into it:
	// the entries the table had already moved would be in the successor this
	// test threw away, and the batch would be graded on a table missing a third
	// of its keys. Whether that happened depended on where the keys fell, which
	// a randomly seeded hash decides, so it failed about one run in a hundred
	// and passed every time anybody looked into it.
	keys := keyList(64)
	tbl := New(Config{Shards: 1, ExpectedEntries: len(keys) * 4})
	for _, k := range keys {
		setKey(t, tbl, k, "before")
	}

	g := tbl.cur.Load()
	if g.next.Load() != nil {
		t.Fatal("the table is already moving, so this arrangement would discard its successor")
	}
	for i := range g.buckets {
		if g.buckets[i].moved() {
			t.Fatalf("bucket %d is already frozen, so the entries in it are in a successor "+
				"this test is about to replace", i)
		}
	}

	next := newGeneration(len(g.buckets)*2, false)
	g.next.Store(next)
	g.claimed.Store(int64(len(g.buckets)))
	for i := range g.buckets {
		tbl.migrateBucket(g, next, i)
	}
	// Every bucket is frozen but the successor has deliberately not been
	// installed, so the batch below starts in a generation that is entirely gone.
	if tbl.cur.Load() != g {
		t.Fatal("the successor was installed, so the batch would not have to retry")
	}

	hs := make([]uint64, len(keys))
	for i, k := range keys {
		hs[i] = tbl.Hash(k)
	}
	_, err := tbl.UpdateMany(hs, keys, 0, func(_ int, cur engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
		if !found || cur.Val != "before" {
			t.Errorf("the batch saw %q found=%v", cur.Val, found)
		}
		return engine.Record{Val: "after"}, engine.ActionSet, nil
	}, true)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range keys {
		if r, ok := tbl.Get(tbl.Hash(k), k, 0); !ok || r.Val != "after" {
			t.Fatalf("Get(%q) returned %q found=%v: the batch wrote into the frozen array", k, r.Val, ok)
		}
	}
}

// Clear reuses the move protocol, so it must leave the same kind of state a
// resize does: an old array that is frozen rather than abandoned, and a
// successor everything retries into.
func TestClearFreezesTheOldArrayRatherThanAbandoningIt(t *testing.T) {
	tbl := New(Config{Shards: 2})
	keys := keyList(100)
	for _, k := range keys {
		setKey(t, tbl, k, "v")
	}
	before := tbl.cur.Load()

	tbl.Clear()

	after := tbl.cur.Load()
	if after == before {
		t.Fatal("Clear reused the array in place, so an operation already inside it would write into a live table")
	}
	for i := range before.buckets {
		if !before.buckets[i].moved() {
			t.Fatalf("bucket %d of the cleared array was not frozen, so a writer could still land in it", i)
		}
	}
	// A walk that started before the Clear descends into the successor and finds
	// nothing, rather than yielding the array it is standing in.
	seen := 0
	for i := range before.buckets {
		tbl.rangeBucket(before, i, 0, func(string, engine.Record) bool { seen++; return true })
	}
	if seen != 0 {
		t.Errorf("a walk still inside the cleared array yielded %d entries", seen)
	}
}

// A generation has room for one successor, so Clear finishes a move already
// in flight before it publishes its own. A Clear that finds a grow published,
// as maybeGrow leaves one, and none of its buckets moved completes the grow,
// counts it as the resize it is, and then empties the grown table.
func TestClearFinishesAResizeAlreadyInFlight(t *testing.T) {
	// Presized so that the setup writes do not grow the table on their own.
	tbl := New(Config{Shards: 2, ExpectedEntries: 300})
	keys := keyList(200)
	for _, k := range keys {
		setKey(t, tbl, k, "v")
	}
	g := tbl.cur.Load()
	resizes := tbl.resizes.Load()
	grown := newGeneration(len(g.buckets)*2, false)
	g.next.Store(grown)

	tbl.Clear()

	if n := tbl.resizes.Load() - resizes; n != 1 {
		t.Errorf("a Clear over a grow in flight counted %d resizes, want the one it finished", n)
	}
	if g.next.Load() != grown {
		t.Fatal("the Clear replaced the successor the grow had published")
	}
	for i := range grown.buckets {
		if !grown.buckets[i].moved() {
			t.Fatalf("bucket %d of the grown array was not frozen, so the Clear did not start from it", i)
		}
	}
	cur := tbl.cur.Load()
	if cur == g || cur == grown || !grown.next.Load().discard {
		t.Fatal("the table is not in the generation the Clear published")
	}
	if len(cur.buckets) != len(grown.buckets) {
		t.Errorf("the cleared table has %d buckets, want the %d the grow gave it", len(cur.buckets), len(grown.buckets))
	}
	if n := tbl.Len(); n != 0 {
		t.Errorf("the cleared table holds %d entries", n)
	}
	for _, k := range keys {
		if _, ok := tbl.Get(tbl.Hash(k), k, 0); ok {
			t.Fatal("a key written before the Clear is still there")
		}
	}
	setKey(t, tbl, "after", "v")
	if r, ok := tbl.Get(tbl.Hash("after"), "after", 0); !ok || r.Val != "v" {
		t.Error("a write after the Clear does not read back")
	}
}

// Growth is triggered by overflow pressure rather than by an entry count,
// because an entry count is a shared counter on the write path. The rule has to
// actually fire, or the table degenerates into one long chain per bucket and
// every claim about probe length is wrong.
func TestOverflowPressureGrowsTheTable(t *testing.T) {
	tbl := New(Config{Shards: 1})
	start := len(tbl.cur.Load().buckets)

	for _, k := range keyList(5000) {
		setKey(t, tbl, k, "v")
	}
	// Writes drive the move, so the last one may leave a chunk outstanding.
	for tbl.cur.Load().next.Load() != nil {
		tbl.migrateSome(tbl.cur.Load())
	}

	g := tbl.cur.Load()
	if len(g.buckets) <= start {
		t.Fatalf("the table still has %d buckets after 5000 entries", len(g.buckets))
	}
	if tbl.resizes.Load() == 0 {
		t.Error("no resize was counted")
	}
	// The point of growing is short chains. Overflow buckets are what a long
	// chain costs, and the growth rule holds them to one in four.
	if got, limit := g.overflows.Load(), int64(len(g.buckets)/growAt); got > limit {
		t.Errorf("the settled table has %d overflow buckets over %d buckets, past the limit of %d",
			got, len(g.buckets), limit)
	}
}

// A sweep decides what a partition's earliest pending expiry is by walking it,
// and a writer can record an earlier one while that walk is still running. If
// the walk's answer simply replaced what it found, that writer's expiry would be
// gone: the partition would report nothing pending, the sweeper would never come
// back, and an entry no operation can see would hold its space for the life of
// the process.
//
// The interleaving is arranged rather than raced for, because racing for it
// finds it about as often as it matters, which is to say once a week in
// production and never in a test.
func TestASweepDoesNotOverwriteAnExpiryRecordedWhileItRan(t *testing.T) {
	const (
		stride = 2
		count  = 4
	)
	stripes := make([]counters, count)

	// What the walk saw when it started: stripe 0 had an entry due at 100,
	// stripe 2 had nothing.
	before := []int64{100, 0}
	stripes[0].minExp.Store(100)

	// While the walk ran, a writer added an entry due at 300 to stripe 2, and
	// the walk reclaimed everything it could see, so it found nothing pending.
	stripes[2].minExp.Store(300)

	next := publishExpiry(stripes, 0, stride, before, 0)

	if got := stripes[0].minExp.Load(); got != 0 {
		t.Errorf("the stripe the walk actually cleared still reports %d pending, want 0", got)
	}
	if got := stripes[2].minExp.Load(); got != 300 {
		t.Errorf("the writer's expiry was overwritten with %d: that entry is now unreclaimable", got)
	}
	if next != 300 {
		t.Errorf("the sweep reported %d as the partition's next expiry, want 300", next)
	}

	// The ordinary case still has to work, or the partition is swept for ever.
	before = []int64{0, 300}
	if next := publishExpiry(stripes, 0, stride, before, 0); next != 0 {
		t.Errorf("with nothing added underneath it, the sweep reported %d pending, want 0", next)
	}
	if got := stripes[2].minExp.Load(); got != 0 {
		t.Errorf("a settled stripe still reports %d pending, want 0", got)
	}
}

// Clear discards the entries it freezes, and it has to give their bytes back
// without erasing what a writer that has already retried into the new table
// counted. Zeroing the totals at the end does the first and gets the second
// wrong, and the result is a store that holds a key it says it does not have.
func TestClearDoesNotUncountAWriteThatOvertookIt(t *testing.T) {
	tbl := New(Config{Shards: 1, ExpectedEntries: 300})
	keys := keyList(100)
	for _, k := range keys {
		setKey(t, tbl, k, "before")
	}

	g := tbl.cur.Load()
	empty := newGeneration(len(g.buckets), true)
	g.next.Store(empty)
	// Pinned half done, as in the moved-marker test, so that the write below
	// happens while the clear is genuinely in flight.
	g.claimed.Store(int64(len(g.buckets)))
	target := int(tbl.Hash(keys[0]) & g.mask)
	tbl.migrateBucket(g, empty, target)
	g.done.Store(1)

	// This key's bucket is frozen, so the write overtakes the clear and lands in
	// the table the clear is making.
	setKey(t, tbl, keys[0], "overtook")

	g.claimed.Store(0)
	g.done.Store(0)
	for tbl.cur.Load() == g {
		tbl.migrateSome(g)
	}

	if got := tbl.Len(); got != 1 {
		t.Errorf("Len is %d after a clear that a single write overtook, want 1", got)
	}
	if gotKeys, gotValues := tbl.Bytes(); gotKeys != int64(len(keys[0])) || gotValues != int64(len("overtook")) {
		t.Errorf("the table reports %d bytes of keys and %d of values, want %d and %d",
			gotKeys, gotValues, len(keys[0]), len("overtook"))
	}
	r, ok := tbl.Get(tbl.Hash(keys[0]), keys[0], 0)
	if !ok || r.Val != "overtook" {
		t.Errorf("the overtaking write reads back as %q found=%v, want %q", r.Val, ok, "overtook")
	}
	seen := 0
	tbl.Range(0, func(string, engine.Record) bool { seen++; return true })
	if seen != 1 {
		t.Errorf("Range yielded %d entries after the clear, want 1", seen)
	}
}

// The moved marker is per bucket and a batch's retry is per batch, which is the
// mismatch this test exists for. A batch whose buckets straddle the marker must
// not be replayed wholesale in the successor: a key whose own bucket has not
// been migrated is still live where it is, so re-inserting it in the successor
// leaves two permanent entries for one key, hides the write behind the old one
// that every read still returns, and puts the totals over by one for ever.
//
// The state is arranged rather than raced for, because it is the state every
// real resize passes through and no black-box test can be pinned inside it: a
// successor is published, exactly one of the batch's two buckets is migrated,
// and the current generation is deliberately left behind.
func TestAnAtomicBatchStraddlingTheMarkerDoesNotDuplicateAKey(t *testing.T) {
	tbl := New(Config{Shards: 2, ExpectedEntries: 300})
	keys := keyList(200)
	for _, k := range keys {
		setKey(t, tbl, k, "before")
	}

	g := tbl.cur.Load()
	next := newGeneration(len(g.buckets)*2, false)
	g.next.Store(next)
	// Every bucket is claimed so that no helper finishes the move while the
	// batch below runs.
	g.claimed.Store(int64(len(g.buckets)))
	target := int(tbl.Hash(keys[0]) & g.mask)
	tbl.migrateBucket(g, next, target)
	g.done.Store(1)

	// One key on each side of the marker, which is the only arrangement in which
	// a whole-batch retry is wrong.
	moved := keys[0]
	stay := ""
	for _, k := range keys[1:] {
		if int(tbl.Hash(k)&g.mask) != target {
			stay = k
			break
		}
	}
	if stay == "" {
		t.Fatal("every key hashed to the frozen bucket, so this test is not testing anything")
	}
	if !g.buckets[target].moved() || g.buckets[tbl.Hash(stay)&g.mask].moved() {
		t.Fatal("the two buckets are on the same side of the marker, so the batch has nothing to straddle")
	}

	batch := []string{moved, stay}
	hs := []uint64{tbl.Hash(moved), tbl.Hash(stay)}
	if _, err := tbl.UpdateMany(hs, batch, 0, func(_ int, cur engine.Record, found, _ bool) (engine.Record, engine.Action, error) {
		if !found || cur.Val != "before" {
			t.Errorf("the batch saw %q found=%v, want %q", cur.Val, found, "before")
		}
		return engine.Record{Val: "after"}, engine.ActionSet, nil
	}, true); err != nil {
		t.Fatal(err)
	}

	// The write has to be the one a reader gets. A duplicate leaves the old
	// entry live in the generation reads still start in, so the batch reports
	// success and nothing can see it.
	for _, k := range batch {
		if r, ok := tbl.Get(tbl.Hash(k), k, 0); !ok || r.Val != "after" {
			t.Errorf("Get(%q) after a batch that straddled the marker returned %q found=%v, want %q",
				k, r.Val, ok, "after")
		}
	}

	want := int64(len(keys))
	wantKeys, wantValues := int64(0), int64(0)
	for _, k := range keys {
		wantKeys += int64(len(k))
		wantValues += int64(len("before"))
	}
	wantValues -= int64(len(batch) * (len("before") - len("after")))
	if got := tbl.Len(); got != want {
		t.Errorf("Len is %d after a batch over keys that all existed, want %d: the batch inserted a key it should have overwritten", got, want)
	}
	if keys, values := tbl.Bytes(); keys != wantKeys || values != wantValues {
		t.Errorf("the table reports %d bytes of keys and %d of values, want %d and %d: "+
			"a duplicated entry is charged twice", keys, values, wantKeys, wantValues)
	}

	// Counting the yields rather than the distinct keys is what catches the
	// duplicate: both entries are real, and both are reachable.
	seen := map[string]int{}
	tbl.Range(0, func(k string, r engine.Record) bool {
		seen[k]++
		if slices.Contains(batch, k) && r.Val != "after" {
			t.Errorf("Range yielded %q as %q, want %q: the superseded entry is still there", k, r.Val, "after")
		}
		return true
	})
	for k, n := range seen {
		if n != 1 {
			t.Errorf("Range yielded %q %d times, want once: the batch left a second entry for it", k, n)
		}
	}
	if len(seen) != len(keys) {
		t.Errorf("Range yielded %d distinct keys, want %d", len(seen), len(keys))
	}

	// Finishing the move is what makes a duplicate permanent, because the stale
	// entry is copied into the same successor bucket the new one is already in
	// and no later resize removes it.
	g.claimed.Store(0)
	g.done.Store(0)
	for tbl.cur.Load() == g {
		tbl.migrateSome(g)
	}
	if got := tbl.Len(); got != want {
		t.Errorf("after the move completed, Len is %d, want %d", got, want)
	}
	for _, k := range batch {
		if r, ok := tbl.Get(tbl.Hash(k), k, 0); !ok || r.Val != "after" {
			t.Errorf("after the move completed, Get(%q) returned %q found=%v", k, r.Val, ok)
		}
	}
	after := map[string]int{}
	tbl.Range(0, func(k string, _ engine.Record) bool { after[k]++; return true })
	for k, n := range after {
		if n != 1 {
			t.Errorf("after the move completed, Range yielded %q %d times, want once", k, n)
		}
	}
}

// setKeyExp writes a value that expires at exp and fails the test if the table
// refuses.
func setKeyExp(t *testing.T, tbl *Table, key, value string, exp int64) {
	t.Helper()
	_, err := tbl.Update(tbl.Hash(key), key, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value, Exp: exp}, engine.ActionSet, nil
	})
	if err != nil {
		t.Fatalf("writing %q: %v", key, err)
	}
}

// keyInBucket returns a key whose bucket in the current generation is idx.
func keyInBucket(t *testing.T, tbl *Table, idx int) string {
	t.Helper()
	g := tbl.cur.Load()
	for i := range 1 << 20 {
		k := "k" + strconv.Itoa(i)
		if int(tbl.Hash(k)&g.mask) == idx {
			return k
		}
	}
	t.Fatalf("no key of the form kN lands in bucket %d", idx)
	return ""
}

// A writer that gets behind a running sweep must not be able to make its entry
// unreclaimable. The sweep publishes what its walk found as the partition's
// earliest pending expiry, and a writer that inserted an expiring entry into a
// bucket the walk had already passed is a writer the walk cannot have seen.
//
// The defect this pins was in the narrower half of that. A writer whose expiry
// is earlier than the stripe's hint lowers the hint, and the sweep's
// compare-and-swap then fails and keeps the writer's value. A writer whose
// expiry is not earlier leaves the hint alone, so the compare-and-swap still
// succeeds and zeroes it, and the partition then early-returns for ever: the
// entry is invisible to every operation, is still counted in Len and Bytes, and
// holds its key and its value for the life of the process.
//
// Sixty-four partitions is what makes the interleaving reachable, because a
// partition then owns exactly one stripe: with four, a zeroed stripe is rescued
// by a neighbour that still has something pending and the walk runs anyway. The
// write is done from the expiry callback, which is the walk's own handshake:
// the callback fires in the second of the partition's two buckets, so a write
// into the first is by construction behind the walk.
func TestASweepDoesNotZeroAStripeAWriterGotBehind(t *testing.T) {
	// Sized so that a partition owns two buckets rather than one: 128 buckets
	// over 64 partitions, which is what leaves a bucket for the walk to have
	// passed.
	tbl := New(Config{Shards: 64, ExpectedEntries: 700})
	g := tbl.cur.Load()
	if len(g.buckets) < 2*tbl.shards {
		t.Fatalf("the table has %d buckets over %d partitions, so no partition has a bucket the walk can pass", len(g.buckets), tbl.shards)
	}

	const (
		exp     = 1000
		swept   = exp + 1
		laterOn = exp + 2
	)
	// Partition zero walks bucket 0 and then bucket shards, in that order.
	early := keyInBucket(t, tbl, 0)
	late := keyInBucket(t, tbl, tbl.shards)
	setKeyExp(t, tbl, late, "late", exp)

	wrote := false
	reclaimed, next := tbl.SweepShard(0, swept, 100, func(k string, _ engine.Record) {
		if k != late || wrote {
			return
		}
		wrote = true
		// Behind the walk, and with an expiry that is not earlier than the hint
		// the walk started from, so nothing about the stripe changes.
		setKeyExp(t, tbl, early, "early", exp)
	})
	if !wrote {
		t.Fatal("the sweep did not reclaim the entry the write was hung off, so nothing got behind it")
	}
	if reclaimed != 1 {
		t.Fatalf("the sweep reclaimed %d entries, want 1", reclaimed)
	}
	if next == 0 {
		t.Error("the partition reported nothing pending while still holding an expired entry")
	}
	if got := tbl.Len(); got != 1 {
		t.Fatalf("Len is %d before the second sweep, want 1", got)
	}

	// The second sweep is the one that has to run at all. A partition whose
	// stripe was zeroed returns without walking a single bucket.
	reclaimed, next = tbl.SweepShard(0, laterOn, 100, nil)
	if reclaimed != 1 {
		t.Errorf("the second sweep reclaimed %d entries, want 1: the partition was told it had nothing pending", reclaimed)
	}
	if next != 0 {
		t.Errorf("the partition still reports %d pending after everything was reclaimed", next)
	}
	if got := tbl.Len(); got != 0 {
		t.Errorf("Len is %d after both sweeps, want 0: an expired entry is unreclaimable", got)
	}
	if keys, values := tbl.Bytes(); keys != 0 || values != 0 {
		t.Errorf("the table reports %d bytes of keys and %d of values after both sweeps", keys, values)
	}
}
