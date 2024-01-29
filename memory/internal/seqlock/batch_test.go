package seqlock

import (
	"runtime"
	"strconv"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// hashesForTest is what the front end passes in, because the table hashes a key
// once and is handed the hash back for every lookup it needs.
func hashesForTest(tbl *Table, keys []string) []uint64 {
	hs := make([]uint64, len(keys))
	for i, k := range keys {
		hs[i] = tbl.Hash(k)
	}
	return hs
}

// batchSetForTest writes several keys in one atomic batch, which is the shape
// AtomicSetMany reaches the table with.
func batchSetForTest(t *testing.T, tbl *Table, keys []string, value string) {
	t.Helper()
	_, err := tbl.UpdateMany(hashesForTest(tbl, keys), keys, 0,
		func(int, engine.Record, bool) (engine.Record, engine.Action, error) {
			return engine.Record{Val: value}, engine.ActionSet, nil
		}, true)
	if err != nil {
		t.Fatalf("writing a batch of %d keys: %v", len(keys), err)
	}
}

// batchDeleteForTest removes several keys in one atomic batch, which is the
// shape AtomicDeleteMany reaches the table with.
func batchDeleteForTest(t *testing.T, tbl *Table, keys []string) {
	t.Helper()
	_, err := tbl.UpdateMany(hashesForTest(tbl, keys), keys, 0,
		func(int, engine.Record, bool) (engine.Record, engine.Action, error) {
			return engine.Record{}, engine.ActionDelete, nil
		}, true)
	if err != nil {
		t.Fatalf("deleting a batch of %d keys: %v", len(keys), err)
	}
}

// Growth is for keys the shard has no slot for. The single-key path asks for it
// only when the key it is about to write has no slot, and the batch path used
// to ask for one slot per set in the batch, whether or not the shard already
// held the key.
//
// A batch that overwrites keys the shard already has therefore rebuilt the
// whole shard and left the array twice the size it needed, which is a copy of
// every live entry inside the batch's critical section and index memory that is
// never given back. Overwriting keys in bulk is the ordinary use of
// AtomicSetMany, and index memory is one of the numbers the candidates are
// ranked on.
func TestABatchOfOverwritesGrowsNothing(t *testing.T) {
	const keys = 1000
	tbl := New(Config{Shards: 1})
	s := &tbl.shards[0]

	ks := make([]string, keys)

	count := keys
	for i := 0; i < count; i++ {

		ks[i] = "k" + strconv.Itoa(i)
		setForTest(t, tbl, ks[i], "v")

	}

	slots, resizes := len(s.tab.Load().slots), s.resizes.Load()
	if slots <= minSlots {
		t.Fatalf("the shard array is %d slots after %d writes, so this test grew nothing", slots, keys)
	}

	batchSetForTest(t, tbl, ks, "w")

	if got := len(s.tab.Load().slots); got != slots {
		t.Errorf("a batch overwriting %d keys the shard already held grew the array from %d slots to %d, "+
			"which is %d bytes of index for no new key", keys, slots, got, (got-slots)*slotBytes)
	}
	if got := s.resizes.Load(); got != resizes {
		t.Errorf("the batch rebuilt the shard %d times, copying every live entry for no new key", got-resizes)
	}
	// The other half of the bargain: not growing must not mean not writing.
	for _, k := range ks {
		if r, ok := tbl.Get(tbl.Hash(k), k, 0); !ok || r.Val != "w" {
			t.Fatalf("%q reads back as %q found=%v after the batch overwrote it", k, r.Val, ok)
		}
	}
}

// A window makes every read in flight on that shard retry, which is the cost
// the whole design is arranged around. The single-key path returns before
// opening one for an update that changes nothing, and the batch path opened one
// on every shard it locked, however little it had to do there.
//
// A batch spreads over as many shards as it has keys, so an AtomicDeleteMany of
// keys that are not there made every reader of the whole table retry while
// storing nothing. The same deletions one at a time make none of them retry.
func TestABatchThatChangesNothingOpensNoWindow(t *testing.T) {
	const shards = 8
	tbl := New(Config{Shards: shards})
	setForTest(t, tbl, "present", "v")

	absent := make([]string, 200)
	for i := range absent {
		absent[i] = "absent" + strconv.Itoa(i)
	}
	if order := tbl.lockOrder(hashesForTest(tbl, absent)); len(order) < 2 {
		t.Fatalf("the absent keys fall on %d shards, so this test says nothing about a batch that spreads", len(order))
	}

	seq := make([]uint64, shards)
	for i := range tbl.shards {
		i := i
		{
			seq[i] = tbl.shards[i].seq.Load()
		}
	}
	batchDeleteForTest(t, tbl, absent)
	for i := range tbl.shards {
		i := i
		{
			if got := tbl.shards[i].seq.Load(); got != seq[i] {
				t.Errorf("deleting %d keys that were not there moved shard %d's counter from %d to %d, "+
					"so every read in flight on it retried for a batch that stored nothing", len(absent), i, seq[i], got)
			}
		}
	}

	// The half that must still happen: a shard the batch does change is in a
	// window, and no other shard is.
	target := int(-1)
	for i := range tbl.shards {
		i := i
		{
			if _, _, present := tbl.shards[i].currentLocked(tbl.Hash("present"), "present"); present {
				target = i
				break
			}
		}
	}
	if target < 0 {
		t.Fatal("the key written above is in no shard")
	}
	for i := range tbl.shards {
		i := i
		{
			seq[i] = tbl.shards[i].seq.Load()
		}
	}
	batchDeleteForTest(t, tbl, append(absent[:100:100], "present"))
	for i := range tbl.shards {
		i := i
		{
			got := tbl.shards[i].seq.Load()
			switch {
			case i == target && got == seq[i]:
				t.Errorf("shard %d holds the one key the batch deleted and its counter did not move, "+
					"so a reader could have seen the deletion half done", i)
			case i != target && got != seq[i]:
				t.Errorf("shard %d had nothing to change and its counter moved from %d to %d", i, seq[i], got)
			}
		}
	}
	if _, ok := tbl.Get(tbl.Hash("present"), "present", 0); ok {
		t.Error("the key the batch deleted is still readable")
	}
}

// Lock contention is one of the numbers the comparison ranks the candidates on,
// and the batch path took its locks outright while the single-key path counted
// the ones it had to wait for. A store driven entirely through batches
// therefore reported no contention whatever it was doing, which reads as a
// table nobody is contending for.
func TestABatchThatWaitsForAShardIsCountedAsContention(t *testing.T) {
	tbl := New(Config{Shards: 1})
	s := &tbl.shards[0]

	// The wait is arranged rather than raced for: the lock is held here, so the
	// batch below cannot avoid waiting for it.
	s.mu.Lock()
	errs := make(chan error, 1)
	go func() {
		_, err := tbl.UpdateMany([]uint64{tbl.Hash("k")}, []string{"k"}, 0,
			func(int, engine.Record, bool) (engine.Record, engine.Action, error) {
				return engine.Record{Val: "v"}, engine.ActionSet, nil
			}, true)
		errs <- err
	}()

	// The counter is incremented before the batch blocks, so this ends as soon
	// as the batch has reached the lock. The deadline is only so that a table
	// that never counts fails rather than hangs.
	deadline := time.Now().Add(2 * time.Second)
	for s.contentions.Load() == 0 && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	got := s.contentions.Load()
	s.mu.Unlock()
	if err := <-errs; err != nil {
		t.Fatalf("the batch failed: %v", err)
	}

	if got != 1 {
		t.Errorf("a batch that had to wait for a shard recorded %d contentions, want 1", got)
	}
}
