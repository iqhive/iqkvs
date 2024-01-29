package rmk

import (
	"strconv"
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// This is the design's central claim, stated where it can be checked: a write
// that does not change the set of keys does not rebuild the index. Everything
// else about RM-K follows from it, and nothing outside this package can see
// it, because from the outside a payload write and a structural write differ
// only in how long they take.
//
// Pointer identity is the check, because sharing the index is exactly what is
// claimed: the new generation must publish the very structure the old one did,
// not a copy of it.
func TestOnlyStructuralWritesRebuildTheIndex(t *testing.T) {
	tbl := New(Config{Shards: 1})

	count := 1000
	for i := 0; i < count; i++ {

		put(t, tbl, "key/"+strconv.Itoa(i), "value", 0)

	}

	before := tbl.shards[0].gen.Load()

	// A payload write: a different value under a key that is already there.
	put(t, tbl, "key/500", "a different value", 0)
	afterPayload := tbl.shards[0].gen.Load()
	if afterPayload.idx != before.idx {
		t.Error("a payload write rebuilt the index; the whole design is that it does not")
	}
	if afterPayload.vec == before.vec {
		t.Error("a payload write published the same payload vector, so it wrote a page a reader can see")
	}

	// A metadata write: the same value, a new expiry.
	put(t, tbl, "key/500", "a different value", 5000)
	afterMetadata := tbl.shards[0].gen.Load()
	if afterMetadata.idx != afterPayload.idx {
		t.Error("a metadata write rebuilt the index")
	}
	if afterMetadata.arn != afterPayload.arn {
		t.Error("a metadata write published a new arena, so it appended bytes it already had")
	}

	// A structural write: a key that is not there.
	put(t, tbl, "key/new", "value", 0)
	afterInsert := tbl.shards[0].gen.Load()
	if afterInsert.idx == afterMetadata.idx {
		t.Error("an insert published the index the last generation did, so it wrote a structure a reader can see")
	}

	// And a delete, which is structural for the same reason.
	if _, err := tbl.Update(tbl.Hash("key/new"), "key/new", 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{}, engine.ActionDelete, nil
	}); err != nil {
		t.Fatal(err)
	}
	if tbl.shards[0].gen.Load().idx == afterInsert.idx {
		t.Error("a delete published the index the last generation did")
	}
}

// A generation is published by one store of one pointer, and that is what
// makes a reader's view of the three structures consistent without any
// ordering protocol of its own. This checks the other half: that the writer
// never mutates what it has published, so the pointer a reader holds keeps
// meaning what it meant.
func TestAPublishedGenerationIsNeverWrittenAgain(t *testing.T) {
	tbl := New(Config{Shards: 1})
	put(t, tbl, "k", "first", 0)

	published := tbl.shards[0].gen.Load()
	slots := make([]slot, len(published.idx.slots))
	copy(slots, published.idx.slots)
	entry, ok := published.vec.Get(published.find(tbl.Hash("k"), "k").id)
	if !ok {
		t.Fatal("the entry was not stored")
	}

	count2 := 200
	for i := 0; i < count2; i++ {

		put(t, tbl, "k", "value/"+strconv.Itoa(i), 0)
		put(t, tbl, "other/"+strconv.Itoa(i), "value", 0)

	}

	for i := range slots {
		if published.idx.slots[i] != slots[i] {
			t.Fatalf("slot %d of a published index changed under a reader", i)
		}
	}
	now, _ := published.vec.Get(published.find(tbl.Hash("k"), "k").id)
	if now != entry {
		t.Error("a published payload page was written in place")
	}
	if r, ok := published.record(entry); !ok || r.Val != "first" {
		t.Errorf("a published arena now reads %q found=%v", r.Val, ok)
	}
}

func put(t *testing.T, tbl *Table, key, value string, exp int64) {
	t.Helper()
	if _, err := tbl.Update(tbl.Hash(key), key, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value, Exp: exp}, engine.ActionSet, nil
	}); err != nil {
		t.Fatalf("writing %q: %v", key, err)
	}
}

// TestChurningEmptyValuesStillReclaimsPayloadSlots says which of the two
// compaction triggers its workload reaches, and the claim has been wrong in
// both directions across two rounds because nobody instrumented it. This is
// the assertion that makes it checkable rather than believable, and it is here
// rather than beside that test because both floors are unexported.
//
// The byte clause cannot fire unless the generation being published holds more
// dead bytes than the floor. Every generation this workload publishes is
// sampled, and the one being published when publish asks is a sampled
// generation plus at most what a single write charges, which for a delete is
// its key and its empty value. So a run whose sampled worst plus its widest
// key stays under the floor is a run in which the byte clause never held, and
// a compaction in that run came from the orphan count and nothing else.
//
// Deleting the orphan clause, or the increment that feeds it, was tried, and
// the failure is the waste assertion rather than the compaction count: the
// shard still compacts eventually, on the byte clause, after letting the waste
// reach 65540 bytes and the payload vector hold 12774 orphaned slots where the
// orphan clause reclaims at 1025. That is the property being protected. It is
// not that the shard compacts, which the byte clause would eventually do on
// almost any workload, but that this one is bounded by the orphan count long
// before the bytes get anywhere near their floor.
func TestChurningEmptyValuesReachesTheOrphanTriggerAndNotTheByteOne(t *testing.T) {
	const pairs = 20000

	// The premise first, because the whole suite passed with a delete
	// charging nothing to waste at all. An entry names its key and its value
	// with one offset, so a delete abandons both, and a key deleted with an
	// empty value still wastes the bytes of the key.
	{
		const key = "a key of a known length"
		tbl := New(Config{Shards: 1})
		put(t, tbl, key, "", 0)
		before := tbl.shards[0].gen.Load().dead
		drop(t, tbl, key)
		if got := tbl.shards[0].gen.Load().dead - before; got != int64(len(key)) {
			t.Errorf("deleting a %d byte key with an empty value wasted %d bytes; a delete that "+
				"charges less than the pair it abandons under-reports what a compaction reclaims",
				len(key), got)
		}
	}

	tbl := New(Config{Shards: 1})
	var worstDead, widestCharge int64
	sample := func(key string) {
		g := tbl.shards[0].gen.Load()
		worstDead = max(worstDead, g.dead)
		widestCharge = max(widestCharge, int64(len(key)))
	}

	count3 := pairs
	for i := 0; i < count3; i++ {

		k := "k" + strconv.Itoa(i)
		put(t, tbl, k, "", 0)
		sample(k)
		drop(t, tbl, k)
		sample(k)

	}

	if tbl.shards[0].compactions.Load() == 0 {
		t.Fatalf("%d insert and delete pairs compacted nothing, so the payload slots they orphaned "+
			"are never reclaimed and the vector grows for as long as the store runs", pairs)
	}
	if peak := worstDead + widestCharge; peak > compactFloorBytes {
		t.Errorf("the run reached %d dead bytes against a floor of %d, so the byte clause may have "+
			"fired and this workload no longer shows that the orphan count is what reclaims it",
			peak, compactFloorBytes)
	}
}

func drop(t *testing.T, tbl *Table, key string) {
	t.Helper()
	if _, err := tbl.Update(tbl.Hash(key), key, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{}, engine.ActionDelete, nil
	}); err != nil {
		t.Fatalf("deleting %q: %v", key, err)
	}
}
