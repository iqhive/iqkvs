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
