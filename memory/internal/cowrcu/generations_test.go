package cowrcu

import (
	"strconv"
	"sync"
	"testing"

	"github.com/iqhive/iqkvs/internal/rcu"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// The table's own count of its generations has to agree with what its rings are
// actually holding, on a starved table as well as a quiet one.
//
// This is the join the reported collector cost hangs on. Traits multiplies this
// count by the pointers one entry costs in one generation, and it reads a
// counter rather than the rings because a front end asks for traits from inside
// a scan's callback. A counter is only as good as the thing it stands for, and
// what it stands for is a property of the ring rather than of this package: a
// ring never gives a payload back, so every payload it has ever built is still
// reachable and still marked. A ring that started releasing payloads, or a
// growth path that forgot to count one, would leave the reported figure wrong
// in this engine's favour with nothing else to catch it.
func TestTheCollectorCountIsCountedFromTheRings(t *testing.T) {
	check := func(t *testing.T, tbl *Table, when string) {
		t.Helper()
		var inRings, inShards uint64
		for i := range tbl.shards {
			inRings += uint64(tbl.shards[i].ring.Generations())
			inShards += tbl.shards[i].allocations.Load()
		}
		if got := tbl.generations.Load(); got != inRings {
			t.Errorf("%s the table counts %d generations and its rings hold %d", when, got, inRings)
		}
		if inShards != inRings {
			t.Errorf("%s the shards count %d generations and their rings hold %d", when, inShards, inRings)
		}
		want := pointersPerEntryPerGeneration * float64(inRings) / float64(len(tbl.shards))
		if got := tbl.Traits().GCPointersPerEntry; got != want {
			t.Errorf("%s the table reports %v pointers an entry, want %v for %d generations over %d shards",
				when, got, want, inRings, len(tbl.shards))
		}
	}

	tbl := New(Config{Shards: 4})
	check(t, tbl, "before any write,")

	write := func(key string) {
		t.Helper()
		if _, err := tbl.Update(tbl.Hash(key), key, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
			return engine.Record{Val: "v"}, engine.ActionSet, nil
		}); err != nil {
			t.Fatalf("writing %q: %v", key, err)
		}
	}
	for i := range 64 {
		write("k" + strconv.Itoa(i))
	}
	check(t, tbl, "warm,")

	// A ring that has been starved into growing is where a count of three per
	// shard stops being the answer, so the agreement has to be checked there
	// too, and arranged rather than raced for: two guards held on two
	// generations of one shard, the third published, and a write that therefore
	// has no slot it could be given.
	victim := &tbl.shards[0]
	var key string
	for i := 0; ; i++ {
		key = "starve" + strconv.Itoa(i)
		if tbl.shardFor(tbl.Hash(key)) == victim {
			break
		}
	}
	var first, second rcu.Guard
	victim.ring.Acquire(&first)
	write(key)
	victim.ring.Acquire(&second)
	write(key)
	write(key)
	victim.ring.Release(&first)
	victim.ring.Release(&second)
	if got, floor := tbl.generations.Load(), uint64(rcu.Slots*len(tbl.shards)); got <= floor {
		t.Fatalf("the table holds %d generations after a shard was starved, want more than the %d "+
			"its rings start with; the checks below would be measuring a ring that never grew", got, floor)
	}
	check(t, tbl, "after one shard was starved,")

	// The same thing arriving the way a caller reaches it. Range holds a guard
	// across its callback, so a callback that writes is a reader asking for a
	// generation while holding one, and several of those starve a ring without
	// anybody arranging it.
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for round := range 25 {
				seen := 0
				tbl.Range(0, func(string, engine.Record) bool {
					seen++
					if seen > 2 {
						return false
					}
					write("g" + strconv.Itoa(g) + "-" + strconv.Itoa(round) + "-" + strconv.Itoa(seen))
					return true
				})
			}
		}()
	}
	wg.Wait()
	check(t, tbl, "after starvation,")
}
