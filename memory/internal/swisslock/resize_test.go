package swisslock

import (
	"slices"
	"strconv"
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// migrating reports whether any shard is still reading from two tables.
func migrating(e *Table) bool {
	for i := range e.shards {
		i := i
		{
			s := &e.shards[i]
			s.mu.RLock()
			open := s.old != nil
			s.mu.RUnlock()
			if open {
				return true
			}
		}
	}
	return false
}

// inDrainedTable reports whether a key is still waiting to be moved.
func inDrainedTable(e *Table, key string) bool {
	h := e.Hash(key)
	s := e.shardFor(h)
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.old == nil {
		return false
	}
	_, ok := s.old.Get(h, key)
	return ok
}

// counters returns the two rebuild counts summed over the shards: the resizes
// this package decided on and the rebuilds the table did for itself.
func counters(e *Table) (resizes, rebuilds uint64) {
	for i := range e.shards {
		i := i
		{
			s := &e.shards[i]
			s.mu.RLock()
			resizes += s.resizes
			rebuilds += s.rebuilds
			s.mu.RUnlock()
		}
	}
	return resizes, rebuilds
}

func write(t *testing.T, e *Table, key, value string) {
	t.Helper()
	if _, err := e.Update(e.Hash(key), key, 0, set(value)); err != nil {
		t.Fatalf("writing %q: %v", key, err)
	}
}

// fill writes n keys named prefix0..prefix(n-1) and returns their names.
func fill(t *testing.T, e *Table, prefix string, n int) []string {
	t.Helper()
	keys := make([]string, n)

	count := n
	for i := 0; i < count; i++ {

		keys[i] = prefix + strconv.Itoa(i)
		write(t, e, keys[i], "v"+strconv.Itoa(i))

	}

	return keys
}

// slowly resizing returns a table whose shard is far too small for what the
// test is about to write and whose migration moves one entry per write, so that
// a migration is in flight for most of the test rather than for one instant.
func slowlyResizing(kind ResizeStrategy) *Table {
	return New(Config{Shards: 1, Resize: kind, ExpectedEntries: 1, MigrationBudget: 1})
}

// A key between two tables is the failure this protocol exists to prevent, in
// both directions: invisible because the walk looked in the table it had just
// left, or yielded twice because it was in both. Neither can happen while every
// key is in exactly one table and a walk collects both under one lock, and this
// is the case that would notice if either stopped being true.
func TestRangeDuringAMigrationYieldsEveryKeyExactlyOnce(t *testing.T) {
	for _, kind := range []ResizeStrategy{Incremental, Cooperative} {
		kind := kind
		{
			t.Run(strategyName(kind), func(t *testing.T) {
				e := slowlyResizing(kind)
				keys := fill(t, e, "k", 40)
				if !migrating(e) {
					t.Fatal("the table finished the migration, so this case tests nothing")
				}

				seen := make(map[string]int)
				e.Range(0, func(k string, _ engine.Record) bool {
					seen[k]++
					return true
				})

				for _, k := range keys {
					switch seen[k] {
					case 0:
						t.Errorf("%q was invisible to Range while the shard was migrating", k)
					case 1:
					default:
						t.Errorf("%q was yielded %d times: it is in both tables at once", k, seen[k])
					}
				}
				if len(seen) != len(keys) {
					t.Errorf("Range yielded %d distinct keys, want %d", len(seen), len(keys))
				}
				if got := e.Len(); got != int64(len(keys)) {
					t.Errorf("Len is %d during a migration, want %d: the two tables are counted wrongly", got, len(keys))
				}
			})
		}
	}
}

// A write to a key that has not been migrated yet must not be undone by the
// migration that later moves it. This is the bug the protocol is most likely to
// have: the write lands in the live table, the stale copy stays in the drained
// one, and the move overwrites the new value with the old.
func TestAWriteIsNotUndoneByTheMigrationThatFollowsIt(t *testing.T) {
	for _, kind := range []ResizeStrategy{Incremental, Cooperative} {
		kind := kind
		{
			t.Run(strategyName(kind), func(t *testing.T) {
				e := slowlyResizing(kind)
				keys := fill(t, e, "k", 40)

				var waiting []string
				for _, k := range keys {
					if inDrainedTable(e, k) {
						waiting = append(waiting, k)
					}
				}
				if len(waiting) == 0 {
					t.Fatal("nothing was waiting to be migrated, so this case tests nothing")
				}

				for _, k := range waiting {
					write(t, e, k, "rewritten")
				}
				// Finish the migration, which is where a stale copy would surface.
				for i := 0; migrating(e); i++ {
					if i > 100000 {
						t.Fatal("the migration never finished, so the stale copy was never given its chance")
					}
					write(t, e, "filler"+strconv.Itoa(i), "v")
				}

				for _, k := range waiting {
					r, ok := e.Get(e.Hash(k), k, 0)
					if !ok {
						t.Errorf("%q vanished", k)
						continue
					}
					if r.Val != "rewritten" {
						t.Errorf("%q reads back as %q: the migration restored the value the write replaced", k, r.Val)
					}
				}
			})
		}
	}
}

// The budget is the whole claim of the incremental strategies: no single write
// pays for the shard. A budget that was not respected would put the
// stop-the-shard tail back while the documentation said it had gone.
func TestOneWriteMovesNoMoreThanTheBudget(t *testing.T) {
	const budget = 4
	e := New(Config{Shards: 1, Resize: Incremental, ExpectedEntries: 1, MigrationBudget: budget})
	for i := 0; !migrating(e); i++ {
		if i > 100000 {
			t.Fatal("no migration ever started, so this case tests nothing")
		}
		write(t, e, "k"+strconv.Itoa(i), "v")
	}

	drained := func() int {
		s := &e.shards[0]
		s.mu.RLock()
		defer s.mu.RUnlock()
		if s.old == nil {
			return 0
		}
		return s.old.Len()
	}

	count2 := 50
	for step := 0; step <

		// A key that is not in the table, so the write itself moves nothing and
		// the whole difference is the migration's doing.
		count2; step++ {

		before := drained()
		if before == 0 {
			break
		}

		write(t, e, "fresh"+strconv.Itoa(step), "v")
		if moved := before - drained(); moved > budget {
			t.Fatalf("one write moved %d entries, which is past the budget of %d", moved, budget)
		}

	}

}

// Cooperative is Incremental with the readers helping, and this is the
// difference: reads alone must finish a migration under one and must not under
// the other. If reads finished it under both, the strategy would be costing a
// write lock per read for nothing.
func TestOnlyCooperativeReadersFinishTheMigration(t *testing.T) {
	for _, c := range []struct {
		kind   ResizeStrategy
		expect bool
	}{
		{Cooperative, false},
		{Incremental, true},
	} {
		c := c
		{
			t.Run(strategyName(c.kind), func(t *testing.T) {
				e := slowlyResizing(c.kind)
				keys := fill(t, e, "k", 64)
				if !migrating(e) {
					t.Fatal("no migration is in flight, so this case tests nothing")
				}

				// Reads only. Nothing here takes a write path of its own.

				for remaining := 8; remaining > 0; remaining-- {

					for _, k := range keys {
						if _, ok := e.Get(e.Hash(k), k, 0); !ok {
							t.Fatalf("%q was invisible during the migration", k)
						}
					}

				}

				if got := migrating(e); got != c.expect {
					if c.expect {
						t.Error("reads finished the migration under Incremental, where a read is supposed to change nothing")
					} else {
						t.Error("reads did not finish the migration under Cooperative, which is the only thing it costs a write lock for")
					}
				}
				// Whatever the readers did, the data is intact.
				if got := e.Len(); got != int64(len(keys)) {
					t.Errorf("Len is %d after the reads, want %d", got, len(keys))
				}
			})
		}
	}
}

// The load bound this package holds itself to is what keeps the swiss table
// from rebuilding itself in the middle of a migration this package is running.
// It is arithmetic rather than a hope, so it is worth a case that would catch
// the arithmetic being wrong: under every strategy that owns its growth, the
// table must never have grown itself.
func TestOwnedGrowthIsNeverPreemptedByTheTable(t *testing.T) {
	for _, kind := range []ResizeStrategy{Incremental, Cooperative, Fixed} {
		kind := kind
		{
			t.Run(strategyName(kind), func(t *testing.T) {
				// The owning strategies start far too small on purpose, so that
				// the run is a few dozen resizes rather than none; Fixed is sized
				// for the whole run, because refusing writes is what it does
				// otherwise.
				expected := 1
				if kind == Fixed {
					expected = 4096
				}
				e := New(Config{Shards: 1, Resize: kind, ExpectedEntries: expected, MigrationBudget: 2})
				n := 4000
				if kind == Fixed {
					n = int(e.Traits().MaxEntries)
				}

				count3 := n
				for i := 0; i < count3; i++ {

					write(t, e, "k"+strconv.Itoa(i), "v")

				}

				resizes, rebuilds := counters(e)
				if rebuilds != 0 {
					t.Errorf("the table grew itself %d time(s) under a strategy that owns its growth: "+
						"the load bound is wrong and a migration can be rebuilt out from under", rebuilds)
				}
				switch kind {
				case Fixed:
					if resizes != 0 {
						t.Errorf("a fixed table resized %d time(s)", resizes)
					}
				case Incremental, Cooperative:
					if resizes == 0 {
						t.Error("no resize happened, so nothing about the bound was exercised")
					}
				case StopTheShard:
				}
				if got := e.Len(); got != int64(n) {
					t.Errorf("Len is %d, want %d", got, n)
				}
			})
		}
	}
}

// The mirror image, and the reason StopTheShard is cheaper in memory: it does
// not own its growth at all, so every rebuild is the table's own and happens
// inside a single write.
func TestStopTheShardLeavesGrowthToTheTable(t *testing.T) {
	e := New(Config{Shards: 1, Resize: StopTheShard, ExpectedEntries: 1})

	count4 := 4000
	for i := 0; i < count4; i++ {

		write(t, e, "k"+strconv.Itoa(i), "v")

	}

	resizes, rebuilds := counters(e)
	if resizes != 0 {
		t.Errorf("StopTheShard started %d resize(s) of its own; the table is supposed to do all of them", resizes)
	}
	if rebuilds == 0 {
		t.Error("four thousand entries into a table sized for one, and the table never rebuilt itself")
	}
	if migrating(e) {
		t.Error("StopTheShard left a table to be drained, which it has no protocol for")
	}
}

// The two views of an expired entry have to survive the split between the two
// tables as well. An entry sitting in the table being drained, past its expiry
// and not yet swept, is absent to the caller and is still occupying a slot in
// that table, and an engine that looked it up once would count its key twice.
func TestExpiredEntriesAreAccountedWhereTheyAreDuringAMigration(t *testing.T) {
	const (
		expiry = 100
		value  = "0123456789"
	)

	newMigrating := func(t *testing.T) (*Table, string) {
		t.Helper()
		e := slowlyResizing(Incremental)

		count5 := 64
		for i := 0; i < count5; i++ {

			key := "k" + strconv.Itoa(i)
			_, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
				return engine.Record{Val: value, Exp: expiry}, engine.ActionSet, nil
			})
			if err != nil {
				t.Fatal(err)
			}

		}

		count6 := 64
		for i := 0; i < count6; i++ {

			key := "k" + strconv.Itoa(i)
			if inDrainedTable(e, key) {
				return e, key
			}

		}

		t.Fatal("nothing was waiting to be migrated, so this case tests nothing")
		return nil, ""
	}

	t.Run("Overwrite", func(t *testing.T) {
		e, key := newMigrating(t)
		wantLen, wantBytes := e.Len(), e.Bytes()

		_, err := e.Update(e.Hash(key), key, expiry+1, func(_ engine.Record, found bool) (engine.Record, engine.Action, error) {
			if found {
				t.Error("an expired entry in the drained table was reported as present")
			}
			return engine.Record{Val: value}, engine.ActionSet, nil
		})
		if err != nil {
			t.Fatal(err)
		}

		if got := e.Len(); got != wantLen {
			t.Errorf("Len is %d, want %d: the entry is now in both tables", got, wantLen)
		}
		if got := e.Bytes(); got != wantBytes {
			t.Errorf("Bytes is %d, want %d: %d bytes were leaked and never come back", got, wantBytes, got-wantBytes)
		}
	})

	t.Run("Delete", func(t *testing.T) {
		e, key := newMigrating(t)
		wantLen, wantBytes := e.Len()-1, e.Bytes()-int64(len(key)+len(value))

		if _, err := e.Update(e.Hash(key), key, expiry+1, del()); err != nil {
			t.Fatal(err)
		}
		if got := e.Len(); got != wantLen {
			t.Errorf("Len is %d, want %d: the deletion was skipped because the entry looked absent", got, wantLen)
		}
		if got := e.Bytes(); got != wantBytes {
			t.Errorf("Bytes is %d, want %d", got, wantBytes)
		}
	})
}

// Sweeping has to reach both tables, or an expired entry would sit in the one
// being drained until a write happened to move it, and the sweeper would report
// nothing left to do while the memory stayed occupied.
func TestSweepReachesTheTableBeingDrained(t *testing.T) {
	e := slowlyResizing(Incremental)
	const expiry = 100

	count7 := 64
	for i := 0; i < count7; i++ {

		key := "k" + strconv.Itoa(i)
		_, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
			return engine.Record{Val: "v", Exp: expiry}, engine.ActionSet, nil
		})
		if err != nil {
			t.Fatal(err)
		}

	}

	if !migrating(e) {
		t.Fatal("no migration is in flight, so this case tests nothing")
	}

	var expired []string
	total := 0

	for remaining2 := 100; remaining2 > 0; remaining2-- {

		n, _ := e.SweepShard(0, expiry+1, 16, func(k string, _ engine.Record) {
			expired = append(expired, k)
		})
		total += n
		if n == 0 {
			break
		}

	}

	if total != 64 {
		t.Errorf("the sweep reclaimed %d entries, want 64: it did not reach both tables", total)
	}
	if got := e.Len(); got != 0 {
		t.Errorf("Len is %d after everything expired and was swept", got)
	}
	if got := e.Bytes(); got != 0 {
		t.Errorf("Bytes is %d after everything was swept", got)
	}
	slices.Sort(expired)
	if len(slices.Compact(expired)) != len(expired) {
		t.Error("a key was reported expired twice, so it was swept from both tables")
	}
}

// Clear has to end a migration as well as empty the tables. A Clear that left
// the drained table in place would keep every reader paying for a second probe
// on a shard that holds nothing.
func TestClearEndsAMigration(t *testing.T) {
	e := slowlyResizing(Cooperative)
	fill(t, e, "k", 64)
	if !migrating(e) {
		t.Fatal("no migration is in flight, so this case tests nothing")
	}

	e.Clear()
	if migrating(e) {
		t.Error("Clear left a table to be drained")
	}
	if got := e.Len(); got != 0 {
		t.Errorf("Len is %d after Clear", got)
	}
	write(t, e, "after", "v")
	if _, ok := e.Get(e.Hash("after"), "after", 0); !ok {
		t.Error("the table is unusable after Clear")
	}
}

// A batch reserves room for every key it might insert before it decides
// anything, which under an incremental strategy can mean finishing a migration
// on the spot. That is a pause of the shape the strategy exists to avoid, so it
// has to leave the data correct and be counted rather than hidden.
func TestABatchThatForcesASecondResizeKeepsEveryKey(t *testing.T) {
	e := New(Config{Shards: 1, Resize: Incremental, ExpectedEntries: 1, MigrationBudget: 1})
	existing := fill(t, e, "k", 40)
	if !migrating(e) {
		t.Fatal("no migration is in flight, so this case tests nothing")
	}

	keys := make([]string, 500)
	hs := make([]uint64, len(keys))
	for i := range keys {
		keys[i] = "batch" + strconv.Itoa(i)
		hs[i] = e.Hash(keys[i])
	}
	_, err := e.UpdateMany(hs, keys, 0, func(i int, _ engine.Record, _ bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: keys[i]}, engine.ActionSet, nil
	}, true)
	if err != nil {
		t.Fatal(err)
	}

	if got, want := e.Len(), int64(len(existing)+len(keys)); got != want {
		t.Errorf("Len is %d, want %d", got, want)
	}
	for _, k := range existing {
		if _, ok := e.Get(e.Hash(k), k, 0); !ok {
			t.Errorf("%q was lost when the batch forced the migration to finish", k)
		}
	}
	for _, k := range keys {
		r, ok := e.Get(e.Hash(k), k, 0)
		if !ok || r.Val != k {
			t.Errorf("%q reads back as %q found=%v", k, r.Val, ok)
		}
	}
	_, rebuilds := counters(e)
	if rebuilds == 0 {
		t.Error("the forced finish was not counted as a rebuild, so the pause it caused is invisible")
	}
}

// A full table is full of entries, not of writes. A batch that only overwrites
// keys the shard already holds needs no room at all, and a [Fixed] store that
// refused it would stop accepting updates at exactly the point an operator most
// needs to make them.
func TestFixedAcceptsABatchOfOverwritesAtCapacity(t *testing.T) {
	e := New(Config{Shards: 1, Resize: Fixed, ExpectedEntries: 10})
	capacity := int(e.Traits().MaxEntries)

	keys := make([]string, capacity)
	hs := make([]uint64, capacity)
	for i := range keys {
		keys[i] = "k" + strconv.Itoa(i)
		hs[i] = e.Hash(keys[i])
		write(t, e, keys[i], "original")
	}

	_, err := e.UpdateMany(hs, keys, 0, func(i int, _ engine.Record, _ bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: "replacement" + strconv.Itoa(i)}, engine.ActionSet, nil
	}, true)
	if err != nil {
		t.Fatalf("a batch of overwrites at capacity was refused: %v", err)
	}
	for i, k := range keys {
		r, ok := e.Get(hs[i], k, 0)
		if !ok || r.Val != "replacement"+strconv.Itoa(i) {
			t.Errorf("%q reads back as %q found=%v", k, r.Val, ok)
		}
	}
}

// A store written only through batches must still finish its migrations. A
// batch holds the shard's write lock, which is what a move costs, so leaving
// the migration to single writes would keep every read on two probes for as
// long as the caller kept batching.
func TestABatchAdvancesTheMigration(t *testing.T) {
	e := slowlyResizing(Incremental)
	fill(t, e, "k", 64)
	if !migrating(e) {
		t.Fatal("no migration is in flight, so this case tests nothing")
	}

	drained := func() int {
		s := &e.shards[0]
		s.mu.RLock()
		defer s.mu.RUnlock()
		if s.old == nil {
			return 0
		}
		return s.old.Len()
	}
	before := drained()

	// One key, already present, so the batch itself neither inserts nor moves
	// anything and the whole difference is the migration's doing.
	keys := []string{"k0"}
	hs := []uint64{e.Hash("k0")}
	_, err := e.UpdateMany(hs, keys, 0, func(int, engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: "v"}, engine.ActionSet, nil
	}, true)
	if err != nil {
		t.Fatal(err)
	}

	if after := drained(); after >= before {
		t.Errorf("the drained table went from %d entries to %d: a batch does not advance the migration", before, after)
	}
}

// The floor is applied where a caller can see it, not only where it matters.
func TestTheMigrationBudgetHasAFloor(t *testing.T) {
	if got := New(Config{Shards: 1, Resize: Incremental, MigrationBudget: 1}).budget; got != MinMigrationBudget {
		t.Errorf("a configured budget of one became %d, want %d", got, MinMigrationBudget)
	}
	if got := New(Config{Shards: 1, Resize: Incremental}).budget; got != DefaultMigrationBudget {
		t.Errorf("an unconfigured budget became %d, want %d", got, DefaultMigrationBudget)
	}
}
