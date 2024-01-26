package swisslock

import (
	"errors"
	"strconv"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/engine/enginetest"
)

// strategies lists every resize strategy with a name, as a function rather than
// a package-level table because a package-level table is state this repository
// does not keep.
func strategies() []struct {
	name string
	kind ResizeStrategy
} {
	return []struct {
		name string
		kind ResizeStrategy
	}{
		{"StopTheShard", StopTheShard},
		{"Incremental", Incremental},
		{"Cooperative", Cooperative},
		{"Fixed", Fixed},
	}
}

// The four strategies are four engines as far as a caller is concerned, so the
// contract is checked against each of them rather than against the one that
// happens to be the default. A resize strategy that only works when it never
// resizes would pass a suite run once.
func TestTable(t *testing.T) {
	for _, c := range strategies() {
		c := c
		{
			t.Run(c.name, func(t *testing.T) {
				enginetest.Run(t, func(*testing.T) engine.Engine {
					return New(Config{Shards: 4, Resize: c.kind, ExpectedEntries: 256})
				})
			})
		}
	}
}

// The suite is run again with one shard and a table too small to hold what the
// tests write, so that every case runs with a resize somewhere inside it. Run
// with the default sizing, most of the suite never grows a table at all and the
// resize protocol is untested by the very suite that is meant to cover it.
func TestTableWhileResizing(t *testing.T) {
	for _, c := range strategies() {
		c := c
		{
			if c.kind == Fixed {
				// Fixed cannot be undersized on purpose: refusing writes is what it
				// does when it is, and the suite reads that as a failure.
				continue
			}
			t.Run(c.name, func(t *testing.T) {
				enginetest.Run(t, func(*testing.T) engine.Engine {
					return New(Config{Shards: 1, Resize: c.kind, ExpectedEntries: 1, MigrationBudget: 1})
				})
			})
		}
	}
}

// Traits feeds the descriptor and the bake-off ranks candidates on it, so the
// claims are checked against what the table does rather than trusted.
func TestTraitsSayWhatTheTableDoes(t *testing.T) {
	for _, c := range strategies() {
		c := c
		{
			t.Run(c.name, func(t *testing.T) {
				e := New(Config{Shards: 4, Resize: c.kind, ExpectedEntries: 64})
				tr := e.Traits()

				if tr.Name == "" {
					t.Error("the descriptor would carry an empty implementation name")
				}
				if tr.Snapshot {
					t.Error("Snapshot is claimed")
				}
				if _, ok := any(e).(engine.Snapshotter); ok != tr.Snapshot {
					t.Errorf("Snapshot is reported as %v but Snapshotter is implemented as %v", tr.Snapshot, ok)
				}
				if tr.Ordered {
					// The entry vector is in swap order, so asserting the claim is
					// false is cheaper and more honest than pretending to check an
					// ordering that does not exist.
					t.Error("Ordered is claimed, but the entry vector is in neither insertion nor key order")
				}
				if tr.RangeIsConsistent {
					t.Error("RangeIsConsistent is claimed, but Range takes one shard lock at a time")
				}
			})
		}
	}
}

// Names have to differ, because the descriptor is the only place a bake-off
// result says which of the four strategies produced it.
func TestEachStrategyNamesItself(t *testing.T) {
	seen := make(map[string]bool)
	for _, c := range strategies() {
		name := New(Config{Shards: 1, Resize: c.kind}).Traits().Name
		if seen[name] {
			t.Errorf("%s reports the name %q, which another strategy already reports", c.name, name)
		}
		seen[name] = true
	}
}

// Fixed exists to give the bake-off a floor: a store whose size is known need
// not pay for growth. That is only worth anything if the refusal is a clean,
// recognisable error rather than a panic or a silent drop.
func TestFixedRefusesPastItsCapacity(t *testing.T) {
	e := New(Config{Shards: 1, Resize: Fixed, ExpectedEntries: 10})
	capacity := e.Traits().MaxEntries
	if capacity <= 0 {
		t.Fatalf("a fixed table reports no capacity")
	}

	count := capacity
	for i := int64(0); i < count; i++ {

		key := "k" + strconv.FormatInt(i, 10)
		if _, err := e.Update(e.Hash(key), key, 0, set("v")); err != nil {
			t.Fatalf("write %d of %d failed: %v", i+1, capacity, err)
		}

	}

	if got := e.Len(); got != capacity {
		t.Fatalf("the table holds %d entries at its reported capacity of %d", got, capacity)
	}

	over := "over"
	_, err := e.Update(e.Hash(over), over, 0, set("v"))
	if !errors.Is(err, iqkvs.ErrCapacity) {
		t.Fatalf("the write past capacity returned %v, want ErrCapacity", err)
	}
	if _, ok := e.Get(e.Hash(over), over, 0); ok {
		t.Error("the refused write stored the key anyway")
	}

	// A refusal is about entries, not about writes. Overwriting a key that is
	// already there needs no slot, and a store that refused it would be
	// unusable at capacity rather than merely full.
	if _, err := e.Update(e.Hash("k0"), "k0", 0, set("replacement")); err != nil {
		t.Errorf("overwriting an existing key at capacity failed: %v", err)
	}

	// And room given back is room again, or a full store could never recover.
	if _, err := e.Update(e.Hash("k0"), "k0", 0, del()); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Update(e.Hash(over), over, 0, set("v")); err != nil {
		t.Errorf("after a delete freed a slot, the write still failed: %v", err)
	}
}

// A batch is all or nothing, so a batch that does not fit must leave the shard
// exactly as it was rather than filling it and then failing on the key that
// tipped it over.
func TestFixedRefusesABatchItCannotFit(t *testing.T) {
	e := New(Config{Shards: 1, Resize: Fixed, ExpectedEntries: 10})
	capacity := int(e.Traits().MaxEntries)

	keys := make([]string, capacity+1)
	hs := make([]uint64, len(keys))
	for i := range keys {
		keys[i] = "k" + strconv.Itoa(i)
		hs[i] = e.Hash(keys[i])
	}

	_, err := e.UpdateMany(hs, keys, 0, func(int, engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: "v"}, engine.ActionSet, nil
	}, true)
	if !errors.Is(err, iqkvs.ErrCapacity) {
		t.Fatalf("the oversized batch returned %v, want ErrCapacity", err)
	}
	if got := e.Len(); got != 0 {
		t.Errorf("the refused batch left %d entries behind", got)
	}
}

// Stats is what an operator sees, and for this engine the interesting number is
// how often a shard was rebuilt: that is the tail latency the four strategies
// differ in.
func TestStatsReportRebuilds(t *testing.T) {
	e := New(Config{Shards: 1, Resize: Incremental, ExpectedEntries: 1})

	count2 := 500
	for i := 0; i < count2; i++ {

		key := "k" + strconv.Itoa(i)
		if _, err := e.Update(e.Hash(key), key, 0, set("v")); err != nil {
			t.Fatal(err)
		}

	}

	var s iqkvs.Stats
	e.Stats(&s)
	if s.Resizes == 0 {
		t.Error("five hundred entries into a table sized for one, and no resize was reported")
	}
	if s.IndexBytes == 0 {
		t.Error("the index is reported as costing nothing")
	}
	if s.GCPointersPerEntry != e.Traits().GCPointersPerEntry {
		t.Errorf("Stats reports %v pointers per entry and Traits reports %v",
			s.GCPointersPerEntry, e.Traits().GCPointersPerEntry)
	}
}

func set(value string) engine.UpdateFunc {
	return func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value}, engine.ActionSet, nil
	}
}

func del() engine.UpdateFunc {
	return func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{}, engine.ActionDelete, nil
	}
}
