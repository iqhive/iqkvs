package rmk

import (
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/arena"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/pages"
)

// Every entry this package writes names bytes its arena holds, because the
// write path builds the references before it appends. The read, walk, rebuild
// and compaction paths check anyway, because the alternative to refusing a
// reference the arena cannot resolve is handing a caller another key's bytes
// as this key's value, or rebuilding a shard around an entry nobody can read.
// A damaged entry is only reachable by damaging one, which is what the tests
// in this file do. Most replace the payload that names one key with one that
// cannot be resolved; one removes an entry's identifier from the order an
// ordered table keeps beside its index, and one case points an index slot at
// a payload the vector does not hold. Each publishes its damage under the shard's writer
// lock, as a write would, and holds the table to refusing it rather than
// misreading it.

// damageKinds are the ways a payload can name bytes it cannot have, each a
// change to a payload the table wrote.
var damageKinds = map[string]func(pages.Entry) pages.Entry{
	// The key's offset is beyond anything a reference can address, so neither
	// the key nor the value can be named at all.
	"a key no reference can address": func(e pages.Entry) pages.Entry {
		e.Off = arena.MaxOffset + 1
		return e
	},
	// The value is longer than a reference can say.
	"a value no reference can address": func(e pages.Entry) pages.Entry {
		e.ValLen = arena.MaxLen + 1
		return e
	},
	// The key resolves and the value runs past the end of the arena.
	"a value beyond the arena": func(e pages.Entry) pages.Entry {
		e.ValLen += 1 << 20
		return e
	},
}

// damage replaces the payload that names key with what change makes of it,
// and publishes the generation that results under the shard's writer lock, as
// a write would.
func damage(t *testing.T, tbl *Table, key string, change func(pages.Entry) pages.Entry) {
	t.Helper()
	h := tbl.Hash(key)
	s := tbl.shardFor(h)
	s.mu.Lock()
	defer s.mu.Unlock()
	g := s.gen.Load()
	st := g.find(h, key)
	if !st.found {
		t.Fatal("the entry to be damaged is not in the table")
	}
	vec, err := g.vec.With(st.id, change(st.e))
	if err != nil {
		t.Fatalf("replacing the payload: %v", err)
	}
	ng := *g
	ng.vec = vec
	s.gen.Store(&ng)
}

// fillDamaged returns a one-shard table holding keys k0 to k9, each with the
// value "value of" and its key, and with k5's payload damaged by change.
func fillDamaged(t *testing.T, ordered bool, change func(pages.Entry) pages.Entry) *Table {
	t.Helper()
	tbl := New(Config{Shards: 1, Ordered: ordered})
	for i := range 10 {
		k := "k" + strconv.Itoa(i)
		put(t, tbl, k, "value of "+k, 0)
	}
	damage(t, tbl, "k5", change)
	return tbl
}

func requireCorrupt(t *testing.T, err error, what string) {
	t.Helper()
	if !errors.Is(err, iqkvs.ErrCorrupt) {
		t.Fatalf("%s returned %v, want an error wrapping ErrCorrupt", what, err)
	}
}

// A damaged entry reads as absent, and a walk of the table passes over it and
// hands back every other entry with its own value, in key order where the
// table keeps one.
func TestADamagedEntryReadsAsAbsentAndAWalkPassesOverIt(t *testing.T) {
	for name, change := range damageKinds {
		for _, ordered := range []bool{false, true} {
			t.Run(name+"/ordered="+strconv.FormatBool(ordered), func(t *testing.T) {
				tbl := fillDamaged(t, ordered, change)

				if _, ok := tbl.Get(tbl.Hash("k5"), "k5", 0); ok {
					t.Error("the damaged entry was read as present")
				}
				var walked []string
				tbl.Range(0, func(key string, r engine.Record) bool {
					if r.Val != "value of "+key {
						t.Errorf("a walk handed back entry %d of the walk with a value that is not its own", len(walked))
					}
					walked = append(walked, key)
					return true
				})
				want := []string{"k0", "k1", "k2", "k3", "k4", "k6", "k7", "k8", "k9"}
				if !ordered {
					slices.Sort(walked)
				}
				if !slices.Equal(walked, want) {
					t.Errorf("a walk visited %d entries, want the %d undamaged ones", len(walked), len(want))
				}
				for _, k := range want {
					if r, ok := tbl.Get(tbl.Hash(k), k, 0); !ok || r.Val != "value of "+k {
						t.Error("an undamaged entry beside the damaged one did not read back")
					}
				}
			})
		}
	}
}

// An ordered insertion whose place is found by passing a damaged entry is
// refused, because a key placed by comparison with bytes nobody can read is a
// key in the wrong place. Refused means nothing changed: nothing is published,
// the arena is rewound, and a batch the insertion was part of is refused whole.
func TestAnOrderedInsertionPastADamagedEntryIsRefused(t *testing.T) {
	tbl := fillDamaged(t, true, damageKinds["a key no reference can address"])
	s := &tbl.shards[0]
	gen, buf := s.gen.Load(), len(s.buf)

	// The search for "k45" among ten keys looks first at the sixth, which is
	// the damaged one.
	_, err := tbl.Update(tbl.Hash("k45"), "k45", 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: "v"}, engine.ActionSet, nil
	})
	requireCorrupt(t, err, "an insertion placed by a damaged entry")
	if s.gen.Load() != gen {
		t.Error("a refused insertion published a generation")
	}
	if len(s.buf) != buf {
		t.Errorf("a refused insertion left %d bytes in the arena that nothing names", len(s.buf)-buf)
	}

	// The same insertion in an atomic batch, behind an overwrite of a key
	// that needs no place: the overwrite is refused with it.
	keys := []string{"k1", "k45"}
	hs := []uint64{tbl.Hash(keys[0]), tbl.Hash(keys[1])}
	_, err = tbl.UpdateMany(hs, keys, 0, func(int, engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: "batched"}, engine.ActionSet, nil
	}, true)
	requireCorrupt(t, err, "an atomic batch holding an insertion placed by a damaged entry")
	if r, ok := tbl.Get(hs[0], keys[0], 0); !ok || r.Val != "value of k1" {
		t.Error("a refused atomic batch changed a key it held")
	}
	if s.gen.Load() != gen || len(s.buf) != buf {
		t.Error("a refused atomic batch published a generation or left bytes in the arena")
	}
}

// Deleting an entry the order does not name is refused rather than leaving an
// order that names one entry fewer than the index, which a walk would then
// disagree with a read about.
func TestDeletingAnEntryTheOrderDoesNotNameIsRefused(t *testing.T) {
	tbl := New(Config{Shards: 1, Ordered: true})
	for i := range 4 {
		put(t, tbl, "k"+strconv.Itoa(i), "v", 0)
	}
	s := &tbl.shards[0]
	func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		g := s.gen.Load()
		st := g.find(tbl.Hash("k2"), "k2")
		ng := *g
		ng.ord = slices.DeleteFunc(slices.Clone(g.ord), func(id uint32) bool { return id == uint32(st.id) })
		s.gen.Store(&ng)
	}()

	_, err := tbl.Update(tbl.Hash("k2"), "k2", 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{}, engine.ActionDelete, nil
	})
	requireCorrupt(t, err, "deleting an entry the order does not name")
	if _, ok := tbl.Get(tbl.Hash("k2"), "k2", 0); !ok {
		t.Error("a refused deletion removed the entry")
	}
}

// An index rebuild hashes every stored key again, so an entry whose key
// cannot be read, or an index slot naming a payload the vector does not hold,
// stops the rebuild with an error rather than leaving that entry out of the
// rebuilt index. The write that needed the rebuild is refused and the entries
// written before it are still there. A compaction hashes the keys it copies
// again too, and is abandoned rather than refused when it meets a key it
// cannot read: see TestACompactionThatMeetsADamagedEntryIsAbandoned.
func TestAnIndexRebuildOverADamagedEntryIsRefused(t *testing.T) {
	for name, spoil := range map[string]func(t *testing.T, tbl *Table){
		"a key that cannot be read": func(t *testing.T, tbl *Table) {
			damage(t, tbl, "k1", damageKinds["a key no reference can address"])
		},
		"a slot naming a payload the vector does not hold": func(t *testing.T, tbl *Table) {
			s := &tbl.shards[0]
			s.mu.Lock()
			defer s.mu.Unlock()
			g := s.gen.Load()
			st := g.find(tbl.Hash("k1"), "k1")
			x := g.idx.clone()
			x.slots[st.pos].id = uint32(g.vec.Len()) + 100
			ng := *g
			ng.idx = x
			s.gen.Store(&ng)
		},
	} {
		t.Run(name, func(t *testing.T) {
			tbl := New(Config{Shards: 1})
			for i := range 3 {
				put(t, tbl, "k"+strconv.Itoa(i), "v", 0)
			}
			spoil(t, tbl)

			// The smallest index has sixteen slots and is rebuilt when a write
			// would fill more than three quarters of them, so the refusal
			// comes within sixteen writes.
			refused := -1
			for i := 3; i < 3+16; i++ {
				k := "k" + strconv.Itoa(i)
				_, err := tbl.Update(tbl.Hash(k), k, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
					return engine.Record{Val: "v"}, engine.ActionSet, nil
				})
				if err != nil {
					requireCorrupt(t, err, "a write whose index rebuild met the damage")
					refused = i
					break
				}
			}
			if refused < 0 {
				t.Fatal("sixteen writes to a sixteen-slot index were all accepted, so the rebuild they " +
					"forced went past the damage")
			}
			if _, ok := tbl.Get(tbl.Hash("k"+strconv.Itoa(refused)), "k"+strconv.Itoa(refused), 0); ok {
				t.Error("the refused write is in the table")
			}
			for i := 3; i < refused; i++ {
				k := "k" + strconv.Itoa(i)
				if _, ok := tbl.Get(tbl.Hash(k), k, 0); !ok {
					t.Error("a write accepted before the refused one is gone")
				}
			}
		})
	}
}

// A compaction that meets a damaged entry is abandoned and the shard is
// published as it was, because compacting around the entry would drop it and
// compacting it in would copy bytes nobody can read. The writes that asked for
// the compaction are not refused: they lose only the reclamation.
func TestACompactionThatMeetsADamagedEntryIsAbandoned(t *testing.T) {
	big := strings.Repeat("x", 4096)
	overwrite := func(t *testing.T, tbl *Table) {
		t.Helper()
		// Enough overwrites of one large value that the waste passes both the
		// byte floor and the live bytes, which is what asks for a compaction.
		for i := range 40 {
			put(t, tbl, "big", big+strconv.Itoa(i), 0)
		}
		if r, ok := tbl.Get(tbl.Hash("big"), "big", 0); !ok || r.Val != big+"39" {
			t.Error("the last overwrite did not read back")
		}
	}

	for _, ordered := range []bool{false, true} {
		// The control: the same writes on an undamaged table do compact, so a
		// damaged table that does not is not compacting because of the damage
		// and not for want of waste.
		t.Run("undamaged/ordered="+strconv.FormatBool(ordered), func(t *testing.T) {
			tbl := New(Config{Shards: 1, Ordered: ordered})
			put(t, tbl, "victim", "v", 0)
			put(t, tbl, "big", big, 0)
			overwrite(t, tbl)
			if n := tbl.shards[0].compactions.Load(); n == 0 {
				t.Fatal("the writes never compacted an undamaged shard, so this test proves nothing")
			}
		})
		for _, name := range []string{"a key no reference can address", "a value beyond the arena"} {
			t.Run(name+"/ordered="+strconv.FormatBool(ordered), func(t *testing.T) {
				tbl := New(Config{Shards: 1, Ordered: ordered})
				put(t, tbl, "victim", "v", 0)
				// Written before the damage, so that the overwrites below
				// replace a value and place no key: an ordered insertion
				// past the damaged entry is refused, which is the test
				// above and not this one.
				put(t, tbl, "big", big, 0)
				damage(t, tbl, "victim", damageKinds[name])
				overwrite(t, tbl)
				if n := tbl.shards[0].compactions.Load(); n != 0 {
					t.Errorf("a shard holding a damaged entry was compacted %d times", n)
				}
			})
		}
	}
}
