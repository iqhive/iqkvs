package dir

import (
	"reflect"
	"strconv"
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// segIdentity returns something that changes when a segment is replaced and does
// not change when it is shared. It is the only way a test can tell a generation
// that shared a segment from one that copied it, and that distinction is the
// entire claim this engine makes over RM-B.
func segIdentity(s segment) uintptr {
	switch v := s.(type) {
	case mapSeg:
		return reflect.ValueOf(v).Pointer()
	case swissSeg:
		return reflect.ValueOf(v.tbl).Pointer()
	default:
		return 0
	}
}

// A write must clone the one segment it touches, clone the directory that points
// at the segments, and share every segment it did not touch with the generation
// before it. A write that copied more than that would be RM-B with an extra
// indirection on the read path, which is worse than RM-B in every respect; a
// write that copied less than that would be modifying a generation a reader may
// still be holding.
func TestAWriteClonesOneSegmentAndSharesTheRest(t *testing.T) {
	for _, build := range []struct {
		name string
		new  func(Config) *Table
	}{
		{"RM-D/map", New},
		{"RM-C/swiss", NewSwiss},
	} {
		build := build
		{
			t.Run(build.name, func(t *testing.T) {
				// One shard, so every write lands in the directory under test, and
				// small segments, so there are many of them to share.
				tbl := build.new(Config{Shards: 1, SegmentSize: 4})

				count := 64
				for i := 0; i < count; i++ {

					write(t, tbl, "key-"+strconv.Itoa(i), "original")

				}

				before := tbl.shards[0].dir.Load()
				if len(before.segs) < 8 {
					t.Fatalf("the directory holds %d segments, which is too few for this test to mean anything",
						len(before.segs))
				}
				identities := make([]uintptr, len(before.segs))
				for i, s := range before.segs {
					identities[i] = segIdentity(s)
					if identities[i] == 0 {
						t.Fatal("a segment has no identity, so this test cannot tell sharing from copying")
					}
				}

				// Overwriting an existing key changes no counter, so the directory
				// cannot double underneath the measurement.
				write(t, tbl, "key-7", "replaced")

				after := tbl.shards[0].dir.Load()
				if len(after.segs) != len(before.segs) {
					t.Fatalf("the directory changed size from %d to %d segments on an overwrite",
						len(before.segs), len(after.segs))
				}
				if reflect.ValueOf(before.segs).Pointer() == reflect.ValueOf(after.segs).Pointer() {
					t.Error("the write published the same directory array it read, so a reader holding the old generation could see it change")
				}

				changed := 0
				for i, s := range after.segs {
					if segIdentity(s) != identities[i] {
						changed++
					}
				}
				if changed != 1 {
					t.Errorf("a one-key write replaced %d of %d segments, want exactly 1",
						changed, len(after.segs))
				}

				// The old generation must still read what it read, which is what
				// sharing is only safe because of.
				r, ok := before.segs[before.index(tbl.Hash("key-7"))].get(tbl.Hash("key-7"), "key-7")
				if !ok || r.Val != "original" {
					t.Errorf("the superseded generation now reads %q found=%v for the overwritten key", r.Val, ok)
				}
			})
		}
	}
}

// A batch that writes several keys into one segment must copy that segment once.
// Copying it per key would be correct and would quietly make a batch cost as
// much as the writes it exists to replace.
func TestABatchClonesEachSegmentOnce(t *testing.T) {
	tbl := New(Config{Shards: 1, SegmentSize: 1024})

	count2 := 16
	for i := 0; i < count2; i++ {

		write(t, tbl, "key-"+strconv.Itoa(i), "original")

	}

	before := tbl.shards[0].dir.Load()
	if len(before.segs) != 1 {
		t.Fatalf("the directory holds %d segments; this test needs every key in one", len(before.segs))
	}
	first := segIdentity(before.segs[0])

	keys := []string{"key-1", "key-2", "key-3", "key-1"}
	hs := make([]uint64, len(keys))
	for i, k := range keys {
		hs[i] = tbl.Hash(k)
	}
	if _, err := tbl.UpdateMany(hs, keys, 0, func(int, engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: "batched"}, engine.ActionSet, nil
	}, true); err != nil {
		t.Fatal(err)
	}

	after := tbl.shards[0].dir.Load()
	if segIdentity(after.segs[0]) == first {
		t.Fatal("the batch published the segment it read rather than a copy of it")
	}
	if segIdentity(before.segs[0]) != first {
		t.Error("the batch replaced the segment inside the generation it read from")
	}
	// Four writes into one segment, and the shard published one generation.
	if got := tbl.shards[0].publications.Load(); got != 17 {
		t.Errorf("the shard has published %d generations, want 17: sixteen writes and one batch", got)
	}
}

func write(t *testing.T, tbl *Table, key, value string) {
	t.Helper()
	_, err := tbl.Update(tbl.Hash(key), key, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value}, engine.ActionSet, nil
	})
	if err != nil {
		t.Fatalf("writing %q: %v", key, err)
	}
}
