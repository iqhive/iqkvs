// Package enginetest exercises any table implementation against the behaviour
// the front end relies on.
//
// The design calls for nineteen table designs to be implemented and
// measured. That only works if each one can be checked against the same
// contract, at the level where the differences live, without going through the
// whole store. A defect found here names the table; the same defect found
// through the front end names the store.
package enginetest

import (
	"errors"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// Factory creates an empty table.
type Factory func(t *testing.T) engine.Engine

// Run checks a table against the contract the front end depends on.
func Run(t *testing.T, newTable Factory) {
	t.Helper()

	t.Run("GetOnEmpty", func(t *testing.T) {
		e := newTable(t)
		if _, ok := e.Get(e.Hash("absent"), "absent", 0); ok {
			t.Error("an empty table returned a record")
		}
	})

	t.Run("SetThenGet", func(t *testing.T) {
		e := newTable(t)
		put(t, e, "k", "v", 0)

		r, ok := e.Get(e.Hash("k"), "k", 0)
		if !ok {
			t.Fatal("a written record was not found")
		}
		if r.Val != "v" {
			t.Errorf("value %q", r.Val)
		}
		if r.Ver == 0 {
			t.Error("the table assigned revision zero, which cannot denote an existing entry")
		}
	})

	t.Run("RevisionsIncreasePerKey", func(t *testing.T) {
		e := newTable(t)
		var previous uint64

		count := 10
		for i := 0; i < count; i++ {

			put(t, e, "k", strconv.Itoa(i), 0)
			r, _ := e.Get(e.Hash("k"), "k", 0)
			if r.Ver <= previous {
				t.Fatalf("revision %d did not increase past %d", r.Ver, previous)
			}
			previous = r.Ver

		}

	})

	t.Run("Delete", func(t *testing.T) {
		e := newTable(t)
		put(t, e, "k", "v", 0)

		res := update(t, e, "k", 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
			return engine.Record{}, engine.ActionDelete, nil
		})
		if !res.PrevFound || res.Prev.Val != "v" {
			t.Errorf("the deletion did not report the previous value: %+v", res)
		}
		if _, ok := e.Get(e.Hash("k"), "k", 0); ok {
			t.Error("the entry survived deletion")
		}
	})

	t.Run("UpdateSeesTheCurrentState", func(t *testing.T) {
		e := newTable(t)

		update(t, e, "k", 0, func(_ engine.Record, found bool) (engine.Record, engine.Action, error) {
			if found {
				t.Error("an absent key was reported as found")
			}
			return engine.Record{Val: "first"}, engine.ActionSet, nil
		})
		update(t, e, "k", 0, func(cur engine.Record, found bool) (engine.Record, engine.Action, error) {
			if !found || cur.Val != "first" {
				t.Errorf("the update saw %q found=%v", cur.Val, found)
			}
			return engine.Record{Val: "second"}, engine.ActionSet, nil
		})
	})

	t.Run("UpdateCanDeclineToChangeAnything", func(t *testing.T) {
		e := newTable(t)
		put(t, e, "k", "v", 0)

		update(t, e, "k", 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
			return engine.Record{Val: "ignored"}, engine.ActionNone, nil
		})
		r, _ := e.Get(e.Hash("k"), "k", 0)
		if r.Val != "v" {
			t.Errorf("a declined update changed the value to %q", r.Val)
		}
	})

	t.Run("UpdateErrorChangesNothing", func(t *testing.T) {
		e := newTable(t)
		put(t, e, "k", "original", 0)

		sentinel := errors.New("refused")
		_, err := e.Update(e.Hash("k"), "k", 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
			return engine.Record{Val: "changed"}, engine.ActionSet, sentinel
		})
		if err == nil {
			t.Fatal("the error was swallowed")
		}
		r, _ := e.Get(e.Hash("k"), "k", 0)
		if r.Val != "original" {
			t.Errorf("a failed update changed the value to %q", r.Val)
		}
	})

	// Expiry is enforced on read and never by writing: a read that deleted
	// would put a write on the read path, which is the one thing the
	// read-dominated engine exists to avoid.
	t.Run("ExpiredEntriesAreInvisibleButNotRemovedByReading", func(t *testing.T) {
		e := newTable(t)
		put(t, e, "k", "v", 1000)

		if _, ok := e.Get(e.Hash("k"), "k", 999); !ok {
			t.Error("the entry was invisible before its expiry")
		}
		if _, ok := e.Get(e.Hash("k"), "k", 1000); ok {
			t.Error("the entry was visible at its expiry")
		}
		if e.Len() != 1 {
			t.Errorf("reading removed the expired entry; Len is %d", e.Len())
		}
	})

	t.Run("ExpiredEntriesLookAbsentToAnUpdate", func(t *testing.T) {
		e := newTable(t)
		put(t, e, "k", "v", 1000)

		update(t, e, "k", 2000, func(_ engine.Record, found bool) (engine.Record, engine.Action, error) {
			if found {
				t.Error("an expired entry was reported as present")
			}
			return engine.Record{Val: "new"}, engine.ActionSet, nil
		})
	})

	t.Run("SweepReclaims", func(t *testing.T) {
		e := newTable(t)
		put(t, e, "expiring", "v", 1000)
		put(t, e, "permanent", "v", 0)

		var reclaimed int
		var expired []string

		count2 := e.Shards()
		for i := 0; i < count2; i++ {

			n, _ := e.SweepShard(i, 2000, 100, func(k string, _ engine.Record) {
				expired = append(expired, k)
			})
			reclaimed += n

		}

		if reclaimed != 1 {
			t.Errorf("swept %d entries, want 1", reclaimed)
		}
		if !slices.Equal(expired, []string{"expiring"}) {
			t.Errorf("expired %v", expired)
		}
		if _, ok := e.Get(e.Hash("permanent"), "permanent", 2000); !ok {
			t.Error("the sweep removed an entry with no expiry")
		}
	})

	t.Run("SweepSkipsShardsWithNothingToDo", func(t *testing.T) {
		e := newTable(t)
		put(t, e, "permanent", "v", 0)

		count3 :=

			// A store with no expiring entries must not pay for the sweeper, which
			// is what the reported next-expiry hint is for.
			e.Shards()
		for i := 0; i < count3; i++ {

			n, next := e.SweepShard(i, 1<<62, 100, nil)
			if n != 0 {
				t.Errorf("shard %d reclaimed %d entries with nothing expiring", i, n)
			}
			if next != 0 {
				t.Errorf("shard %d reported a pending expiry of %d", i, next)
			}

		}

	})

	t.Run("SweepBudgetIsRespected", func(t *testing.T) {
		e := newTable(t)

		count4 := 20
		for i := 0; i < count4; i++ {

			put(t, e, "k"+strconv.Itoa(i), "v", 1000)

		}

		var reclaimed int

		count5 := e.Shards()
		for i := 0; i < count5; i++ {

			n, _ := e.SweepShard(i, 2000, 1, nil)
			if n > 1 {
				t.Errorf("a budget of one reclaimed %d entries", n)
			}
			reclaimed += n

		}

		if reclaimed == 0 {
			t.Error("a budgeted sweep reclaimed nothing at all")
		}
	})

	t.Run("RangeVisitsEveryLiveEntry", func(t *testing.T) {
		e := newTable(t)
		want := []string{"a", "b", "c"}
		for _, k := range want {
			put(t, e, k, k, 0)
		}
		put(t, e, "expired", "v", 1000)

		var got []string
		e.Range(2000, func(k string, r engine.Record) bool {
			got = append(got, k)
			if r.Val != k {
				t.Errorf("%q carried value %q", k, r.Val)
			}
			return true
		})
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Errorf("Range visited %v, want %v", got, want)
		}
	})

	t.Run("RangeStopsWhenAsked", func(t *testing.T) {
		e := newTable(t)

		count6 := 10
		for i := 0; i < count6; i++ {

			put(t, e, "k"+strconv.Itoa(i), "v", 0)

		}

		n := 0
		e.Range(0, func(string, engine.Record) bool {
			n++
			return false
		})
		if n != 1 {
			t.Errorf("Range visited %d entries after being asked to stop", n)
		}
	})

	t.Run("LenAndBytes", func(t *testing.T) {
		e := newTable(t)
		if e.Len() != 0 || e.Bytes() != 0 {
			t.Fatalf("an empty table reports Len=%d Bytes=%d", e.Len(), e.Bytes())
		}

		put(t, e, "key", "value", 0)
		if e.Len() != 1 {
			t.Errorf("Len = %d", e.Len())
		}
		if want := int64(len("key") + len("value")); e.Bytes() != want {
			t.Errorf("Bytes = %d, want %d", e.Bytes(), want)
		}

		// Overwriting changes the size by the difference, not by the whole
		// value: an accounting error here compounds silently over a long run.
		put(t, e, "key", "longer value", 0)
		if want := int64(len("key") + len("longer value")); e.Bytes() != want {
			t.Errorf("after overwriting, Bytes = %d, want %d", e.Bytes(), want)
		}

		update(t, e, "key", 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
			return engine.Record{}, engine.ActionDelete, nil
		})
		if e.Len() != 0 || e.Bytes() != 0 {
			t.Errorf("after deleting everything, Len=%d Bytes=%d", e.Len(), e.Bytes())
		}
	})

	t.Run("Clear", func(t *testing.T) {
		e := newTable(t)

		count7 := 50
		for i := 0; i < count7; i++ {

			put(t, e, "k"+strconv.Itoa(i), "v", 0)

		}

		e.Clear()

		if e.Len() != 0 || e.Bytes() != 0 {
			t.Errorf("after Clear, Len=%d Bytes=%d", e.Len(), e.Bytes())
		}

		count8 :=

			// The counters are not the data. An engine whose Clear zeroed them and
			// kept the entries passed this case for as long as it only checked
			// Len and Bytes, and would then have answered Get and Range with every
			// key it had been told to drop while reporting a length of zero. That
			// mutation was applied to a candidate and the whole suite stayed
			// green, which is why the reads are here.
			50
		for i := 0; i < count8; i++ {

			key := "k" + strconv.Itoa(i)
			if _, ok := e.Get(e.Hash(key), key, 0); ok {
				t.Fatalf("Get(%q) found a key that Clear removed", key)
			}

		}

		seen := 0
		e.Range(0, func(string, engine.Record) bool { seen++; return true })
		if seen != 0 {
			t.Errorf("Range yielded %d entries after Clear", seen)
		}

		put(t, e, "after", "v", 0)
		if _, ok := e.Get(e.Hash("after"), "after", 0); !ok {
			t.Error("the table is unusable after Clear")
		}
	})

	// An entry whose expiry has passed but which no sweep has reached is
	// absent to every operation and still occupying space. The two facts pull
	// in opposite directions, and an engine that accounts for bytes against
	// what a caller can see rather than against what is physically there
	// counts the key a second time on every such overwrite and never gives it
	// back. A store running for a week then reports a size no operation can
	// explain.
	//
	// Deleting one has the same shape and a worse consequence: an engine that
	// skips the removal because the entry looks absent leaves it in the table
	// for the sweeper, and reports it in Len until then.
	t.Run("ExpiredEntriesAreAccountedWhereTheyAre", func(t *testing.T) {
		const expiry = 100
		value := "0123456789"

		t.Run("Overwrite", func(t *testing.T) {
			e := newTable(t)
			update(t, e, "k", 1, func(engine.Record, bool) (engine.Record, engine.Action, error) {
				return engine.Record{Val: value, Exp: expiry}, engine.ActionSet, nil
			})
			wantLen, wantBytes := e.Len(), e.Bytes()

			// Past the expiry, with no sweep in between.
			update(t, e, "k", expiry+1, func(engine.Record, bool) (engine.Record, engine.Action, error) {
				return engine.Record{Val: value}, engine.ActionSet, nil
			})

			if got := e.Len(); got != wantLen {
				t.Errorf("Len = %d after overwriting an expired entry, want %d: "+
					"the entry was counted twice", got, wantLen)
			}
			if got := e.Bytes(); got != wantBytes {
				t.Errorf("Bytes = %d after overwriting an expired entry of the same size, want %d: "+
					"%d bytes were leaked, and they never come back", got, wantBytes, got-wantBytes)
			}
		})

		t.Run("Delete", func(t *testing.T) {
			e := newTable(t)
			update(t, e, "k", 1, func(engine.Record, bool) (engine.Record, engine.Action, error) {
				return engine.Record{Val: value, Exp: expiry}, engine.ActionSet, nil
			})
			update(t, e, "k", expiry+1, func(engine.Record, bool) (engine.Record, engine.Action, error) {
				return engine.Record{}, engine.ActionDelete, nil
			})

			if got := e.Len(); got != 0 {
				t.Errorf("Len = %d after deleting an expired entry, want 0: "+
					"the deletion was skipped because the entry looked absent", got)
			}
			if got := e.Bytes(); got != 0 {
				t.Errorf("Bytes = %d after deleting an expired entry, want 0", got)
			}
		})

		// The same two cases through a batch, because an engine that plans a
		// batch before applying it has a second copy of the lookup and can get
		// one right and the other wrong. Seven engines were fixed on the
		// single-key path while their batch paths kept the defect, and the
		// suite did not notice because it only wrote one key at a time.
		for _, atomicBatch := range []bool{false, true} {
			atomicBatch := atomicBatch
			{
				name := "BatchOverwrite"
				if atomicBatch {
					name = "AtomicBatchOverwrite"
				}
				t.Run(name, func(t *testing.T) {
					e := newTable(t)
					update(t, e, "k", 1, func(engine.Record, bool) (engine.Record, engine.Action, error) {
						return engine.Record{Val: value, Exp: expiry}, engine.ActionSet, nil
					})
					wantLen, wantBytes := e.Len(), e.Bytes()

					if _, err := e.UpdateMany([]uint64{e.Hash("k")}, []string{"k"}, expiry+1,
						func(int, engine.Record, bool) (engine.Record, engine.Action, error) {
							return engine.Record{Val: value}, engine.ActionSet, nil
						}, atomicBatch); err != nil {
						t.Fatal(err)
					}

					if got := e.Len(); got != wantLen {
						t.Errorf("Len = %d after a batch overwrote an expired entry, want %d",
							got, wantLen)
					}
					if got := e.Bytes(); got != wantBytes {
						t.Errorf("Bytes = %d after a batch overwrote an expired entry of the same "+
							"size, want %d: %d bytes were leaked", got, wantBytes, got-wantBytes)
					}
				})

				deleteName := "BatchDelete"
				if atomicBatch {
					deleteName = "AtomicBatchDelete"
				}
				t.Run(deleteName, func(t *testing.T) {
					e := newTable(t)
					update(t, e, "k", 1, func(engine.Record, bool) (engine.Record, engine.Action, error) {
						return engine.Record{Val: value, Exp: expiry}, engine.ActionSet, nil
					})

					if _, err := e.UpdateMany([]uint64{e.Hash("k")}, []string{"k"}, expiry+1,
						func(int, engine.Record, bool) (engine.Record, engine.Action, error) {
							return engine.Record{}, engine.ActionDelete, nil
						}, atomicBatch); err != nil {
						t.Fatal(err)
					}

					if got := e.Len(); got != 0 {
						t.Errorf("Len = %d after a batch deleted an expired entry, want 0: "+
							"the deletion was skipped because the entry looked absent", got)
					}
					if got := e.Bytes(); got != 0 {
						t.Errorf("Bytes = %d after a batch deleted an expired entry, want 0", got)
					}
				})
			}
		}
	})

	t.Run("BatchAppliesEveryKey", func(t *testing.T) {
		e := newTable(t)
		keys := []string{"a", "b", "c"}

		results, err := e.UpdateMany(hashes(e, keys), keys, 0,
			func(i int, _ engine.Record, _ bool) (engine.Record, engine.Action, error) {
				return engine.Record{Val: keys[i]}, engine.ActionSet, nil
			}, true)
		if err != nil {
			t.Fatal(err)
		}
		if len(results) != len(keys) {
			t.Fatalf("got %d results for %d keys", len(results), len(keys))
		}
		for _, k := range keys {
			r, ok := e.Get(e.Hash(k), k, 0)
			if !ok || r.Val != k {
				t.Errorf("%q: %q found=%v", k, r.Val, ok)
			}
		}
	})

	t.Run("RejectedBatchChangesNothing", func(t *testing.T) {
		e := newTable(t)
		put(t, e, "existing", "original", 0)

		keys := []string{"existing", "new"}
		_, err := e.UpdateMany(hashes(e, keys), keys, 0,
			func(i int, _ engine.Record, _ bool) (engine.Record, engine.Action, error) {
				if i == 1 {
					return engine.Record{}, engine.ActionNone, errors.New("refused")
				}
				return engine.Record{Val: "changed"}, engine.ActionSet, nil
			}, true)
		if err == nil {
			t.Fatal("the batch was accepted")
		}
		// Deciding before applying is what makes this hold; applying and
		// unwinding would be visible to a reader in between.
		r, _ := e.Get(e.Hash("existing"), "existing", 0)
		if r.Val != "original" {
			t.Errorf("a rejected batch changed a value to %q", r.Val)
		}
		if _, ok := e.Get(e.Hash("new"), "new", 0); ok {
			t.Error("a rejected batch created a key")
		}
	})

	t.Run("BatchSeesItsOwnEarlierWrites", func(t *testing.T) {
		e := newTable(t)
		keys := []string{"k", "k"}

		_, err := e.UpdateMany(hashes(e, keys), keys, 0,
			func(i int, cur engine.Record, found bool) (engine.Record, engine.Action, error) {
				if i == 1 && (!found || cur.Val != "first") {
					t.Errorf("the second write to the same key saw %q found=%v", cur.Val, found)
				}
				return engine.Record{Val: []string{"first", "second"}[i]}, engine.ActionSet, nil
			}, true)
		if err != nil {
			t.Fatal(err)
		}
		r, _ := e.Get(e.Hash("k"), "k", 0)
		if r.Val != "second" {
			t.Errorf("final value %q", r.Val)
		}
	})

	t.Run("ConcurrentReadsAndWrites", func(t *testing.T) {
		e := newTable(t)
		const (
			writers = 4
			readers = 8
			rounds  = 500
		)

		// Two wait groups, not one. Sharing a group here deadlocks: the readers
		// run until the writers finish, so waiting for the writers on a group
		// that also holds the readers waits for the very signal it must produce.
		var writeWG, readWG sync.WaitGroup
		stop := make(chan struct{})
		var failures atomic.Int64

		count9 := writers
		for w := 0; w < count9; w++ {
			w := w
			writeWG.Add(1)
			go func() {
				defer writeWG.Done()

				count10 := rounds
				for i := 0; i < count10; i++ {
					i := i

					k := "k" + strconv.Itoa((w*rounds+i)%64)
					_, err := e.Update(e.Hash(k), k, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
						return engine.Record{Val: strconv.Itoa(i)}, engine.ActionSet, nil
					})
					if err != nil {
						failures.Add(1)
						return
					}

				}

			}()

		}

		for remaining := readers; remaining > 0; remaining-- {
			readWG.Add(1)
			go func() {
				defer readWG.Done()
				for {
					select {
					case <-stop:
						return
					default:
					}

					count11 := 64
					for i := 0;

					// The value must be whole: a torn read would show a
					// value that was never written.
					i < count11; i++ {

						k := "k" + strconv.Itoa(i)

						if r, ok := e.Get(e.Hash(k), k, 0); ok {
							if _, err := strconv.Atoi(r.Val); err != nil {
								failures.Add(1)
								return
							}
						}

					}

				}
			}()

		}

		writeWG.Wait()
		close(stop)
		readWG.Wait()

		if n := failures.Load(); n != 0 {
			t.Errorf("%d concurrent operation(s) produced a value that was never written or failed", n)
		}
	})

	t.Run("Snapshot", func(t *testing.T) {
		e := newTable(t)
		sn, ok := e.(engine.Snapshotter)
		if !ok {
			t.Skip("this table has no snapshots")
		}
		put(t, e, "k", "original", 0)

		view := sn.Snapshot()
		defer view.Release()

		put(t, e, "k", "changed", 0)
		put(t, e, "added-later", "v", 0)

		// A snapshot is a moment, not a live view. If later writes showed
		// through, it would not be usable for a consistent enumeration.
		r, found := view.Get(e.Hash("k"), "k", 0)
		if !found || r.Val != "original" {
			t.Errorf("the snapshot shows %q found=%v", r.Val, found)
		}
		if _, found := view.Get(e.Hash("added-later"), "added-later", 0); found {
			t.Error("the snapshot shows a key written after it was taken")
		}
		if view.Len() != 1 {
			t.Errorf("the snapshot holds %d entries, want 1", view.Len())
		}
	})
}

func put(t *testing.T, e engine.Engine, key, value string, exp int64) {
	t.Helper()
	_, err := e.Update(e.Hash(key), key, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value, Exp: exp}, engine.ActionSet, nil
	})
	if err != nil {
		t.Fatalf("writing %q: %v", key, err)
	}
}

func update(t *testing.T, e engine.Engine, key string, now int64, fn engine.UpdateFunc) engine.Result {
	t.Helper()
	res, err := e.Update(e.Hash(key), key, now, fn)
	if err != nil {
		t.Fatalf("updating %q: %v", key, err)
	}
	return res
}

func hashes(e engine.Engine, keys []string) []uint64 {
	out := make([]uint64, len(keys))
	for i, k := range keys {
		out[i] = e.Hash(k)
	}
	return out
}
