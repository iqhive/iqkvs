package clht

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/testhook"
)

// delKey deletes a key and fails the test if the table refuses.
func delKey(t *testing.T, tbl *Table, key string) {
	t.Helper()
	_, err := tbl.Update(tbl.Hash(key), key, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{}, engine.ActionDelete, nil
	})
	if err != nil {
		t.Fatalf("deleting %q: %v", key, err)
	}
}

// A reader still holding the metadata word from before a delete has the key's
// tag already, so it can see a re-created entry the moment the pointer lands.
// If the tag were published separately afterwards, a read that began later
// would miss the entry an earlier read had returned, which no order of the
// writes explains.
func TestAReCreatedKeyDoesNotDisappearAfterItHasBeenRead(t *testing.T) {
	if !testhook.Enabled {
		t.Skip("needs -tags iqkvs_testhooks to park a reader and a writer part way through")
	}
	const key = "k"
	tbl := New(Config{Shards: 1})
	setKey(t, tbl, key, "first")

	stale := testhook.NewBarrier("clht.get.tags")
	defer stale.Close()
	early := make(chan bool, 1)
	go func() {
		_, ok := tbl.Get(tbl.Hash(key), key, 0)
		early <- ok
	}()
	stale.Wait(1)

	delKey(t, tbl, key)
	place := testhook.NewBarrier("clht.place")
	defer place.Close()
	wrote := make(chan struct{})
	go func() {
		defer close(wrote)
		setKey(t, tbl, key, "second")
	}()
	place.Wait(1)

	stale.Release()
	earlyFound := <-early
	_, lateFound := tbl.Get(tbl.Hash(key), key, 0)
	place.Release()
	<-wrote

	if earlyFound && !lateFound {
		t.Error("a read returned the re-created key and a read that began after it did not")
	}
	if r, ok := tbl.Get(tbl.Hash(key), key, 0); !ok || r.Val != "second" {
		t.Errorf("after the write returned, Get gave %q found=%v", r.Val, ok)
	}
}

// The test above needs a build tag, so this one holds the same rule in every
// build: an entry is never reachable through its slot while the slot's tag says
// the slot is empty. The second load of the pointer is what makes the
// observation sound, because an entry is never put back once it is removed, so
// finding it on both sides of the metadata load puts it there during that load.
func TestAnEntryIsNeverInASlotWithoutItsTag(t *testing.T) {
	const (
		key    = "k"
		cycles = 300_000
	)
	tbl := New(Config{Shards: 1})
	g := tbl.cur.Load()
	head := &g.buckets[tbl.Hash(key)&g.mask]

	var (
		stop             atomic.Bool
		sightings, naked atomic.Int64
		wg               sync.WaitGroup
	)
	for range 3 {
		wg.Go(func() {
			for !stop.Load() {
				e := head.slots[0].Load()
				m := head.meta.Load()
				if e == nil || head.slots[0].Load() != e {
					continue
				}
				sightings.Add(1)
				if tagAt(m, 0) == 0 {
					naked.Add(1)
				}
			}
		})
	}
	for range cycles {
		setKey(t, tbl, key, "v")
		delKey(t, tbl, key)
	}
	stop.Store(true)
	wg.Wait()

	if sightings.Load() == 0 {
		t.Fatal("no reader ever caught the entry in its slot, so nothing was tested")
	}
	if n := naked.Load(); n != 0 {
		t.Errorf("%d of %d sightings found the entry in a slot whose tag said it was empty", n, sightings.Load())
	}
}
