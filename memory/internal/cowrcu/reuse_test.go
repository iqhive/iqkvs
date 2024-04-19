package cowrcu

import (
	"maps"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/iqhive/iqkvs/internal/rcu"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// This is the property the whole design rests on: the storage a reader is
// walking must not be handed back to a writer while the reader can still reach
// it. Nothing outside this package can observe it, because the engine interface
// deliberately hides the ring, so the test reaches into the shard and holds a
// guard by hand. The generation counter is what makes reuse visible: a payload
// that was rebuilt carries the publication number that rebuilt it, so a pinned
// generation whose counter has moved has been reused underneath its reader even
// if its contents happen to look plausible.
func TestAPinnedGenerationIsNotRebuilt(t *testing.T) {
	tbl := New(Config{Shards: 1})
	setForTest(t, tbl, "pinned", "original")

	s := &tbl.shards[0]
	var g rcu.Guard
	pinned := s.ring.Acquire(&g)
	seq := pinned.seq
	want := maps.Clone(pinned.entries)

	// Far more publications than the ring has slots, so every slot is reserved
	// and rebuilt many times over while the guard is held.
	for i := range 200 {
		setForTest(t, tbl, "k"+strconv.Itoa(i), "v")
	}

	if pinned.seq != seq {
		t.Errorf("the pinned generation was rebuilt: its counter went from %d to %d", seq, pinned.seq)
	}
	if !maps.Equal(pinned.entries, want) {
		t.Errorf("the pinned generation now holds %d entries, want %d", len(pinned.entries), len(want))
	}
	s.ring.Release(&g)

	// Once the guard is gone the slot must become available again, or the ring
	// would allocate for ever and the design would save nothing.
	for i := range 200 {
		setForTest(t, tbl, "j"+strconv.Itoa(i), "v")
	}
	if got := tbl.GenerationsAllocated(); got > rcu.Slots {
		t.Errorf("the table allocated %d generations for one shard, want at most %d", got, rcu.Slots)
	}
}

// The same property with the writer on another goroutine, which is where the
// race detector can see it. A rebuild of the pinned generation would be an
// unsynchronised write to a map this goroutine is reading, so -race fails the
// test even in the run where the contents happen to come out equal.
func TestAPinnedGenerationSurvivesAConcurrentWriter(t *testing.T) {
	tbl := New(Config{Shards: 1})
	setForTest(t, tbl, "pinned", "original")

	s := &tbl.shards[0]
	var g rcu.Guard

	pinned := s.ring.Acquire(&g)
	seq := pinned.seq
	want := maps.Clone(pinned.entries)

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range 1000 {
			setForTest(t, tbl, "k"+strconv.Itoa(i), strconv.Itoa(i))
		}
	}()
	<-done

	if pinned.seq != seq {
		t.Errorf("the pinned generation was rebuilt: its counter went from %d to %d", seq, pinned.seq)
	}
	if !maps.Equal(pinned.entries, want) {
		t.Error("the pinned generation's contents changed while a reader held it")
	}
	s.ring.Release(&g)
}

// One writer can always make progress with one generation pinned, because the
// ring keeps three and the writer only ever needs two of them to alternate
// between. If this ever stopped being true the engine would deadlock in
// production the moment an iterator paused, so it is worth asserting rather
// than assuming: the test would hang instead of failing, which is why the
// writer runs on its own goroutine and the assertion is on its completion.
func TestOnePinnedGenerationDoesNotStallTheWriter(t *testing.T) {
	tbl := New(Config{Shards: 1})
	setForTest(t, tbl, "k", "v")

	s := &tbl.shards[0]
	var g rcu.Guard
	s.ring.Acquire(&g)
	defer s.ring.Release(&g)

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range 100 {
			setForTest(t, tbl, "k", strconv.Itoa(i))
		}
	}()
	<-done
}

// Readers that take and drop guards while writers publish must never see a
// generation change underneath them. The counter is read on both sides of the
// work the reader does inside its guard, so a rebuild that the race detector
// somehow missed still shows up as a moved counter.
func TestGuardedReadsSeeOneGenerationThroughout(t *testing.T) {
	const (
		readers = 6
		writers = 3
		rounds  = 300
	)
	tbl := New(Config{Shards: 2})
	for i := range 32 {
		setForTest(t, tbl, "k"+strconv.Itoa(i), "seed")
	}

	var moved atomic.Int64
	var writeWG, readWG sync.WaitGroup
	stop := make(chan struct{})

	for w := range writers {
		writeWG.Add(1)
		go func() {
			defer writeWG.Done()
			for i := range rounds {
				k := "k" + strconv.Itoa((w*rounds+i)%32)
				setForTest(t, tbl, k, strconv.Itoa(i))
			}
		}()
	}
	for range readers {
		readWG.Add(1)
		go func() {
			defer readWG.Done()
			var g rcu.Guard
			for {
				select {
				case <-stop:
					return
				default:
				}
				for i := range tbl.shards {
					s := &tbl.shards[i]
					p := s.ring.Acquire(&g)
					before := p.seq
					n := 0
					for range p.entries {
						n++
					}
					if p.seq != before {
						moved.Add(1)
					}
					s.ring.Release(&g)
				}
			}
		}()
	}

	writeWG.Wait()
	close(stop)
	readWG.Wait()

	if n := moved.Load(); n != 0 {
		t.Errorf("%d guarded read(s) had their generation rebuilt underneath them", n)
	}
}

// setForTest writes one key. It reports through Errorf rather than Fatalf
// because the concurrent tests call it from goroutines that are not the test's
// own, where Fatalf would stop that goroutine and leave a wait group waiting
// for it.
func setForTest(t *testing.T, tbl *Table, key, value string) {
	t.Helper()
	_, err := tbl.Update(tbl.Hash(key), key, 0, func(engine.Record, bool, bool) (engine.Record, engine.Action, error) {
		return engine.Record{Val: value}, engine.ActionSet, nil
	})
	if err != nil {
		t.Errorf("writing %q: %v", key, err)
	}
}
