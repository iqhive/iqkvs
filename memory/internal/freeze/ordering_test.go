package freeze_test

import (
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/freeze"
)

// The five publication orderings this file exists to hold in place are the
// package's whole correctness argument: the read path, Range and Snapshot each
// load the overlay before the frozen table, and a merge and a Clear each store
// the frozen table before the overlay. Reversing any one of them lets a reader
// that is overtaken by a merge load a frozen table from before the merge and an
// overlay from after it, which is a set of keys the store never held.
//
// An earlier version of these tests wrote a set of constant keys, then churned
// a disjoint set while readers checked only the constant ones. The constant
// keys were folded into the frozen table within the first few writes and never
// entered an overlay again, so the hazard is a key that lives only in the old
// overlay when a merge overtakes the reader, and no such key was ever asserted
// about. All five reversals passed that suite, with and without the race
// detector. The probes below assert the property instead of arranging for it to
// be true: a single writer records, for every key, the sequence number of the
// last write to it that has returned, and a reader that starts after that write
// returned may see that value or a newer one and nothing else.

// writerKeys is the number of keys the ordering probes cycle through. It is
// small so that a key is rewritten often and is therefore usually sitting in an
// overlay, which is where the hazard lives.
const writerKeys = 32

// probeWrites is how many writes an ordering probe drives past its readers.
//
// The window a reversal opens is two statements wide, so a probe finds it by
// volume rather than by arrangement. At this figure every one of the five
// reversals is caught, the weakest of them, Clear's, 175 times over, and the
// strongest tens of thousands. Under -short the probes still exercise every
// path but do not drive enough writes to catch a reversal, which is the trade
// -short is for.
func probeWrites() int {
	if testing.Short() {
		return 20_000
	}
	return 300_000
}

// seqWriter is a single writer over a small keyspace that publishes what it has
// completed, so that a lock-free reader can state a property about it.
//
// The value written to a key is its sequence number as a string, and the
// sequence number is recorded in committed only after the write has returned.
// A read that loads committed and then reads the key is therefore a read that
// began after that write completed, and it must not observe an older value.
type seqWriter struct {
	e         engine.Engine
	keys      []string
	committed []atomic.Int64
}

func newSeqWriter(e engine.Engine, n int) *seqWriter {
	w := &seqWriter{e: e, keys: make([]string, n), committed: make([]atomic.Int64, n)}
	for i := range w.keys {
		w.keys[i] = "seq" + strconv.Itoa(i)
	}
	return w
}

// write performs n writes, cycling through the keyspace.
func (w *seqWriter) write(t *testing.T, n int) {
	t.Helper()
	for seq := 1; seq <= n; seq++ {
		i := seq % len(w.keys)
		k := w.keys[i]
		v := strconv.Itoa(seq)
		_, err := w.e.Update(w.e.Hash(k), k, 0, func(engine.Record, bool) (engine.Record, engine.Action, error) {
			return engine.Record{Val: v}, engine.ActionSet, nil
		})
		if err != nil {
			t.Error(err)
			return
		}
		w.committed[i].Store(int64(seq))
	}
}

// check judges one observation of one key against what had been committed to it
// before the read began.
//
// A key with nothing committed to it yet supports no claim, because the write
// may still be in flight. Otherwise the key must have been found, and the value
// must be the sequence number of that write or of a later one. A value that
// does not parse counts as stale for the same reason a smaller one does: it is
// a value the writer never wrote.
func (w *seqWriter) check(before int64, val string, found bool) (lost, stale bool) {
	if before == 0 {
		return false, false
	}
	if !found {
		return true, false
	}
	got, err := strconv.Atoi(val)
	if err != nil {
		return false, true
	}
	return false, int64(got) < before
}

// A merge must be invisible to a reader that it overtakes. The reader loads the
// overlay and then the frozen table; the merge publishes the frozen table and
// then clears the overlay; and the two orderings together are what let a reader
// caught in the middle still find the key, with a value no older than the last
// write to it that had returned when the read began.
//
// Reversing either ordering breaks this and nothing else, which is why the test
// reads a key it knows the sequence number of rather than a key it knows is
// constant: a constant key is present in the frozen table from the first merge
// onwards, so it survives every reversal and proves nothing.
func TestAMergeNeverHidesAKeyFromAConcurrentReader(t *testing.T) {
	const readers = 8
	writes := probeWrites()

	// One shard concentrates every merge and every reader on the same pair of
	// pointers, which is the arrangement that puts the reader in the window
	// often enough to see it. A small limit merges every few writes.
	e := freeze.New(freeze.Config{Shards: 1, OverlayLimit: 8})
	w := newSeqWriter(e, writerKeys)

	var (
		lost    atomic.Int64
		stale   atomic.Int64
		readWG  sync.WaitGroup
		writeWG sync.WaitGroup
	)
	stop := make(chan struct{})
	writeWG.Add(1)
	go func() { defer writeWG.Done(); w.write(t, writes) }()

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
				for i, k := range w.keys {
					i := i
					{
						before := w.committed[i].Load()
						r, ok := e.Get(e.Hash(k), k, 0)
						l, s := w.check(before, r.Val, ok)
						if l {
							lost.Add(1)
						}
						if s {
							stale.Add(1)
						}
					}
				}
			}
		}()

	}

	writeWG.Wait()
	close(stop)
	readWG.Wait()

	if n := lost.Load(); n != 0 {
		t.Errorf("%d read(s) missed a key whose write had already returned: a merge hid it", n)
	}
	if n := stale.Load(); n != 0 {
		t.Errorf("%d read(s) returned a value older than the last write to return: the reader was overtaken by a merge", n)
	}
}

// The same property for Range, which has the same two-load hazard and one
// extra: a key can be yielded twice if the frozen pass does not skip what the
// overlay pass already yielded.
//
// The old version of this test walked with a set of keys that never left the
// frozen table, so neither loss nor staleness could arise however the loads
// were ordered. This one walks while every key it asserts about is being
// rewritten, and holds Range to the same rule as a read: a key whose write had
// returned before the walk began must be yielded exactly once, with that value
// or a newer one.
func TestRangeSeesEveryKeyExactlyOnceWhileMergesRun(t *testing.T) {
	const readers = 4
	writes := probeWrites()

	e := freeze.New(freeze.Config{Shards: 1, OverlayLimit: 8})
	w := newSeqWriter(e, writerKeys)

	var (
		lost      atomic.Int64
		stale     atomic.Int64
		duplicate atomic.Int64
		readWG    sync.WaitGroup
		writeWG   sync.WaitGroup
	)
	stop := make(chan struct{})
	writeWG.Add(1)
	go func() { defer writeWG.Done(); w.write(t, writes) }()

	for remaining2 := readers; remaining2 > 0; remaining2-- {
		readWG.Add(1)
		go func() {
			defer readWG.Done()
			before := make([]int64, len(w.keys))
			seen := make(map[string]string, len(w.keys))
			count := make(map[string]int, len(w.keys))
			for {
				select {
				case <-stop:
					return
				default:
				}
				for i := range before {
					i := i
					{
						before[i] = w.committed[i].Load()
					}
				}
				clear(seen)
				clear(count)
				e.Range(0, func(k string, r engine.Record) bool {
					seen[k] = r.Val
					count[k]++
					return true
				})
				for i, k := range w.keys {
					v, ok := seen[k]
					l, s := w.check(before[i], v, ok)
					if l {
						lost.Add(1)
					}
					if s {
						stale.Add(1)
					}
					if count[k] > 1 {
						duplicate.Add(1)
					}
				}
			}
		}()

	}

	writeWG.Wait()
	close(stop)
	readWG.Wait()

	if n := lost.Load(); n != 0 {
		t.Errorf("%d walk(s) missed a key whose write had already returned: Range was overtaken by a merge", n)
	}
	if n := stale.Load(); n != 0 {
		t.Errorf("%d walk(s) yielded a value older than the last write to return before the walk began", n)
	}
	if n := duplicate.Load(); n != 0 {
		t.Errorf("%d walk(s) yielded a key twice: the frozen pass did not skip what the overlay pass had yielded", n)
	}
}

// A snapshot is a read like any other, and it loads the same two pointers in
// the same order for the same reason. Nothing tested that: the existing
// snapshot test takes its view while nothing else is running, so the order of
// the two loads cannot matter to it. This one takes views while merges are
// landing and holds each to the rule a read is held to.
func TestASnapshotNeverShowsAValueOlderThanACompletedWrite(t *testing.T) {
	const readers = 8
	writes := probeWrites()

	e := freeze.New(freeze.Config{Shards: 1, OverlayLimit: 8})
	w := newSeqWriter(e, writerKeys)

	var (
		lost    atomic.Int64
		stale   atomic.Int64
		readWG  sync.WaitGroup
		writeWG sync.WaitGroup
	)
	stop := make(chan struct{})
	writeWG.Add(1)
	go func() { defer writeWG.Done(); w.write(t, writes) }()

	for remaining3 := readers; remaining3 > 0; remaining3-- {
		readWG.Add(1)
		go func() {
			defer readWG.Done()
			before := make([]int64, len(w.keys))
			for {
				select {
				case <-stop:
					return
				default:
				}
				for i := range before {
					i := i
					{
						before[i] = w.committed[i].Load()
					}
				}
				view := e.Snapshot()
				for i, k := range w.keys {
					r, found := view.Get(e.Hash(k), k, 0)
					l, s := w.check(before[i], r.Val, found)
					if l {
						lost.Add(1)
					}
					if s {
						stale.Add(1)
					}
				}
				view.Release()
			}
		}()

	}

	writeWG.Wait()
	close(stop)
	readWG.Wait()

	if n := lost.Load(); n != 0 {
		t.Errorf("%d snapshot(s) missed a key whose write had already returned", n)
	}
	if n := stale.Load(); n != 0 {
		t.Errorf("%d snapshot(s) held a value older than the last write to return before the snapshot was taken", n)
	}
}

// Clear empties the frozen table before the overlay, and that order is load
// bearing for exactly one case: a key held in the frozen table with a tombstone
// over it in the overlay. Emptying the overlay first drops the tombstone while
// the frozen entry is still published, so a reader between the two stores finds
// the entry the tombstone was hiding and a deleted key comes back from the
// dead. Nothing tested it, because every existing Clear test clears a table
// nobody is reading.
func TestClearNeverResurrectsATombstonedKey(t *testing.T) {
	const (
		readers = 8
		ghosts  = 16
		limit   = 4
	)
	// A round is a fill, a merge, a deletion and a Clear, so rounds are far
	// more expensive than writes and there are correspondingly fewer of them.
	rounds := probeWrites() / 100

	// Several shards, because Clear walks them one at a time and each shard is
	// a separate chance for a reader to be caught between the two stores.
	e := freeze.New(freeze.Config{Shards: 8, OverlayLimit: limit})

	ghost := func(round, i int) string {
		return "ghost" + strconv.Itoa(round) + "-" + strconv.Itoa(i)
	}

	var (
		buried      atomic.Int64
		resurrected atomic.Int64
		readWG      sync.WaitGroup
		writeWG     sync.WaitGroup
	)
	stop := make(chan struct{})
	writeWG.Add(1)
	go func() {
		defer writeWG.Done()
		for round := 1; round <= rounds; round++ {

			count2 := ghosts
			for i := 0; i <

				// Enough writes to push every shard past the limit, so that the
				// ghosts are in the frozen table and a delete has to tombstone them
				// rather than remove them.
				count2; i++ {

				set(t, e, ghost(round, i), "v")

			}

			count3 := e.Shards() * limit * 2
			for i := 0; i < count3; i++ {

				set(t, e, "filler"+strconv.Itoa(round)+"-"+strconv.Itoa(i), "v")

			}

			count4 := ghosts
			for i := 0; i < count4; i++ {

				del(t, e, ghost(round, i))

			}

			buried.Store(int64(round))
			e.Clear()
		}
	}()

	for remaining4 := readers; remaining4 > 0; remaining4-- {
		readWG.Add(1)
		go func() {
			defer readWG.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				round := int(buried.Load())
				if round == 0 {
					continue
				}

				count5 := ghosts
				for i := 0; i < count5; i++ {

					k := ghost(round, i)
					if _, ok := e.Get(e.Hash(k), k, 0); ok {
						resurrected.Add(1)
					}

				}

			}
		}()

	}

	writeWG.Wait()
	close(stop)
	readWG.Wait()

	if n := resurrected.Load(); n != 0 {
		t.Errorf("%d read(s) found a key that had been deleted before the Clear: the Clear dropped the tombstone while the frozen entry was still published", n)
	}
}
