package dir

import (
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// twoKeysInDifferentShards returns two keys whose shards differ, which is the
// only situation in which a batch takes more than one lock and therefore the
// only situation in which lock ordering exists at all.
func twoKeysInDifferentShards(t *testing.T, tbl *Table) (string, string) {
	t.Helper()

	first := "key-0"
	firstShard := ihash.Shard(tbl.Hash(first), tbl.Shards())
	for i := 1; i < 1000; i++ {
		k := "key-" + strconv.Itoa(i)
		if ihash.Shard(tbl.Hash(k), tbl.Shards()) != firstShard {
			return first, k
		}
	}
	t.Fatalf("no two of a thousand keys landed in different shards of %d", tbl.Shards())
	return "", ""
}

// engine.Engine.UpdateMany promises that an implementation acquires its locks
// in a deterministic order so that two concurrent batches cannot deadlock, and
// lockOrder's sort is the whole of this engine's side of that promise. This is
// the mechanism stated on its own: the same pair of shards, named by a batch in
// either order, must be locked in one order.
//
// It fails instantly if the sort goes; the test below it says why that matters.
func TestBatchLockOrderDoesNotDependOnKeyOrder(t *testing.T) {
	for _, c := range candidates() {
		c := c
		{
			t.Run(c.name, func(t *testing.T) {
				tbl := c.new(Config{Shards: 8})
				a, b := twoKeysInDifferentShards(t, tbl)
				ha, hb := tbl.Hash(a), tbl.Hash(b)

				forward := tbl.lockOrder([]uint64{ha, hb})
				backward := tbl.lockOrder([]uint64{hb, ha})
				if !slices.Equal(forward, backward) {
					t.Fatalf("a batch naming %q then %q locks shards %v, and one naming them the "+
						"other way round locks %v: two such batches can hold what the other needs",
						a, b, forward, backward)
				}
				if !slices.IsSorted(forward) {
					t.Errorf("the lock order %v is not ascending, so it is not derived from the "+
						"shard index and two batches could still disagree", forward)
				}
				// Repeated keys must not add a second acquisition of a lock the
				// batch already holds, which would deadlock a batch against itself.
				if got := tbl.lockOrder([]uint64{ha, hb, ha, hb}); !slices.Equal(got, forward) {
					t.Errorf("a batch naming both keys twice locks %v rather than %v", got, forward)
				}
			})
		}
	}
}

// The contract is a liveness one, so this is the test that actually holds it:
// two goroutines running atomic batches over the same two keys in opposite
// orders, for long enough that any window between the two acquisitions is hit.
// Nothing else in this repository runs two batches at once, so before this test
// the sort in lockOrder could be deleted with every other test in the module
// still passing, and the first caller to write batches like these would hang
// with no failing test to explain it. Against a table with the ordering removed
// this deadlocks within a few hundred iterations and trips the guard below.
func TestConcurrentBatchesInOppositeOrdersDoNotDeadlock(t *testing.T) {
	// Generous, because it is only ever waited out when the test has already
	// failed: a working table finishes both goroutines in well under a second.
	const guard = 20 * time.Second

	for _, c := range candidates() {
		c := c
		{
			t.Run(c.name, func(t *testing.T) {
				tbl := c.new(Config{Shards: 8, SegmentSize: 8})
				a, b := twoKeysInDifferentShards(t, tbl)

				batch := func(keys []string, value string) {
					hs := []uint64{tbl.Hash(keys[0]), tbl.Hash(keys[1])}
					_, err := tbl.UpdateMany(hs, keys, 0,
						func(int, engine.Record, bool) (engine.Record, engine.Action, error) {
							return engine.Record{Val: value}, engine.ActionSet, nil
						}, true)
					if err != nil {
						t.Errorf("batch over %v: %v", keys, err)
					}
				}

				const rounds = 20000
				var wg sync.WaitGroup
				wg.Add(2)
				go func() {
					defer wg.Done()

					count := rounds
					for i := 0; i < count; i++ {

						batch([]string{a, b}, "forward-"+strconv.Itoa(i))

					}

				}()
				go func() {
					defer wg.Done()

					count2 := rounds
					for i := 0; i < count2; i++ {

						batch([]string{b, a}, "backward-"+strconv.Itoa(i))

					}

				}()

				done := make(chan struct{})
				go func() {
					wg.Wait()
					close(done)
				}()
				select {
				case <-done:
				case <-time.After(guard):
					t.Fatalf("two goroutines writing atomic batches over %q and %q in opposite "+
						"orders made no progress for %v: the batch lock order is no longer "+
						"deterministic and each holds a shard the other needs", a, b, guard)
				}

				// The batches were atomic, so whatever ran last wrote both keys,
				// and no interleaving may leave the pair half written.
				ra, oka := tbl.Get(tbl.Hash(a), a, 0)
				rb, okb := tbl.Get(tbl.Hash(b), b, 0)
				if !oka || !okb {
					t.Fatalf("after the batches %q is present=%v and %q is present=%v", a, oka, b, okb)
				}
				if ra.Val != rb.Val {
					t.Errorf("%q holds %q and %q holds %q, but every batch wrote one value to both",
						a, ra.Val, b, rb.Val)
				}
				if got := tbl.Len(); got != 2 {
					t.Errorf("the table holds %d entries after batches over two keys", got)
				}
			})
		}
	}
}
