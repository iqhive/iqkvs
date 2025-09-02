package sqlkvtest

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/goutil"
)

// item21Atomic is item 21 (AtomicDeleteMany): an indivisible delete under
// a three-session deletion race, held to linearizability
// unless the store publishes atomic_batch as EmulatedWeak.
//
// One session deletes three families of keys in one call: m keys, absent at
// the start; y keys, present and written by nobody else; and z keys,
// present. Other sessions write each m key and then its z key, one after
// the other or both in one indivisible batch (writePairs), while the delete
// runs. Another reads the y keys in one batch, over and over, until the
// delete returns.
//
//   - The reader sees every y key or none: a delete that is indivisible is
//     never seen half done.
//   - No m key survives while its z key, written after it or with it by the
//     same session, is gone. If the delete took effect before the m write,
//     the z write came after it too and survives; if after the z write, both
//     are gone; if between, the m key is gone. The measured anomaly is the
//     other outcome: a statement that cannot see a key inserted after its
//     snapshot, and follows a key updated after it (PostgreSQL's single
//     DELETE under READ COMMITTED), and equally a delete split into pieces
//     that a writer runs between.
func item21Atomic(t *testing.T, s Subject) {
	st, _ := s.open(t)
	f := iqkvs.FeaturesOf(st)
	ab, ok := f.AtomicBatcher()
	if !ok {
		t.Skip("item 21: the store offers no indivisible batches")
	}
	br, ok := f.BatchReader()
	if !ok {
		t.Skip("item 21: the store offers no batch read to observe the delete with")
	}
	if level := iqkvs.Inspect(st).Support[iqkvs.CapAtomicBatch]; level == iqkvs.EmulatedWeak {
		t.Skip("item 21: the store publishes atomic_batch as EmulatedWeak, whose note allows these outcomes")
	}
	ctx := t.Context()
	n := 200
	if limit := iqkvs.Inspect(st).Limits.MaxBatchOps; limit > 0 && 3*n > limit {
		n = limit / 3
	}
	key := func(family string, round, i int) string { return fmt.Sprintf("item21-%s-%02d-%03d", family, round, i) }
	for round := range 15 {
		all, ys := make([]string, 0, 3*n), make([]string, 0, n)
		for i := range n {
			all = append(all, key("m", round, i), key("y", round, i), key("z", round, i))
			ys = append(ys, key("y", round, i))
			for _, k := range []string{key("y", round, i), key("z", round, i)} {
				if err := st.Set(ctx, k, []byte("before")); err != nil {
					t.Fatal(err)
				}
			}
		}
		var (
			wg      sync.WaitGroup
			deleted atomic.Bool
		)
		start := make(chan struct{})
		goutil.StartGroup(&wg, func() {
			<-start
			defer deleted.Store(true)
			if err := ab.AtomicDeleteMany(ctx, all); err != nil {
				t.Errorf("item 21: round %d: the indivisible delete failed: %v", round, err)
			}
		})
		for _, write := range writePairs(t, st, ab, round, n, key) {
			goutil.StartGroup(&wg, func() {
				<-start
				write()
			})
		}
		goutil.StartGroup(&wg, func() {
			<-start
			for !deleted.Load() {
				results, err := br.GetMany(ctx, ys, nil)
				if err != nil {
					t.Errorf("item 21: round %d: a read beside the delete failed: %v", round, err)
					return
				}
				for _, r := range results[1:] {
					if r.Found != results[0].Found {
						t.Errorf("item 21: round %d: a read saw %s present=%v beside %s present=%v: the delete was seen half done",
							round, results[0].Key, results[0].Found, r.Key, r.Found)
						return
					}
				}
			}
		})
		close(start)
		wg.Wait()
		for i := range n {
			_, m, err := st.Get(ctx, key("m", round, i))
			if err != nil {
				t.Fatal(err)
			}
			_, z, err := st.Get(ctx, key("z", round, i))
			if err != nil {
				t.Fatal(err)
			}
			if m && !z {
				t.Errorf("item 21: round %d: %s, written no later than %s by one session, survived the delete while %s did not",
					round, key("m", round, i), key("z", round, i), key("z", round, i))
			}
		}
	}
	CheckInvariants(t, s, st)
}
