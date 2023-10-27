package pages_test

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/pages"
)

// A vector is published with an atomic pointer and read without a lock, so the
// only thing stopping a reader from seeing a half-written page is that a
// written page is never a shared one. This test puts readers on old
// generations while a writer produces new ones, and the race detector fails it
// if a write ever lands in a page a reader can reach. The value comparison
// catches the same bug on a build without -race, one step later.
func TestReadersOfOldGenerationsAreUnaffectedByAWriter(t *testing.T) {
	const (
		seedEntries = 600
		readers     = 8
		writes      = 2000
		rereads     = 40
	)

	var published atomic.Pointer[pages.Vector]
	published.Store(fill(t, newVector(t, 64), seedEntries))

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(stop)

		count := writes
		for i := 0; i < count; i++ {

			v := published.Load()
			var (
				next *pages.Vector
				err  error
			)
			if i%4 == 3 {
				next, _, err = v.Append(entry(uint64(i) + 1_000))
			} else {
				id := pages.ID(i%v.Len()) + 1
				next, err = v.With(id, entry(uint64(i)+2_000_000))
			}
			if err != nil {
				t.Errorf("write %d: %v", i, err)
				return
			}
			published.Store(next)

		}

	}()

	for remaining := readers; remaining > 0; remaining-- {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}

				// Take a generation and record it in full, then read it again
				// and again while the writer moves on. Nothing the writer does
				// may change any of it.
				held := published.Load()
				n := held.Len()
				first := make([]pages.Entry, n+1)
				held.Range(func(id pages.ID, e pages.Entry) bool {
					first[id] = e
					return true
				})

				for remaining2 := rereads; remaining2 > 0; remaining2-- {

					if held.Len() != n {
						t.Errorf("a held generation changed length from %d to %d", n, held.Len())
						return
					}
					for id := 1; id <= n; id++ {
						got, ok := held.Get(pages.ID(id))
						if !ok {
							t.Errorf("a held generation lost entry %d", id)
							return
						}
						if got != first[id] {
							t.Errorf("a held generation's entry %d changed from %+v to %+v: a shared page was written",
								id, first[id], got)
							return
						}
					}

				}

			}
		}()

	}

	wg.Wait()
}

// Two writers deriving from the same generation must both succeed and neither
// may see the other's entry: the pages one of them copied and wrote are pages
// the other never held. That is the copy-on-write property under a race, and it
// is the only thing this test claims. It is not id safety. Both appends are
// told the same id, because an id is the receiver's length plus one, which is
// why the package tells callers to serialise their writers;
// TestSerialisedWritersAreNeverHandedAnIDTwice is what protects that contract.
func TestConcurrentWritersFromOneGenerationDoNotShareTheirPages(t *testing.T) {
	base := fill(t, newVector(t, 64), 200)

	var (
		wg      sync.WaitGroup
		results [2]*pages.Vector
		ids     [2]pages.ID
	)

	count2 := 2
	for i := 0; i < count2; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, err := base.With(7, entry(uint64(i)+90_000))
			if err != nil {
				t.Errorf("writer %d: %v", i, err)
				return
			}
			next, id, err := v.Append(entry(uint64(i) + 91_000))
			if err != nil {
				t.Errorf("writer %d: %v", i, err)
				return
			}
			results[i], ids[i] = next, id
		}()

	}

	wg.Wait()

	if got, _ := base.Get(7); got != entry(6) {
		t.Errorf("the base generation's entry 7 changed to %+v", got)
	}
	if base.Len() != 200 {
		t.Errorf("the base generation grew to %d entries", base.Len())
	}
	for i, v := range results {
		if v == nil {
			t.Fatalf("writer %d produced nothing", i)
		}
		if v.Len() != base.Len()+1 {
			t.Errorf("writer %d produced %d entries, want %d", i, v.Len(), base.Len()+1)
		}
		if got, _ := v.Get(7); got != entry(uint64(i)+90_000) {
			t.Errorf("writer %d sees %+v at id 7, want its own entry", i, got)
		}
		// Read back through the id that writer's own append returned, so that
		// an append writing one slot and naming another fails here.
		got, ok := v.Get(ids[i])
		if !ok || got != entry(uint64(i)+91_000) {
			t.Errorf("writer %d sees %+v ok=%v at id %d, the id its own append returned, want its own entry",
				i, got, ok, ids[i])
		}
	}
}

// appended records an id an append returned together with the entry it was
// returned for, which is what a caller writes into its index.
type appended struct {
	id   pages.ID
	seed uint64
}

// The package's writing protocol is that one writer at a time holds the load,
// the mutation and the publication, because an append is told the id n+1 of the
// generation it derives from and cannot know another writer took it. A caller
// that follows the protocol must be handed a distinct id for every entry it
// appends, and every id it recorded must still name that entry in the
// generation finally published. That is exactly what an index depends on: an id
// handed out twice puts two keys in one payload slot, and a lookup of one then
// returns the other's value.
func TestSerialisedWritersAreNeverHandedAnIDTwice(t *testing.T) {
	const (
		writers = 8
		appends = 200
	)

	var (
		mu        sync.Mutex
		published atomic.Pointer[pages.Vector]
	)
	published.Store(newVector(t, 64))

	// Each writer records into its own slot, so the recording itself adds no
	// synchronisation that the vector would otherwise be getting for free.
	recorded := make([][]appended, writers)
	var wg sync.WaitGroup

	count3 := writers
	for w := 0; w < count3; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()

			count4 := appends
			for i := 0; i < count4; i++ {

				seed := uint64(w*appends + i)

				mu.Lock()
				next, id, err := published.Load().Append(entry(seed))
				if err == nil {
					published.Store(next)
				}
				mu.Unlock()

				if err != nil {
					t.Errorf("writer %d append %d: %v", w, i, err)
					return
				}
				recorded[w] = append(recorded[w], appended{id: id, seed: seed})

			}

		}()

	}

	wg.Wait()

	final := published.Load()
	if want := writers * appends; final.Len() != want {
		t.Fatalf("the published vector holds %d entries, want %d", final.Len(), want)
	}

	owner := make(map[pages.ID]uint64, writers*appends)
	for _, rs := range recorded {
		for _, r := range rs {
			if prev, taken := owner[r.id]; taken {
				t.Fatalf("id %d was handed out for entry %d and again for entry %d: two keys would share one payload slot",
					r.id, prev, r.seed)
			}
			owner[r.id] = r.seed
			if got, ok := final.Get(r.id); !ok || got != entry(r.seed) {
				t.Fatalf("the published vector reads %+v ok=%v at id %d, want %+v, the entry the append that returned that id was given",
					got, ok, r.id, entry(r.seed))
			}
		}
	}
}
