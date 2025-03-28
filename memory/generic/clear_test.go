package generic_test

import (
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// Clear removes everything the store holds, whether an operation can see it or
// not, and gives back every place under the bound, no more and no fewer.
//
// The store is filled to its bound with one entry whose expiry has passed and
// no sweep has reached, because that entry is invisible to every read and still
// holds a place: a Clear that emptied only what a read can see would leave it
// holding one, and a Clear that emptied the table and not the count would leave
// the store refusing writes it has room for.
func TestClearEmptiesTheStoreAndGivesBackEveryPlace(t *testing.T) {
	const bound = 8
	clock := kvtest.NewClock()
	cfg := exact[point](clock)
	cfg.Memory.MaxEntries = bound
	cfg.Memory.Shards = 4

	bothEngines(t, cfg, func(t *testing.T, s store[point]) {
		if err := s.SetTTL("expiring", point{X: -1}, time.Minute); err != nil {
			t.Fatal(err)
		}
		for i := range bound - 1 {
			if err := s.Set("k"+strconv.Itoa(i), point{X: int64(i)}); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.Set("one too many", point{}); !errors.Is(err, iqkvs.ErrCapacity) {
			t.Fatalf("a write past the bound returned %v, so the store is not full and this case "+
				"proves nothing about the places Clear gives back", err)
		}
		clock.Advance(2 * time.Minute)
		if n := s.Stats().Entries; n != bound {
			t.Fatalf("the store holds %d entries with its expired one unswept, want %d", n, bound)
		}

		s.Clear()

		if n := s.Len(); n != 0 {
			t.Errorf("Len is %d after Clear", n)
		}
		if n := s.Stats().Entries; n != 0 {
			t.Errorf("the store holds %d entries after Clear, counting the one whose expiry had passed", n)
		}
		for i := range bound - 1 {
			if _, ok := s.Get("k" + strconv.Itoa(i)); ok {
				t.Errorf("entry %d of %d survived Clear", i+1, bound-1)
			}
		}
		visited := 0
		for range s.All() {
			visited++
		}
		if visited != 0 {
			t.Errorf("a walk after Clear visited %d entries", visited)
		}

		// Every place is back: the bound's worth of new keys fits, and the one
		// after them does not, so the count Clear left is zero and not below it.
		for i := range bound {
			if err := s.Set("new"+strconv.Itoa(i), point{X: int64(i)}); err != nil {
				t.Fatalf("new key %d of %d was refused after Clear: %v", i+1, bound, err)
			}
		}
		if err := s.Set("new past the bound", point{}); !errors.Is(err, iqkvs.ErrCapacity) {
			t.Errorf("after Clear the store took %d entries and then one more, returning %v: "+
				"Clear gave back more places than the store had", bound, err)
		}
		if n := s.Len(); n != bound {
			t.Errorf("Len is %d after refilling a cleared store with %d keys", n, bound)
		}
	})
}

// A closed store is inert, and Clear is no exception: it neither panics nor
// changes what the store reports.
func TestClearOnAClosedStoreDoesNothing(t *testing.T) {
	bothEngines(t, exact[point](kvtest.NewClock()), func(t *testing.T, s store[point]) {
		if err := s.Set("k", point{X: 1}); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		s.Clear()
		if n := s.Stats().Entries; n != 1 {
			t.Errorf("Clear on a closed store changed the entries it reports from 1 to %d", n)
		}
		if err := s.Set("k", point{X: 2}); !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("a write after Clear on a closed store returned %v, want ErrClosed", err)
		}
	})
}
