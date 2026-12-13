package generic_test

import (
	"errors"
	"iter"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/memory/generic"
)

// point is a value the collector never has to look at.
type point struct{ X, Y int64 }

// route is a value that costs two traced pointers per entry, which is the whole
// hazard this package documents.
type route struct {
	Name string
	Hops []string
}

// clockAdapter lets a controllable test clock drive a store, so that expiry
// tests are exact and immediate rather than slow and occasionally flaky.
type clockAdapter struct{ c *kvtest.Clock }

func (a clockAdapter) Now() time.Time { return a.c.Now() }

// exact returns a configuration whose clock a test drives, with no rounding, so
// that an expiry set at the test's instant is honoured at exactly that instant.
func exact[V any](c *kvtest.Clock) generic.Config[V] {
	return generic.Config[V]{Memory: memory.Config{
		Clock:      clockAdapter{c},
		Expiration: memory.ExpirationConfig{ClockResolution: -1},
	}}
}

// store is everything both engines offer, which is more than the minimum
// [generic.Store] names. Holding it here lets one test body run against both
// engines without an assertion per method.
type store[V any] interface {
	generic.Store[string, V]

	SetTTL(key string, value V, ttl time.Duration) error
	Take(key string) (V, bool)
	Len() int64
	All() iter.Seq2[string, V]
	Clear()
	Sweep()
	Stats() iqkvs.Stats
	Descriptor() generic.Descriptor
}

// bothEngines runs fn against each engine, because the two share every line of
// the store above the table and a property that holds for one and not the other
// is a defect in whichever one is not being read carefully.
func bothEngines[V any](t *testing.T, cfg generic.Config[V], fn func(t *testing.T, s store[V])) {
	t.Helper()
	t.Run("read-mostly", func(t *testing.T) {
		s := generic.NewReadMostly[string, V](cfg)
		t.Cleanup(func() { _ = s.Close() })
		fn(t, s)
	})
	t.Run("balanced", func(t *testing.T) {
		s := generic.NewBalanced[string, V](cfg)
		t.Cleanup(func() { _ = s.Close() })
		fn(t, s)
	})
}

// The three operations the package exists for, on both engines. A typed value
// goes in and the same typed value comes out, with nothing encoded on the way.
func TestGetSetDelete(t *testing.T) {
	bothEngines(t, generic.Config[point]{}, func(t *testing.T, s store[point]) {
		if _, ok := s.Get("absent"); ok {
			t.Error("a key that was never written was reported present")
		}
		if err := s.Set("a", point{X: 1, Y: 2}); err != nil {
			t.Fatal(err)
		}
		got, ok := s.Get("a")
		if !ok || got != (point{X: 1, Y: 2}) {
			t.Fatalf("Get returned (%+v, %v), want ({1 2}, true)", got, ok)
		}
		if err := s.Set("a", point{X: 3}); err != nil {
			t.Fatal(err)
		}
		if got, _ := s.Get("a"); got != (point{X: 3}) {
			t.Errorf("an overwrite left %+v", got)
		}
		s.Delete("a")
		if _, ok := s.Get("a"); ok {
			t.Error("a deleted key was still present")
		}
		// Deleting what is not there is not an error and not a panic.
		s.Delete("a")
	})
}

// Non-string keys are the other half of the point: an integer key is hashed and
// compared as an integer, with no encoding into bytes anywhere.
func TestIntegerKeys(t *testing.T) {
	s := generic.NewBalanced[int64, point](generic.Config[point]{})
	t.Cleanup(func() { _ = s.Close() })

	for i := range int64(1000) {
		if err := s.Set(i, point{X: i}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range int64(1000) {
		got, ok := s.Get(i)
		if !ok || got.X != i {
			t.Fatalf("key %d returned (%+v, %v)", i, got, ok)
		}
	}
	if n := s.Len(); n != 1000 {
		t.Errorf("Len is %d, want 1000", n)
	}
}

// The ownership statement in the documentation, checked in both directions.
// Without CloneValue the store and the caller share whatever a value points at,
// and a caller who does not know that will corrupt their own store.
func TestReferenceSemanticsWithoutCloneValue(t *testing.T) {
	bothEngines(t, generic.Config[route]{}, func(t *testing.T, s store[route]) {
		mine := route{Name: "a", Hops: []string{"one"}}
		if err := s.Set("k", mine); err != nil {
			t.Fatal(err)
		}

		// Into the store: the caller still holds the slice they handed over.
		mine.Hops[0] = "changed by the caller"
		if got, _ := s.Get("k"); got.Hops[0] != "changed by the caller" {
			t.Error("a value shared with the caller did not change with it, " +
				"so the documented reference semantics are not what happens")
		}

		// Out of the store: so does a reader.
		got, _ := s.Get("k")
		got.Hops[0] = "changed by a reader"
		if again, _ := s.Get("k"); again.Hops[0] != "changed by a reader" {
			t.Error("a value handed to a reader did not change with them")
		}
	})
}

// CloneValue is how that ownership is restored, and it has to hold on both
// sides: a clone only on the way in leaves every reader holding the store's own
// value.
func TestCloneValueRestoresOwnership(t *testing.T) {
	cfg := generic.Config[route]{CloneValue: cloneRoute}
	bothEngines(t, cfg, func(t *testing.T, s store[route]) {
		mine := route{Name: "a", Hops: []string{"one"}}
		if err := s.Set("k", mine); err != nil {
			t.Fatal(err)
		}

		mine.Hops[0] = "changed by the caller"
		got, _ := s.Get("k")
		if got.Hops[0] != "one" {
			t.Errorf("the caller's later change reached the store: %q", got.Hops[0])
		}

		got.Hops[0] = "changed by a reader"
		again, _ := s.Get("k")
		if again.Hops[0] != "one" {
			t.Errorf("a reader's change reached the store: %q", again.Hops[0])
		}
	})
}

func cloneRoute(r route) route {
	return route{Name: r.Name, Hops: slices.Clone(r.Hops)}
}

// The count in the documentation: two calls per round trip, not one. A caller
// paying for a deep copy is entitled to know how often it is called.
func TestCloneValueIsCalledOnceEachWay(t *testing.T) {
	calls := 0
	cfg := generic.Config[route]{CloneValue: func(r route) route {
		calls++
		return cloneRoute(r)
	}}

	s := generic.NewReadMostly[string, route](cfg)
	t.Cleanup(func() { _ = s.Close() })

	if err := s.Set("k", route{Name: "a"}); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("Set made %d clones, want 1", calls)
	}
	s.Get("k")
	if calls != 2 {
		t.Fatalf("Set and Get made %d clones between them, want 2", calls)
	}
	s.Get("absent")
	if calls != 2 {
		t.Errorf("a miss cloned something: %d clones", calls)
	}
	for range s.All() {
	}
	if calls != 3 {
		t.Errorf("a walk of one entry made %d clones in total, want 3", calls)
	}
}

// The learning this package inherits, and the one it would be easiest to get
// wrong: an entry whose expiry has passed and which no sweep has reached is
// absent to every operation and is still occupying space. Both halves matter,
// and they are answered by different methods on purpose.
func TestExpiredEntryIsInvisibleAndStillOccupiesItsSlot(t *testing.T) {
	clock := kvtest.NewClock()
	bothEngines(t, exact[point](clock), func(t *testing.T, s store[point]) {
		if err := s.SetTTL("k", point{X: 1}, time.Minute); err != nil {
			t.Fatal(err)
		}
		clock.Advance(2 * time.Minute)

		if _, ok := s.Get("k"); ok {
			t.Error("an expired entry was visible to Get")
		}
		if n := s.Len(); n != 0 {
			t.Errorf("Len counted %d expired entries, and an expired entry is not there", n)
		}
		if n := s.Stats().Entries; n != 1 {
			t.Errorf("Stats reported %d entries, and the expired one is still occupying a slot", n)
		}

		s.Sweep()
		if n := s.Stats().Entries; n != 0 {
			t.Errorf("a sweep left %d slots occupied", n)
		}
		if st := s.Stats(); st.Expired != 1 || st.SweepReclaimed != 1 {
			t.Errorf("a reclaimed entry was counted as %d expired and %d reclaimed, want 1 and 1",
				st.Expired, st.SweepReclaimed)
		}
	})
}

// A walk is one of the operations an expired entry is absent to: it passes
// over the entry no sweep has reached and hands back the live one beside it.
func TestAWalkPassesOverAnExpiredEntry(t *testing.T) {
	clock := kvtest.NewClock()
	cfg := exact[point](clock)
	// An hourly sweep, so that the expired entry is still there to be walked.
	cfg.Memory.Expiration.SweepInterval = time.Hour
	bothEngines(t, cfg, func(t *testing.T, s store[point]) {
		if err := s.SetTTL("gone", point{X: 1}, time.Minute); err != nil {
			t.Fatal(err)
		}
		if err := s.Set("kept", point{X: 2}); err != nil {
			t.Fatal(err)
		}
		clock.Advance(2 * time.Minute)
		if n := s.Stats().Entries; n != 2 {
			t.Fatalf("%d slots are occupied, not two, so the walk below would not meet the expired entry", n)
		}

		walked := 0
		for k, v := range s.All() {
			walked++
			if k != "kept" || v.X != 2 {
				t.Error("a walk handed back an entry other than the live one")
			}
		}
		if walked != 1 {
			t.Errorf("a walk handed back %d entries, want the one live entry", walked)
		}
	})
}

// The same distinction seen from the capacity bound. A slot an expired entry
// still holds is a slot, and both of the writes that meet it are admitted: the
// one that rewrites the key already in the slot, because it needs no room it
// does not already have, and the one that brings a new key, because a bound
// about to refuse gives the slot back first rather than keeping it for ever.
//
// The two need a store each. The second write reclaims the slot the first one
// rewrites, so run against one store the pair would only ever say which of them
// went first.
func TestCapacityIsKeptAgainstWhatIsPhysicallyThere(t *testing.T) {
	clock := kvtest.NewClock()
	cfg := exact[point](clock)
	cfg.Memory.MaxEntries = 1

	fill := func(t *testing.T, s store[point]) {
		t.Helper()
		if err := s.SetTTL("held", point{X: 1}, time.Minute); err != nil {
			t.Fatal(err)
		}
		clock.Advance(2 * time.Minute)
		if n := s.Stats().Entries; n != 1 {
			t.Fatalf("the expired entry is not occupying its slot, so nothing below is about a "+
				"bound at all: %d slots", n)
		}
	}

	t.Run("the key in the slot may be rewritten", func(t *testing.T) {
		bothEngines(t, cfg, func(t *testing.T, s store[point]) {
			fill(t, s)

			if err := s.Set("held", point{X: 3}); err != nil {
				t.Errorf("rewriting the key that holds the slot was refused: %v", err)
			}
			if got, ok := s.Get("held"); !ok || got.X != 3 {
				t.Errorf("the rewrite left (%+v, %v)", got, ok)
			}
			if n := s.Stats().Entries; n != 1 {
				t.Errorf("rewriting an expired entry counted the key twice: %d slots", n)
			}
		})
	})

	t.Run("a new key takes the slot the expired entry was holding", func(t *testing.T) {
		bothEngines(t, cfg, func(t *testing.T, s store[point]) {
			fill(t, s)

			if err := s.Set("another", point{X: 2}); err != nil {
				t.Errorf("a store whose only entry has expired refused a new key: %v", err)
			}
			if got, ok := s.Get("another"); !ok || got.X != 2 {
				t.Errorf("the write that the bound admitted left (%+v, %v)", got, ok)
			}
			if _, ok := s.Get("held"); ok {
				t.Error("the expired entry came back, so the slot was not the one that was reused")
			}
			if n := s.Stats().Entries; n != 1 {
				t.Errorf("the store holds %d slots under a bound of 1", n)
			}
			// The refusal was withdrawn rather than counted, because a caller
			// that was served was not rejected.
			if r := s.Stats().Rejected; r != 0 {
				t.Errorf("the store counted %d rejections and refused nothing", r)
			}
		})
	})

	t.Run("and a slot genuinely returned still fits a new key", func(t *testing.T) {
		bothEngines(t, cfg, func(t *testing.T, s store[point]) {
			if err := s.Set("held", point{X: 1}); err != nil {
				t.Fatal(err)
			}
			s.Delete("held")
			if err := s.Set("another", point{X: 2}); err != nil {
				t.Errorf("the store was still full after its only entry was deleted: %v", err)
			}
		})
	})
}

// A rejected write disturbs nothing: the caller is told, and what is stored is
// what was stored before.
func TestCapacityRejectionLeavesTheStoreAlone(t *testing.T) {
	cfg := generic.Config[point]{Memory: memory.Config{MaxEntries: 2}}
	bothEngines(t, cfg, func(t *testing.T, s store[point]) {
		for i := range 2 {
			if err := s.Set("k"+strconv.Itoa(i), point{X: int64(i)}); err != nil {
				t.Fatal(err)
			}
		}
		err := s.Set("k2", point{X: 2})
		if !errors.Is(err, iqkvs.ErrCapacity) {
			t.Fatalf("a write past the bound returned %v, want ErrCapacity", err)
		}
		var opErr *iqkvs.OpError
		if !errors.As(err, &opErr) || opErr.Kind != iqkvs.KindCapacity {
			t.Errorf("the rejection was not reported as a capacity OpError: %v", err)
		}
		if _, ok := s.Get("k2"); ok {
			t.Error("the rejected key was stored anyway")
		}
		for i := range 2 {
			if got, ok := s.Get("k" + strconv.Itoa(i)); !ok || got.X != int64(i) {
				t.Errorf("the rejection disturbed k%d: (%+v, %v)", i, got, ok)
			}
		}
		stats := s.Stats()
		if stats.Rejected != 1 {
			t.Errorf("the store counted %d rejections, want 1", stats.Rejected)
		}
	})
}

// Deleting an entry whose expiry has passed must free the slot it holds. The
// caller is told the key was not there, because it was not; the slot is
// returned, because it was.
func TestDeletingAnExpiredEntryFreesItsSlot(t *testing.T) {
	clock := kvtest.NewClock()
	bothEngines(t, exact[point](clock), func(t *testing.T, s store[point]) {
		if err := s.SetTTL("k", point{X: 1}, time.Minute); err != nil {
			t.Fatal(err)
		}
		clock.Advance(2 * time.Minute)

		if v, ok := s.Take("k"); ok {
			t.Errorf("Take reported an expired entry as present, returning %+v", v)
		}
		if n := s.Stats().Entries; n != 0 {
			t.Errorf("removing an expired entry left %d slots occupied", n)
		}
	})
}

// Take is the one read-modify-write here: it returns what it removed.
func TestTakeReturnsWhatItRemoved(t *testing.T) {
	bothEngines(t, generic.Config[point]{}, func(t *testing.T, s store[point]) {
		if _, ok := s.Take("absent"); ok {
			t.Error("Take reported a key that was never there")
		}
		if err := s.Set("k", point{X: 7}); err != nil {
			t.Fatal(err)
		}
		got, ok := s.Take("k")
		if !ok || got.X != 7 {
			t.Fatalf("Take returned (%+v, %v), want ({7 0}, true)", got, ok)
		}
		if _, ok := s.Get("k"); ok {
			t.Error("Take left the entry behind")
		}
		if _, ok := s.Take("k"); ok {
			t.Error("Take removed the same entry twice")
		}
	})
}

// An expiry set through a coarse clock rounds up, never down, so a value never
// disappears before the caller asked. That is the property that makes the cheap
// clock safe to use, and it is only visible at a resolution coarser than the
// time-to-live.
func TestExpiryRoundsUpNeverDown(t *testing.T) {
	const resolution = 10 * time.Millisecond

	clock := kvtest.NewClock()
	cfg := generic.Config[point]{Memory: memory.Config{
		Clock:      clockAdapter{clock},
		Expiration: memory.ExpirationConfig{ClockResolution: resolution},
	}}

	s := generic.NewReadMostly[string, point](cfg)
	t.Cleanup(func() { _ = s.Close() })

	// 22ms rounds up to a 30ms deadline; rounding down or truncating would give
	// 20ms, which the advance below passes.
	if err := s.SetTTL("rounded-up", point{X: 1}, 22*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	// 20ms is two whole ticks, so it lands on the same deadline whichever way
	// the rounding goes. Its disappearance is therefore evidence about the
	// clock rather than about the rounding, which is what makes it usable as
	// the signal that the coarse clock has caught up with the test's.
	if err := s.SetTTL("caught-up", point{X: 2}, 2*resolution); err != nil {
		t.Fatal(err)
	}

	clock.Advance(25 * time.Millisecond)
	waitFor(t, func() bool {
		_, ok := s.Get("caught-up")
		return !ok
	}, "the coarse clock never observed the time the test moved it to")

	if _, ok := s.Get("rounded-up"); !ok {
		t.Error("an entry whose expiry was rounded down disappeared before the caller asked")
	}
}

// The promise the parent package makes and this one inherits: a store that
// never sets an expiry starts nothing in the background, and Close leaves
// nothing running.
//
// Only goroutines this package starts are counted, for the reason the parent
// package's test of the same name gives.
func TestNoGoroutineUntilExpiryIsUsed(t *testing.T) {
	settle()
	waitFor(t, func() bool { return startedHere() == 0 },
		"goroutines an earlier test started are still running")

	s := generic.NewReadMostly[string, point](generic.Config[point]{})
	for i := range 100 {
		if err := s.Set("k"+strconv.Itoa(i), point{X: int64(i)}); err != nil {
			t.Fatal(err)
		}
		s.Get("k" + strconv.Itoa(i))
	}
	if started := startedHere(); started != 0 {
		t.Errorf("a store with no expiring entries started %d goroutine(s)", started)
	}

	if err := s.SetTTL("expiring", point{X: 1}, time.Minute); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return startedHere() > 0 },
		"no reclamation goroutine was started after an expiring write")

	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return startedHere() == 0 },
		"Close left a goroutine running")
}

func waitFor(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if !cond() {
		t.Error(msg)
	}
}

// A closed store is inert rather than dangerous: reads report absence, writes
// say why they failed, and closing twice is not an error.
func TestClosedStoreIsInert(t *testing.T) {
	bothEngines(t, generic.Config[point]{}, func(t *testing.T, s store[point]) {
		if err := s.Set("k", point{X: 1}); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if _, ok := s.Get("k"); ok {
			t.Error("a closed store answered a read")
		}
		if err := s.Set("k", point{X: 2}); !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("a write to a closed store returned %v, want ErrClosed", err)
		}
		s.Delete("k")
		if err := s.Close(); err != nil {
			t.Errorf("closing twice returned %v", err)
		}
	})
}
