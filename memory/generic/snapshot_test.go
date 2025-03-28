package generic_test

import (
	"testing"
	"time"

	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory/generic"
)

// A snapshot is a point in time, and the only reason to take one is that later
// writes do not reach it. A view that drifted with the store would be a slower
// way of reading the store.
func TestSnapshotIsUnaffectedByLaterWrites(t *testing.T) {
	s := generic.NewReadMostly[string, point](generic.Config[point]{})
	t.Cleanup(func() { _ = s.Close() })

	for i := range 100 {
		if err := s.Set("k"+string(rune('a'+i%26))+string(rune('a'+i/26)), point{X: int64(i)}); err != nil {
			t.Fatal(err)
		}
	}

	snap := s.Snapshot()
	t.Cleanup(snap.Release)
	before := snap.Len()

	if err := s.Set("added-after", point{X: 1}); err != nil {
		t.Fatal(err)
	}
	s.Delete("kaa")
	if err := s.Set("kba", point{X: 999}); err != nil {
		t.Fatal(err)
	}

	if got := snap.Len(); got != before {
		t.Errorf("the snapshot holds %d entries and held %d when it was taken", got, before)
	}
	if _, ok := snap.Get("added-after"); ok {
		t.Error("a key written after the snapshot was taken is in it")
	}
	if _, ok := snap.Get("kaa"); !ok {
		t.Error("a key deleted after the snapshot was taken has left it")
	}
	if got, _ := snap.Get("kba"); got.X == 999 {
		t.Error("a value overwritten after the snapshot was taken changed in it")
	}

	// And the walk agrees with the lookups.
	var walked int64
	for range snap.All() {
		walked++
	}
	if walked != before {
		t.Errorf("walking the snapshot visited %d entries and it holds %d", walked, before)
	}
}

// An expiry belongs to the entry rather than to the view, so a snapshot does
// not preserve something the store would no longer answer with. A snapshot that
// kept expired entries alive would be a way of reading values a caller asked to
// have gone.
func TestSnapshotDoesNotOutliveAnExpiry(t *testing.T) {
	clock := kvtest.NewClock()
	s := generic.NewReadMostly[string, point](exact[point](clock))
	t.Cleanup(func() { _ = s.Close() })

	if err := s.SetTTL("k", point{X: 1}, time.Minute); err != nil {
		t.Fatal(err)
	}
	snap := s.Snapshot()
	t.Cleanup(snap.Release)

	if _, ok := snap.Get("k"); !ok {
		t.Fatal("the entry was missing from a snapshot taken while it was live")
	}
	clock.Advance(2 * time.Minute)
	if _, ok := snap.Get("k"); ok {
		t.Error("an expired entry was still visible through a snapshot")
	}
	if n := snap.Len(); n != 0 {
		t.Errorf("the snapshot counts %d entries after its only one expired", n)
	}
}

// Release is what stops a snapshot being a memory leak, so a released one must
// be inert rather than merely undefined.
func TestReleasedSnapshotIsEmptyRatherThanUndefined(t *testing.T) {
	s := generic.NewReadMostly[string, point](generic.Config[point]{})
	t.Cleanup(func() { _ = s.Close() })

	if err := s.Set("k", point{X: 1}); err != nil {
		t.Fatal(err)
	}
	snap := s.Snapshot()
	snap.Release()

	if _, ok := snap.Get("k"); ok {
		t.Error("a released snapshot answered a lookup")
	}
	if n := snap.Len(); n != 0 {
		t.Errorf("a released snapshot counts %d entries", n)
	}
	for range snap.All() {
		t.Error("a released snapshot walked something")
	}
	// Releasing twice is not a way to crash a program.
	snap.Release()
}

// The value handed out by a snapshot obeys the store's ownership rules, or a
// caller has one guarantee for a read and another for a read through a view.
func TestSnapshotClonesWhenTheStoreDoes(t *testing.T) {
	cfg := generic.Config[route]{CloneValue: cloneRoute}
	s := generic.NewReadMostly[string, route](cfg)
	t.Cleanup(func() { _ = s.Close() })

	if err := s.Set("k", route{Name: "a", Hops: []string{"one"}}); err != nil {
		t.Fatal(err)
	}
	snap := s.Snapshot()
	t.Cleanup(snap.Release)

	got, _ := snap.Get("k")
	got.Hops[0] = "changed by a reader"
	if again, _ := snap.Get("k"); again.Hops[0] != "one" {
		t.Errorf("a reader's change reached the snapshot: %q", again.Hops[0])
	}
}
