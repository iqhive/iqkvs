package tiered

import (
	"testing"

	"github.com/iqhive/iqkvs/kvtest"
)

// chainOf is the chain waiting for key in s, newest first.
func chainOf(s *Store, key string) []pendingWrite {
	s.mu.Lock()
	defer s.mu.Unlock()
	w, ok := s.pending[key]
	if !ok {
		return nil
	}
	return w.list()
}

// TestLettingGoMarksTheOldestWriteKept is a key given more writes than it
// keeps, recorded one after another as racing writers record them, past the
// flush a write of a key at its bound makes first.
//
// The oldest is let go and the one before it, now the oldest kept, is marked,
// with the number of the write whose expiry the one let go stood for where
// that is all it let go, and with none once a write was let go that was not
// such a delete, so that a flush that drops every write kept reports a loss
// unless all that was let go was a delete the drop takes away anyway.
func TestLettingGoMarksTheOldestWriteKept(t *testing.T) {
	s := Wrap(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.NewFake(kvtest.FakeOptions{}), WithWriteBack(2))
	s.recordPending("k", pendingWrite{deleted: true, expiryOf: 99})
	s.recordPending("k", pendingWrite{value: []byte("one")})
	s.recordPending("k", pendingWrite{value: []byte("two")})

	chain := chainOf(s, "k")
	switch {
	case len(chain) != 2 || chain[0].n != 2:
		t.Fatalf("the key keeps %d writes, counted %d, want 2", len(chain), chain[0].n)
	case string(chain[0].value) != "two" || string(chain[1].value) != "one":
		t.Fatal("the key does not keep its two newest writes, newest first")
	case !chain[1].shed || chain[1].shedExpiryOf != 99:
		t.Errorf("the oldest write kept is marked %v with %d, want marked with the expiry delete's write, 99",
			chain[1].shed, chain[1].shedExpiryOf)
	}

	s.recordPending("k", pendingWrite{value: []byte("three")})
	chain = chainOf(s, "k")
	switch {
	case len(chain) != 2 || chain[0].n != 2:
		t.Fatalf("the key keeps %d writes, counted %d, want 2", len(chain), chain[0].n)
	case !chain[1].shed || chain[1].shedExpiryOf != 0:
		t.Errorf("the oldest write kept, behind which a write that was not a delete for an expiry was let go, "+
			"is marked %v with %d, want marked with no number", chain[1].shed, chain[1].shedExpiryOf)
	}
}

// TestAMarkForAnExpiryDeleteGoesWithTheDroppedWrite is the flush that drops
// the write a read's delete for an expiry stood for, where the oldest write a
// key keeps let that delete go to stay within the bound.
//
// The delete would have gone with the dropped write, so letting it go lost
// nothing, and the mark is taken away; a mark whose writes let go included
// anything else stays, so that the loss is reported.
func TestAMarkForAnExpiryDeleteGoesWithTheDroppedWrite(t *testing.T) {
	for _, c := range []struct {
		name  string
		of    uint64
		stays bool
	}{
		{name: "AllLetGoWasTheDelete", of: 7},
		{name: "MoreWasLetGo", of: 0, stays: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := Wrap(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.NewFake(kvtest.FakeOptions{}), WithWriteBack(2))
			s.mu.Lock()
			s.pending["k"] = *chained([]pendingWrite{
				{value: []byte("newer"), seq: 9},
				{value: []byte("older"), seq: 8, shed: true, shedExpiryOf: c.of},
			})
			s.mu.Unlock()

			s.written("k", []refusal{{key: "k", w: pendingWrite{seq: 7}}})
			chain := chainOf(s, "k")
			if len(chain) != 2 || chain[0].n != 2 {
				t.Fatalf("the key keeps %d writes, counted %d, want 2", len(chain), chain[0].n)
			}
			if chain[1].shed != c.stays {
				t.Errorf("the mark is %v after the drop of the delete's write, want %v", chain[1].shed, c.stays)
			}
		})
	}
}

// TestWritesAFailedFlushPutsBackGoBehindNewerOnesWithinTheBound is the merge a
// flush that failed to write a key makes of what it took with the writes of
// the key recorded meanwhile, which are newer.
//
// They go behind, as far as the bound allows, and the oldest kept is marked
// for what did not fit. Where the newer writes have already let writes go,
// what the flush took is older still, and goes too.
func TestWritesAFailedFlushPutsBackGoBehindNewerOnesWithinTheBound(t *testing.T) {
	older := *chained([]pendingWrite{{value: []byte("b")}, {value: []byte("a")}})

	merged := chained([]pendingWrite{{value: []byte("c")}}).over(older, 2).list()
	switch {
	case len(merged) != 2 || merged[0].n != 2:
		t.Fatalf("the merge keeps %d writes, counted %d, want 2", len(merged), merged[0].n)
	case string(merged[0].value) != "c" || string(merged[1].value) != "b":
		t.Error("the merge does not keep the newest two, newest first")
	case !merged[1].shed:
		t.Error("the oldest write the merge kept is not marked for the one it let go")
	}

	within3 := chained([]pendingWrite{{value: []byte("c")}}).over(older, 3).list()
	if len(within3) != 3 || within3[0].n != 3 || within3[2].shed {
		t.Errorf("a merge within the bound keeps %d writes, counted %d, marked %v; want 3, 3 and unmarked",
			len(within3), within3[0].n, within3[len(within3)-1].shed)
	}

	shedAlready := chained([]pendingWrite{
		{value: []byte("d")},
		{value: []byte("c"), shed: true, shedExpiryOf: 5},
	}).over(older, 3).list()
	switch {
	case len(shedAlready) != 2:
		t.Fatalf("a merge behind writes that let writes go keeps %d writes, want 2", len(shedAlready))
	case !shedAlready[1].shed || shedAlready[1].shedExpiryOf != 0:
		t.Error("the oldest newer write does not say that more than a delete for an expiry was let go")
	}
}
