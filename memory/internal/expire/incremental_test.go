package expire_test

import (
	"testing"

	"github.com/iqhive/iqkvs/memory/internal/expire"
)

// The incremental sweeper reports the smallest deadline its pass has seen, and
// a pass can be overtaken by a removal: dropping an entry moves the last entry
// of the list backwards into the vacated slot, which for a slot behind the
// cursor is ground the pass has already walked. Without folding the moved
// entry's deadline in at the moment of the move, the pass can finish having
// never seen the smallest deadline in the list and publish a later one, and a
// caller that sleeps until then sleeps through an expiry: the key stops being
// readable on time, but its memory is held until something else happens to wake
// the sweeper, which on an idle store may be a very long time.
//
// The bound may still be earlier than the true minimum, because a deadline is
// never folded back out when its entry goes. That costs a wasted pass, so this
// test asserts only that the bound is never late.
func TestIncrementalBoundSurvivesARemovalMidPass(t *testing.T) {
	t.Parallel()

	s := expire.NewIncremental()
	now := baseNanos
	held := map[string]int64{
		"a": now + 300*msNanos,
		"b": now + 500*msNanos,
		"c": now + 100*msNanos,
	}
	// Recorded in this order so that the smallest deadline is at the end of the
	// list, which is the entry a removal moves backwards.
	for _, key := range []string{"a", "b", "c"} {
		s.Record(key, held[key])
	}

	onExpire := func(key string) bool {
		t.Errorf("the sweeper offered %q at %d, before any deadline had passed", key, now)
		return false
	}

	// One complete pass, so that what is published afterwards comes from the
	// pass this test disturbs rather than from the deadlines Record folded in.
	s.Step(now, 8, onExpire)

	// A partial pass that walks past the slot "c" is about to be moved into.
	s.Step(now, 2, onExpire)

	s.Forget("a")
	delete(held, "a")

	// The cursor is already at the end of the shortened list, so a single entry
	// of budget is enough to finish the pass and publish the bound it
	// established. A larger budget would run a whole further pass in the same
	// step and republish a corrected bound, hiding what the disturbed pass
	// concluded.
	_, next := s.Step(now, 1, onExpire)

	if next == 0 {
		t.Fatalf("the sweeper reports no next deadline while holding %d", len(held))
	}
	for key, deadline := range held {
		if next > deadline {
			t.Errorf("the sweeper reports next %d, after the deadline %d it still holds for %q: a caller sleeping until then sleeps through it",
				next, deadline, key)
		}
	}
}
