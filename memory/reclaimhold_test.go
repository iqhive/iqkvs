package memory

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/internal/clock"
)

// The sweep budget bounds how many entries a reclamation removes from a shard.
// It does not bound how many it looks at, and so it does not bound how long the
// shard is held.
//
// The two halves are asserted in one test because the budget is one number and
// what it does and does not do are two claims about it. The first arm gives the
// shard more expired entries than the budget and requires exactly the budget
// back. The second gives it one expired entry among thousands of permanent ones
// and requires that one back: a reclamation that stopped after looking at as
// many entries as it may remove would find it once in as many runs as the shard
// holds entries, so a walk that is bounded by the budget fails this arm and a
// walk that is bounded by the shard passes it.
//
// Four departures from the default configuration, and each of them is the state
// under examination. One shard, because a bound divided over sixty-four of them
// is not the bound the arms are written against. A sweep interval of an hour, so
// that no background pass can be what reclaimed anything. A budget smaller than
// its default, because the default is larger than either arm needs and an arm
// whose budget exceeds its entries says nothing about a budget. And a clock the
// test moves itself, with the resolution set exact, so that the deadlines pass
// at an instant these arms choose rather than at one they wait for.
func TestTheSweepBudgetBoundsWhatAReclamationRemovesAndNotWhatItLooksAt(t *testing.T) {
	ctx := context.Background()

	t.Run("removals are bounded", func(t *testing.T) {
		const (
			bound  = 16
			budget = 4
		)
		fake := clock.NewFake(time.Now())
		s := NewBalanced(Config{
			Shards:     1,
			MaxEntries: bound,
			Clock:      fake,
			Expiration: ExpirationConfig{
				ClockResolution: -1,
				SweepInterval:   time.Hour,
				SweepBudget:     budget,
			},
		})
		defer closeStore(t, s)

		for i := range bound {
			if err := s.SetTTL(ctx, "k"+strconv.Itoa(i), []byte("v"), time.Millisecond); err != nil {
				t.Fatal(err)
			}
		}
		fake.Advance(time.Second)
		if st := s.Stats(); st.Entries != bound {
			t.Fatalf("the store holds %d entries, want %d: something reclaimed them before the "+
				"refusal this arm is about", st.Entries, bound)
		}

		// One refused write, which reclaims for itself and is then admitted.
		if err := s.Set(ctx, "new", []byte("v")); err != nil {
			t.Fatalf("a store whose entries have all expired refused a write: %v", err)
		}
		if got := s.Stats().Expired; got != budget {
			t.Errorf("a reclamation with %d expired entries in the shard and a budget of %d took "+
				"%d of them: the budget is what bounds the removals", bound, budget, got)
		}
	})

	t.Run("what is looked at is not", func(t *testing.T) {
		const (
			permanent = 4096
			budget    = 1
		)
		fake := clock.NewFake(time.Now())
		s := NewBalanced(Config{
			Shards:     1,
			MaxEntries: permanent + 1,
			Clock:      fake,
			Expiration: ExpirationConfig{
				ClockResolution: -1,
				SweepInterval:   time.Hour,
				SweepBudget:     budget,
			},
		})
		defer closeStore(t, s)

		for i := range permanent {
			if err := s.Set(ctx, "k"+strconv.Itoa(i), []byte("v")); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.SetTTL(ctx, "due", []byte("v"), time.Millisecond); err != nil {
			t.Fatal(err)
		}
		fake.Advance(time.Second)

		if err := s.Set(ctx, "new", []byte("v")); err != nil {
			t.Fatalf("a full store with one expired entry among %d permanent ones refused a write: "+
				"%v; the reclamation did not reach the entry", permanent, err)
		}
		if got := s.Stats().Expired; got != 1 {
			t.Errorf("the reclamation took %d entries where one had expired, want 1", got)
		}
	})
}
