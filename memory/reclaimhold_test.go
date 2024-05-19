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

// BenchmarkAReclamationOfOneShard times the section a refused write holds a
// shard's reclamation lock for, at two shard sizes.
//
// It is the cost of the walk, which is what a store under pressure pays on
// every refusal that finds something, and what a second reclaimer waits for
// when it arrives at a shard somebody is already inside. The two sizes are the
// whole point: the budget is the same in both arms and one arm holds the shard
// for many times what the other does, because what decides the length of the
// section is how many entries the shard holds and not how many of them the
// budget lets go.
//
// Both arms assert from the inside that they entered the walk and reclaimed
// exactly one entry per operation, so an arm that stopped reclaiming, or that
// reclaimed a backlog it had built up, fails rather than reporting a smaller
// number for a path it was not on.
//
// Not the default configuration, and each departure is the state under
// examination. One shard, so that the whole store is the shard being held. A
// fake clock, because an entry has to fall due between two operations and no
// real clock can be asked for that. A sweep interval of an hour, so that no
// background pass is what reclaims. A budget of one, so that the arms differ in
// nothing but the size of the shard.
//
// No figure is quoted here. What the section costs belongs to the machine it
// was taken on, and expiry reclamation is where it becomes authoritative.
func BenchmarkAReclamationOfOneShard(b *testing.B) {
	ctx := context.Background()

	for _, permanent := range []int{1 << 10, 1 << 16} {
		b.Run(strconv.Itoa(permanent)+"-permanent", func(b *testing.B) {
			fake := clock.NewFake(time.Now())
			s := NewBalanced(Config{
				Shards: 1,
				Clock:  fake,
				Expiration: ExpirationConfig{
					ClockResolution: -1,
					SweepInterval:   time.Hour,
					SweepBudget:     1,
				},
			})
			defer func() {
				if err := s.Close(); err != nil {
					b.Error(err)
				}
			}()
			for i := range permanent {
				if err := s.Set(ctx, "k"+strconv.Itoa(i), []byte("v")); err != nil {
					b.Fatal(err)
				}
			}

			var reclaimed int
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				b.StopTimer()
				if err := s.SetTTL(ctx, "due"+strconv.Itoa(i), []byte("v"), time.Millisecond); err != nil {
					b.Fatal(err)
				}
				fake.Advance(time.Second)
				b.StartTimer()

				n, _ := s.reclaimShard(0, s.clock.NowNanos())
				reclaimed += n
			}
			b.StopTimer()

			if reclaimed != b.N {
				b.Fatalf("%d operations reclaimed %d entries, want one each: this arm is not timing "+
					"a walk that removes an entry", b.N, reclaimed)
			}
		})
	}
}
