package generic

import (
	"strconv"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
)

// The first expiring write starts the reclamation goroutine only where there is
// something for it to wake for.
//
// [genericStore.SetTTL] told a caller that the first such write starts the
// sweeper goroutine, full stop, and under a strategy that reclaims nothing it
// deliberately does not: there is nothing to wake for, so a goroutine whose only
// job is to wake would be one this package promises not to start. The
// documentation now says which of the two a store is, and this is what holds it
// to that.
//
// It is asserted from inside the package, on the channel the goroutine is
// stopped by, rather than by counting goroutines. A count is a global of the
// whole test binary and would be read against whatever else was winding down;
// the channel exists exactly when the goroutine does.
//
// Both halves are here, because a store that started nothing under either
// strategy would keep the half this test is named for and lose the reclamation
// entirely.
func TestTheFirstExpiringWriteStartsAGoroutineOnlyWhereSomethingReclaims(t *testing.T) {
	for _, name := range append([]string{""}, memory.SweeperStrategies()...) {
		cfg := Config[int]{Memory: memory.Config{
			Expiration: memory.ExpirationConfig{Sweeper: name},
		}}
		if cfg.Validate(memory.EngineStriped) != nil {
			// A strategy this store refuses; see
			// TestEverySweeperStrategyIsHonouredExactlyOrRefusedWithItsReason.
			continue
		}

		label := name
		if label == "" {
			label = "default"
		}
		t.Run(label, func(t *testing.T) {
			s := newStore[string, int](cfg, memory.EngineStriped)
			t.Cleanup(func() { _ = s.Close() })

			if s.sweeperStop != nil {
				t.Fatal("a store that has never held an expiring entry started a sweeper anyway")
			}
			if err := s.SetTTL("k", 1, time.Hour); err != nil {
				t.Fatal(err)
			}

			switch running := s.sweeperStop != nil; {
			case running && !s.reclaimsInBackground:
				t.Errorf("a store running %q started a reclamation goroutine, and it is a strategy "+
					"that reclaims nothing of its own accord", name)
			case !running && s.reclaimsInBackground:
				t.Errorf("a store running %q started no reclamation goroutine, and it is a store "+
					"that reclaims in the background", name)
			}

			// And which of the two this store is, so that the pair above cannot
			// be kept by a store that decided every strategy reclaims nothing.
			if want := name == ""; s.reclaimsInBackground != want {
				t.Errorf("a store running %q reports reclaimsInBackground=%v, and the only named "+
					"strategies this store accepts are the ones that reclaim nothing",
					name, s.reclaimsInBackground)
			}
		})
	}
}

// A refused write is not a sweep pass.
//
// The defect: the escape a capacity bound takes over entries that have expired
// called the whole pass, and the pass finishes by counting one, so every write
// the bound refused and then withdrew moved the count of passes. A bounded
// store under pressure refuses over and over, so the counter came to count
// refused writes and a caller could no longer read from it how often the store
// had actually looked. It was loudest under a strategy that reclaims nothing in
// the background, where the store's own descriptor note promises no pass at all
// and the counter climbed anyway.
//
// What the escape reclaims is still the caller's to see, because those entries
// really did expire and really were given back, so Expired and SweepReclaimed
// must move where the pass count does not. That is the half a fix which simply
// stopped counting would lose.
//
// The bound is what the finding is about. The clock is injected and the
// interval is an hour so that the only thing which can move the counter is the
// write in front of it: at the default interval a background pass would move it
// too and the assertion would be about how long the test took. The resolution
// is exact so that an advance of the clock is an expiry rather than a wait for
// a tick. Everything else is the default.
func TestARefusedWriteIsNotASweepPass(t *testing.T) {
	const (
		bound  = 8
		rounds = 50
	)

	for _, engine := range []memory.EngineKind{memory.EngineCOW, memory.EngineStriped} {
		for _, sweeper := range append([]string{""}, memory.SweeperStrategies()...) {
			cfg := Config[int]{Memory: memory.Config{
				MaxEntries: bound,
				Expiration: memory.ExpirationConfig{
					ClockResolution: -1,
					SweepInterval:   time.Hour,
					Sweeper:         sweeper,
				},
			}}
			if cfg.Validate(engine) != nil {
				// A strategy this store refuses; see
				// TestEverySweeperStrategyIsHonouredExactlyOrRefusedWithItsReason.
				continue
			}

			t.Run(engine.String()+"/"+strategyLabel(sweeper), func(t *testing.T) {
				c := kvtest.NewClock()
				cfg.Memory.Clock = testClock{c}
				s := newStore[string, int](cfg, engine)
				t.Cleanup(func() { _ = s.Close() })

				fill := func(round int) {
					t.Helper()
					for i := range bound {
						key := strconv.Itoa(round*bound + i)
						if err := s.SetTTL(key, i, time.Minute); err != nil {
							t.Fatalf("round %d: %v", round, err)
						}
					}
				}

				// A refusal with nothing expired behind it. It reclaims
				// nothing, so it is a real refusal and must count as neither a
				// pass nor a reclamation.
				fill(0)
				if err := s.Set("beyond", 0); err == nil {
					t.Fatal("a store at its bound with nothing expired took a new key")
				}
				if st := s.Stats(); st.SweepRuns != 0 || st.SweepReclaimed != 0 {
					t.Errorf("a refusal that reclaimed nothing was counted as %d passes and %d "+
						"entries recovered", st.SweepRuns, st.SweepReclaimed)
				}

				// And now the refusal the escape withdraws, round after round,
				// which is what a bounded store under pressure does.
				for round := 1; round <= rounds; round++ {
					c.Advance(time.Hour)
					fill(round)
				}

				st := s.Stats()
				if st.SweepRuns != 0 {
					t.Errorf("writes the bound refused and then withdrew moved the pass count to "+
						"%d, on a store whose background loop has made no pass", st.SweepRuns)
				}
				if st.SweepReclaimed == 0 || st.Expired == 0 {
					t.Errorf("the escape gave entries back and reported %d reclaimed and %d "+
						"expired, so a caller cannot see the turnover it is paying for",
						st.SweepReclaimed, st.Expired)
				}

				// The counter still counts the thing it is named for, so that
				// the assertion above cannot be kept by a counter nothing
				// touches.
				s.Sweep()
				if got := s.Stats().SweepRuns; got != 1 {
					t.Errorf("a sweep by hand left the pass count at %d rather than one, so the "+
						"counter is not counting passes either", got)
				}
			})
		}
	}
}

// strategyLabel names a strategy for a subtest, including the one with no name.
func strategyLabel(sweeper string) string {
	if sweeper == "" {
		return "default"
	}
	return sweeper
}

// A pass allocates nothing, however many shards it walks.
//
// The defect: the callback a pass hands the table was written at the call site,
// so it was a function value the compiler could not prove stayed on the stack
// and it was built afresh for every shard on every pass. Replacing the closure
// literal with a method value changed nothing at all, because a method value is
// a function value too, and two doc comments claimed the cost had gone. The
// callback is bound once now, at construction.
//
// It is asserted as allocations rather than as a duration, because an
// allocation is a discrete event and a duration belongs to the machine it was
// taken on; BenchmarkSweepPass is what times it.
//
// The store runs at the default configuration, which matters here rather than
// being incidental: the default shard count is what turns a cost per shard into
// a cost worth naming, and until something is written with a deadline the
// default interval starts no goroutine whose allocations would be counted
// against this one. Both arms are the pass a store really makes, one before any
// deadline exists and one with deadlines that are still ahead of it.
func TestASweepAllocatesNothingHoweverManyShardsItWalks(t *testing.T) {
	arms := []struct {
		name string
		fill func(t *testing.T, s *genericStore[string, int])
	}{
		{"nothing has a deadline", func(*testing.T, *genericStore[string, int]) {}},
		{"deadlines in the future", func(t *testing.T, s *genericStore[string, int]) {
			t.Helper()
			for i := range 256 {
				if err := s.SetTTL(strconv.Itoa(i), i, time.Hour); err != nil {
					t.Fatal(err)
				}
			}
		}},
	}

	for _, engine := range []memory.EngineKind{memory.EngineCOW, memory.EngineStriped} {
		for _, arm := range arms {
			t.Run(engine.String()+"/"+arm.name, func(t *testing.T) {
				s := newStore[string, int](Config[int]{}, engine)
				t.Cleanup(func() { _ = s.Close() })
				if got := s.tbl.shards(); got < 2 {
					t.Fatalf("the store has %d shard, so a cost per shard would be invisible here",
						got)
				}
				arm.fill(t, s)

				kvtest.AssertAllocs(t, 0, func() { s.Sweep() })
			})
		}
	}
}

// BenchmarkSweepPass times the pass, which is what the background loop makes on
// every tick and what a caller asking for the memory back pays for.
//
// The arm that matters is the one where nothing has expired yet, because that
// is what a store with live deadlines does on every tick for as long as those
// deadlines are ahead of it: it visits every shard, finds nothing, and used to
// build a callback per shard to find it. The reclaiming arm times the walk that
// really removes entries; its refill is outside the timer, and its clock is
// injected so that a round expires exactly when it is told to rather than when
// the machine gets to it.
//
// No figure is quoted here. What a pass costs belongs to the machine it was
// taken on, and expiry reclamation is where it becomes authoritative.
func BenchmarkSweepPass(b *testing.B) {
	const keys = 4096

	for _, engine := range []memory.EngineKind{memory.EngineCOW, memory.EngineStriped} {
		b.Run(engine.String()+"/nothing expired", func(b *testing.B) {
			s := newStore[string, int](Config[int]{}, engine)
			b.Cleanup(func() { _ = s.Close() })
			for i := range keys {
				if err := s.SetTTL(strconv.Itoa(i), i, time.Hour); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				s.Sweep()
			}
		})

		b.Run(engine.String()+"/reclaiming", func(b *testing.B) {
			c := kvtest.NewClock()
			s := newStore[string, int](Config[int]{Memory: memory.Config{
				Clock:      testClock{c},
				Expiration: memory.ExpirationConfig{ClockResolution: -1, SweepInterval: time.Hour},
			}}, engine)
			b.Cleanup(func() { _ = s.Close() })

			b.ReportAllocs()
			b.ResetTimer()
			for round := range b.N {
				b.StopTimer()
				for i := range keys {
					if err := s.SetTTL(strconv.Itoa(round*keys+i), i, time.Minute); err != nil {
						b.Fatal(err)
					}
				}
				c.Advance(time.Hour)
				b.StartTimer()
				s.Sweep()
			}
		})
	}
}
