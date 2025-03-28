package generic

import (
	"math"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/internal/clock"

	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/memory/internal/memstats"
)

// MaxEntries is a bound, and a bound that holds only while one goroutine is
// writing is not a bound at all.
//
// The defect this protects against read the occupancy inside the table's
// critical section and incremented it after the lock had been released, so the
// check and the claim were two separate events with a window between them.
// Every writer that reached that window while the store was one short of full
// saw the same room and all of them took it, and the store then held more
// entries than the caller had said it could.
func TestMaxEntriesHoldsWhenWritersRace(t *testing.T) {
	const (
		bound   = 8
		writers = 64
		rounds  = 25
	)
	for _, engine := range []memory.EngineKind{memory.EngineCOW, memory.EngineStriped} {
		t.Run(engine.String(), func(t *testing.T) {
			for round := range rounds {
				cfg := Config[int]{Memory: memory.Config{Shards: 4, MaxEntries: bound}}
				s := newStore[string, int](cfg, engine)

				// Every writer takes a key of its own, so a write that is
				// admitted is a slot that is taken, and they are released
				// together so that they collide rather than queue.
				var accepted atomic.Int64
				start := make(chan struct{})
				var wg sync.WaitGroup
				for w := range writers {
					wg.Add(1)
					go func() {
						defer wg.Done()
						<-start
						if err := s.Set("k"+strconv.Itoa(w), w); err == nil {
							accepted.Add(1)
						}
					}()
				}
				close(start)
				wg.Wait()

				if n := accepted.Load(); n > bound {
					t.Fatalf("round %d: %d writers of %d were admitted to a store bounded at %d",
						round, n, writers, bound)
				}
				if n := s.tbl.occupied(); n > bound {
					t.Fatalf("round %d: the table holds %d entries under a bound of %d", round, n, bound)
				}
				// A fix that admits the right number by leaking claims would
				// pass the two checks above and refuse writes for ever after.
				if got, want := s.occupied.Load(), s.tbl.occupied(); got != want {
					t.Fatalf("round %d: the store counts %d slots and the table holds %d", round, got, want)
				}
				_ = s.Close()
			}
		})
	}
}

// A bound counts slots, and a write that takes no slot must not consume one.
//
// Two kinds of write take no slot: one that is refused, and one that lands on a
// key that is already there. This is here because of the shape the fix above
// could plausibly have taken. A claim made before the write rather than in the
// same breath as the decision has to be handed back on both of those paths, and
// a fix that forgot would still keep the bound, still pass every test that
// counts entries, and quietly shrink the store by one slot for every overwrite
// until it refused everything.
func TestAWriteThatNeedsNoSlotDoesNotConsumeOne(t *testing.T) {
	for _, engine := range []memory.EngineKind{memory.EngineCOW, memory.EngineStriped} {
		t.Run(engine.String(), func(t *testing.T) {
			const bound = 4
			cfg := Config[int]{Memory: memory.Config{Shards: 4, MaxEntries: bound}}
			s := newStore[string, int](cfg, engine)
			t.Cleanup(func() { _ = s.Close() })

			for i := range 2 {
				if err := s.Set("k"+strconv.Itoa(i), i); err != nil {
					t.Fatal(err)
				}
			}
			// Fifty overwrites, with the store well short of its bound, so
			// that a slot consumed by each of them is fifty slots gone.
			for i := range 50 {
				if err := s.Set("k0", i); err != nil {
					t.Fatalf("overwriting an existing key was refused after %d rewrites: %v", i, err)
				}
			}
			if got, want := s.occupied.Load(), s.tbl.occupied(); got != want {
				t.Errorf("after fifty overwrites the store counts %d slots and the table holds %d", got, want)
			}
			if n := s.Len(); n != 2 {
				t.Errorf("fifty overwrites of one of two keys left %d entries", n)
			}

			// The two slots that were never taken are still there to take.
			for i := 2; i < bound; i++ {
				if err := s.Set("k"+strconv.Itoa(i), i); err != nil {
					t.Fatalf("the store was full at %d entries under a bound of %d: %v", i, bound, err)
				}
			}
			// Twenty refusals, so that a slot consumed by each of them would
			// be a store that stays refused after room is made.
			for range 20 {
				if err := s.Set("beyond", 0); err == nil {
					t.Fatal("a write past the bound was accepted")
				}
			}
			if got, want := s.occupied.Load(), s.tbl.occupied(); got != want {
				t.Errorf("after twenty refusals the store counts %d slots and the table holds %d", got, want)
			}
			s.Delete("k0")
			if err := s.Set("beyond", 0); err != nil {
				t.Errorf("the store was still full after a deletion made room: %v", err)
			}
		})
	}
}

// A time-to-live that reaches past what a signed nanosecond count can hold must
// not wrap.
//
// The defect this protects against added the duration to the current time and
// let the sum overflow, which put the deadline before the epoch. The entry was
// therefore already expired the instant it was written: the call returned
// success, the write was counted as a set, and no read could ever see the
// value. A store that accepts a write and hides it is worse than one that
// refuses it.
func TestAFarFutureExpiryDoesNotWrapIntoThePast(t *testing.T) {
	// Both clock resolutions, because there are two places this arithmetic can
	// overflow and a precise clock only reaches one of them: rounding the
	// duration up to the resolution, and adding the duration to the current
	// time.
	resolutions := []struct {
		name string
		res  time.Duration
	}{
		{"precise", -1},
		{"coarse", time.Millisecond},
	}
	for _, engine := range []memory.EngineKind{memory.EngineCOW, memory.EngineStriped} {
		for _, r := range resolutions {
			t.Run(engine.String()+"/"+r.name, func(t *testing.T) {
				clock := kvtest.NewClock()
				cfg := Config[int]{Memory: memory.Config{
					Shards: 4,
					Clock:  testClock{clock},
					Expiration: memory.ExpirationConfig{
						ClockResolution: r.res,
						SweepInterval:   time.Hour,
					},
				}}
				s := newStore[string, int](cfg, engine)
				t.Cleanup(func() { _ = s.Close() })

				// The longest duration there is, which as a deadline lands two
				// hundred and ninety-two years past whatever the clock says.
				if err := s.SetTTL("far", 7, time.Duration(math.MaxInt64)); err != nil {
					t.Fatalf("the longest time-to-live there is was refused: %v", err)
				}
				if got, ok := s.Get("far"); !ok || got != 7 {
					t.Fatalf("an entry written with the longest time-to-live reads back as (%d, %v)", got, ok)
				}
				if n := s.Len(); n != 1 {
					t.Errorf("the store counts %d visible entries and holds one", n)
				}

				// A sweep must not reclaim it either: the accounting has to
				// agree with the reads about what is there.
				s.Sweep()
				if _, ok := s.Get("far"); !ok {
					t.Error("a sweep reclaimed an entry whose expiry is centuries away")
				}
				if st := s.Stats(); st.Expired != 0 || st.Entries != 1 {
					t.Errorf("the store counted %d expiries and holds %d entries, want 0 and 1",
						st.Expired, st.Entries)
				}

				// A century later it is still there, which says the deadline
				// went forwards rather than merely somewhere.
				clock.Advance(100 * 365 * 24 * time.Hour)
				if s.coarse != nil {
					s.coarse.Tick()
				}
				if _, ok := s.Get("far"); !ok {
					t.Error("an entry with the longest time-to-live disappeared within a century")
				}

				// And saturating a deadline that cannot be represented must not
				// have turned expiry off for the entries that can be.
				if err := s.SetTTL("near", 1, time.Minute); err != nil {
					t.Fatal(err)
				}
				clock.Advance(2 * time.Minute)
				if s.coarse != nil {
					s.coarse.Tick()
				}
				if _, ok := s.Get("near"); ok {
					t.Error("an ordinary time-to-live stopped expiring")
				}
			})
		}
	}
}

// TestAReadWithStatisticsOffMovesNoCounterAtAll holds, for this store, the
// property the byte store holds at its own two read sites.
//
// A read that writes to memory every reader shares is the one thing this
// library's read path is not allowed to do, and the gate that stops it exists
// at three places: the byte store's single-key lookup, its batch, and this one.
// Until recently a test held it at the batch alone and the other two were
// correct by inspection, which is exactly the state the batch was in when
// somebody found it counting every read with statistics off.
//
// The counters are examined directly rather than through Stats, because Stats
// reports Gets, Hits and Misses only when read accounting is on: a store that
// counted every read with statistics off would show a caller nothing, so
// watching Stats would pass whatever the read path did. What is protected is
// the shared write, so the shared word is what is looked at.
//
// The counters a store with statistics off holds count nothing and have no word
// to look at, so counters that do are put in their place and the gate is left
// as the configuration set it: a read the gate lets through moves a word this
// test can see, exactly as it moved the plain atomics the store used to keep.
// The probe reports through Stats as well, so a store with one in it says read
// accounting is on; that is the probe's doing, and it is the counters and not
// the report that this examines. The whole of Stats is compared too, so that a
// counter added to the store itself is seen on the day it is added.
func TestAReadWithStatisticsOffMovesNoCounterAtAll(t *testing.T) {
	for _, engine := range []memory.EngineKind{memory.EngineCOW, memory.EngineStriped} {
		t.Run(engine.String(), func(t *testing.T) {
			s := newStore[string, int](Config[int]{Memory: memory.Config{Stats: memory.StatsOff}}, engine)
			t.Cleanup(func() { s.Close() })
			s.Set("present", 1)
			if s.countsReads {
				t.Fatal("a store with statistics off says it counts reads")
			}

			probe := memstats.NewExact(memstats.Config{Stripes: 1})
			s.counters = probe

			for _, key := range []string{"present", "absent"} {
				before, stats := probe.Counted(), s.Stats()
				s.Get(key)
				if after := probe.Counted(); after != before {
					t.Errorf("a read of %q with statistics off reached the counters:\nbefore %+v\nafter  %+v",
						key, before, after)
				}
				if after := s.Stats(); after != stats {
					t.Errorf("a read of %q with statistics off moved a figure Stats reports:\nbefore %+v\nafter  %+v",
						key, stats, after)
				}
			}
			if got := probe.Counted(); got != (memstats.Counted{}) {
				t.Errorf("the counters hold %+v with statistics off, so something has been counting "+
					"reads since this store was built", got)
			}
		})
	}
}

// TestASampledReadWritesNothingUnlessTheDrawSelectsIt holds, for this store,
// the property the sampled mode exists for: a read the draw did not select
// touches no shared memory. It is held by what the read writes rather than by
// what Stats reports, as the test above holds the off mode, because a report
// multiplies and a word either moved or it did not.
//
// The plausible way to get this wrong is to draw the sample from a shared
// counter, which writes a line on every read in order to decide whether to
// write one on this read. The memstats package holds its own draw against that
// in TestAnUnsampledReadWritesNoWord; this holds that the store does no drawing
// and no counting of its own around it. So the draw is supplied and counted:
// every read must draw exactly once from the source its counters were given,
// and when that source says no, no word of the counters and no figure of Stats
// moves. When it says yes, the words move by exactly what the read did, which
// is the other half of the mode.
func TestASampledReadWritesNothingUnlessTheDrawSelectsIt(t *testing.T) {
	for _, engine := range []memory.EngineKind{memory.EngineCOW, memory.EngineStriped} {
		t.Run(engine.String(), func(t *testing.T) {
			s := newStore[string, int](Config[int]{Memory: memory.Config{Stats: memory.StatsSampled}}, engine)
			t.Cleanup(func() { s.Close() })
			s.Set("present", 1)
			if !s.countsReads {
				t.Fatal("a store with sampled statistics says it counts nothing")
			}

			draws := 0
			// Every low bit set: the draw says no whatever the shift.
			verdict := ^uint64(0)
			probe := memstats.NewSampled(memstats.Config{Stripes: 1, Random: func() uint64 {
				draws++
				return verdict
			}})
			s.counters = probe

			for _, key := range []string{"present", "absent"} {
				draws = 0
				before, stats := probe.Counted(), s.Stats()
				s.Get(key)
				if draws != 1 {
					t.Errorf("a read of %q drew %d words from the source its counters were given, want exactly one: "+
						"the sampling decision is being taken somewhere else", key, draws)
				}
				if after := probe.Counted(); after != before {
					t.Errorf("a read of %q the draw did not select moved the counters:\nbefore %+v\nafter  %+v",
						key, before, after)
				}
				if after := s.Stats(); after != stats {
					t.Errorf("a read of %q the draw did not select moved a figure Stats reports:\nbefore %+v\nafter  %+v",
						key, stats, after)
				}
			}

			// A drawn zero is selected. One hit and one miss each move one word.
			verdict = 0
			s.Get("present")
			s.Get("absent")
			if got, want := probe.Counted(), (memstats.Counted{Hits: 1, Misses: 1}); got != want {
				t.Errorf("a selected hit and a selected miss left the counters at %+v, want %+v", got, want)
			}
			st := s.Stats()
			if !st.ReadAccounting || !st.Sampled {
				t.Errorf("a store with sampled statistics reports accounting %t and sampled %t", st.ReadAccounting, st.Sampled)
			}
			if f := probe.Factor(); st.Hits != f || st.Misses != f || st.Gets != 2*f {
				t.Errorf("Stats reports %d gets, %d hits and %d misses from one selected hit and one selected miss "+
					"at one in %d", st.Gets, st.Hits, st.Misses, f)
			}
		})
	}
}

// A reclamation already inside a shard does not strand a write the room in that
// shard belongs to.
//
// The bound counts what the store physically holds, and an entry whose deadline
// has passed is still held until something reclaims it, so a bounded store
// whose slots are all held by entries no operation can see has room for a write
// and has to give it. The case this holds is the one where somebody is already
// taking that room back when the write arrives.
//
// It is here because the byte front end had a defect at exactly this point and
// this front end could not: there a look for room tried each shard's
// reclamation lock and walked past a shard it could not get into, then wrote
// down a conclusion about the whole store, and the write behind it was turned
// away from a place that was free. Here a reclamation of a shard and a write
// into that shard take the same lock, so a write cannot proceed past a shard
// being reclaimed and there is nothing to walk past and no conclusion to write
// down. This is that difference asserted rather than assumed, so that it stays
// true if the reclamation here is ever given a lock of its own.
//
// The write is checked to be still running while the shard is held, which is
// what says it waited rather than being answered without ever meeting the
// contention.
//
// One shard so that the bound and the held shard are the same thing, and a fake
// clock so that the deadlines pass at an instant this test chooses rather than
// at one it waits for.
func TestAReclamationInFlightDoesNotStrandAWrite(t *testing.T) {
	const (
		bound   = 8
		expired = 2
	)
	for _, engine := range []memory.EngineKind{memory.EngineCOW, memory.EngineStriped} {
		t.Run(engine.String(), func(t *testing.T) {
			fake := clock.NewFake(time.Now())
			s := newStore[string, int](Config[int]{Memory: memory.Config{
				Shards:     1,
				MaxEntries: bound,
				Clock:      fake,
				Expiration: memory.ExpirationConfig{SweepInterval: time.Hour},
			}}, engine)
			t.Cleanup(func() { _ = s.Close() })

			for i := range bound {
				ttl := time.Hour
				if i < expired {
					ttl = time.Millisecond
				}
				if err := s.SetTTL("k"+strconv.Itoa(i), i, ttl); err != nil {
					t.Fatal(err)
				}
			}
			fake.Advance(time.Second)
			if s.coarse != nil {
				s.coarse.Tick()
			}
			if _, ok := s.Get("k0"); ok {
				t.Fatal("an entry whose deadline has passed is still visible, so this store is " +
					"not in the state this test is about")
			}

			unlock := lockOneShard(t, s.tbl)
			var finished atomic.Bool
			done := make(chan error, 1)
			go func() {
				done <- s.Set("behind", 99)
				finished.Store(true)
			}()
			// Long enough that a write which was going to be answered without
			// waiting has been. It is a scheduling yield rather than a sleep,
			// so it costs the run nothing when the write really is waiting.
			for range 1 << 16 {
				runtime.Gosched()
			}
			if finished.Load() {
				t.Error("the write was answered while the shard holding the only free room was " +
					"held, so it never met the reclamation this test is about")
			}
			unlock()
			if err := <-done; err != nil {
				t.Fatalf("a store whose slots are held by %d entries no operation can see refused "+
					"a write while one of them was being reclaimed: %v", expired, err)
			}
		})
	}
}

// lockOneShard takes the lock a reclamation of a shard holds while it is inside
// it, and returns the release.
//
// The table is reached through an interface and neither implementation exports
// its shards, which is why this is a switch rather than a method: a lock a test
// takes to stand in for another goroutine is a test's business and not part of
// what a table offers.
func lockOneShard(t *testing.T, tbl table[string, int]) func() {
	t.Helper()

	switch v := tbl.(type) {
	case *stripedTable[string, int]:
		v.parts[0].mu.Lock()
		return v.parts[0].mu.Unlock
	case *cowTable[string, int]:
		v.parts[0].mu.Lock()
		return v.parts[0].mu.Unlock
	default:
		t.Fatalf("%T is a table this test does not know how to hold a shard of, so it would "+
			"pass without holding anything", tbl)
		return func() {}
	}
}

// BenchmarkSetRefusedAtBound times the write a full bounded store turns away,
// on the two arms where the refusal is a refusal and the walk is never entered.
//
// It is here because reclaiming expired entries when the bound would otherwise
// refuse puts work on this path and on no other, and a store under pressure is
// a store taking this path over and over. The cases that matter are the two
// that pay nothing for the reclamation and must go on paying nothing: a bound
// with no expiring entry behind it, where there is nothing to reclaim by
// construction, and a bound whose entries all expire far in the future, where
// there is something to look at and nothing to take. The second is the worst
// case, since it is the one that cannot leave early on a flag.
//
// Neither arm walks, and each of them says from the inside which exit it took
// rather than leaving a reader to work it out from the name. That is not a
// flourish. Both arms were reported as pricing the escape from the bound and
// somebody instrumented them: the walk ran zero times in either, and no arm
// anywhere entered it, so the whole benchmark priced two early exits and
// nothing else. [BenchmarkAWriteThatReclaimsAtTheBound] is the arm that was
// missing, and it enters the walk once per operation and proves it.
//
// What holds each arm on its exit is the state that exit is taken on, asserted
// before the run and again after it. The permanent arm asserts that the store
// has never held an expiring entry, which is [genericStore.reclaimForBound]'s
// second load and where that arm leaves; nothing in the arm writes a deadline,
// so a store that reported one afterwards was not the store the arm timed. The
// expiring arm asserts that the earliest deadline the shards are holding is
// real and still in the future, which is the guard that arm exists to price: a
// refusal that reads it leaves without touching a shard, and a deadline that
// had passed by the end of the run would mean the later operations walked.
//
// Both also assert that nothing was reclaimed, and that is a weaker thing than
// it looks: a walk that ran over these stores would have found nothing to take
// in either of them, so zero reclaimed is what both a walk and no walk leave
// behind. What it catches is the arm drifting into the state it is not named
// for, where something did fall due and the escape took it, which would put a
// walk and a reclamation into a number reported as the cost of a refusal.
// [BenchmarkAWriteThatReclaimsAtTheBound] is the arm that prices the walk, and
// it asserts the reclamations it made rather than the ones it did not.
//
// No figure is quoted anywhere in this file. What the refusal costs belongs to
// the machine it was taken on, and the B-MEM suites are where it becomes
// authoritative.
func BenchmarkSetRefusedAtBound(b *testing.B) {
	const bound = 1024
	for _, engine := range []memory.EngineKind{memory.EngineCOW, memory.EngineStriped} {
		for _, expiring := range []bool{false, true} {
			name := engine.String()
			switch {
			case expiring:
				name += "/expiring"
			default:
				name += "/permanent"
			}
			b.Run(name, func(b *testing.B) {
				s := fullBoundedStore(b, engine, bound, expiring)
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					if err := s.Set("beyond-the-bound", 0); err == nil {
						b.Fatal("a store at its bound admitted a new key")
					}
				}
				b.StopTimer()
				assertTheArmStillTakesItsExit(b, s, expiring)
			})
		}
	}
}

// fullBoundedStore builds a store filled to its bound, either with entries that
// expire far beyond any run of a benchmark or with entries that never do, and
// checks that it is in the state the arm using it is named for.
func fullBoundedStore(b *testing.B, engine memory.EngineKind, bound int, expiring bool) *genericStore[string, int] {
	b.Helper()

	cfg := Config[int]{Memory: memory.Config{
		MaxEntries: int64(bound),
		// An interval no run reaches, so that a background pass is never what
		// the writers are queueing behind or what reclaims for them.
		Expiration: memory.ExpirationConfig{SweepInterval: time.Hour},
	}}
	s := newStore[string, int](cfg, engine)
	b.Cleanup(func() { _ = s.Close() })
	for i := range bound {
		var err error
		switch {
		case expiring:
			err = s.SetTTL(strconv.Itoa(i), i, time.Hour)
		default:
			err = s.Set(strconv.Itoa(i), i)
		}
		if err != nil {
			b.Fatal(err)
		}
	}
	if s.usesExpiry.Load() != expiring {
		b.Fatalf("the store reports usesExpiry=%v after a fill of %d entries that was meant to "+
			"leave it %v, so this arm is not in the state it is named for",
			s.usesExpiry.Load(), bound, expiring)
	}
	if expiring {
		assertTheDeadlineHintTurnsARefusalAway(b, s, "before the run")
	}
	return s
}

// assertTheDeadlineHintTurnsARefusalAway checks that the shards are holding a
// deadline, and that it has not passed, which is together the guard a refusal
// leaves at without walking anything.
func assertTheDeadlineHintTurnsARefusalAway(b *testing.B, s *genericStore[string, int], when string) {
	b.Helper()

	next := s.tbl.earliestExpiry()
	if now := s.clock.NowNanos(); next == 0 || now >= next {
		b.Fatalf("%s the earliest deadline the shards hold is %d against a clock at %d, so a "+
			"refusal here walks the shards and this arm is not pricing the guard", when, next, now)
	}
}

// assertTheArmStillTakesItsExit checks that the state an arm's early exit is
// taken on is the state the store is still in, which is what says the exit was
// taken for the whole of the run rather than at the start of it.
//
// The two arms leave at different points and are asked about different state:
// the permanent one about whether the store has ever held an expiring entry,
// the expiring one about the deadline hint. Neither can be asked whether the
// walk ran, because a store offers no count of walks: reclaiming nothing is
// what both a walk over these stores and no walk at all leave behind, so it is
// checked here as a guard against the arm having drifted into the state it is
// not named for and not as evidence that the walk was skipped.
func assertTheArmStillTakesItsExit(b *testing.B, s *genericStore[string, int], expiring bool) {
	b.Helper()

	switch {
	case expiring:
		assertTheDeadlineHintTurnsARefusalAway(b, s, "after the run")
	default:
		if s.usesExpiry.Load() {
			b.Fatalf("the store reports usesExpiry=true after a run that wrote no deadline, so the " +
				"refusals were no longer leaving at the load this arm is named for")
		}
	}
	if n := s.sweepReclaimed.Load(); n != 0 {
		b.Fatalf("%d entries were reclaimed, so something in this arm fell due and the escape took "+
			"it, which is not the state the arm is named for", n)
	}
}

// What a write costs when the bound refuses it and the walk takes the refusal
// back, which is the path the two arms of [BenchmarkSetRefusedAtBound] leave
// before reaching.
//
// It is the whole of the escape rather than the guard in front of it: the bound
// bites, the shards' earliest deadline says something is due, every shard is
// walked, the entry whose deadline has passed is reclaimed, and the write is
// tried again and admitted. A store with a mixture of deadlines is in this
// state every time one of them passes, and a bounded store that is full is in
// it continuously.
//
// It asserts the count from the inside, and the count is exact. Every operation
// moves the clock on by one step, exactly one entry falls due at each step, and
// the entry the operation writes falls due one lap later, so the store stays at
// its bound and each operation reclaims exactly one entry. Anything other than
// one reclamation per operation means the arm has drifted out of the state it
// is named for and is timing something else.
//
// Two things here are not the default configuration and both are the price of
// that exactness. The clock is a fake one the arm moves itself, because a
// deadline has to fall in the middle of every operation and no real clock can
// be asked for that; and its resolution is exact, because a coarse clock caches
// its instant and would need a tick per operation, which is a cost belonging to
// the test rather than to the write. Neither changes the path being timed: the
// store reads one word for the time either way.
//
// Compare reclamation policies using retained measurements from the same workload.
func BenchmarkAWriteThatReclaimsAtTheBound(b *testing.B) {
	const (
		bound = int64(1024)
		step  = time.Microsecond
	)
	for _, engine := range []memory.EngineKind{memory.EngineCOW, memory.EngineStriped} {
		b.Run(engine.String(), func(b *testing.B) {
			start := time.Now()
			fake := clock.NewFake(start)
			s := newStore[string, int](Config[int]{Memory: memory.Config{
				MaxEntries: bound,
				Clock:      fake,
				Expiration: memory.ExpirationConfig{
					ClockResolution: -1,
					SweepInterval:   time.Hour,
				},
			}}, engine)
			b.Cleanup(func() { _ = s.Close() })

			// One more key than the store can hold, so that the key each
			// operation writes is the one the operation before it reclaimed and
			// no operation is ever an overwrite.
			keys := make([]string, bound+1)
			for i := range keys {
				keys[i] = "k" + strconv.Itoa(i)
			}
			// Filled so that exactly one entry falls due at each step from the
			// first one onwards. The key at position zero is left out, because
			// it is the one the first operation writes.
			for i := 1; i <= int(bound); i++ {
				if err := s.SetTTL(keys[i], i, time.Duration(i)*step); err != nil {
					b.Fatal(err)
				}
			}
			if got := s.occupied.Load(); got != bound {
				b.Fatalf("the store holds %d entries against a bound of %d, so it is not full",
					got, bound)
			}

			before := s.expired.Load()
			at := 0
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				fake.Advance(step)
				if err := s.SetTTL(keys[at], at, time.Duration(bound)*step); err != nil {
					b.Fatalf("a store whose entry has just fallen due refused a write: %v", err)
				}
				at++
				if at == len(keys) {
					at = 0
				}
			}
			b.StopTimer()
			// Exact, because one entry falls due per operation and the walk is
			// the only thing that can take it: anything less means operations
			// went in without the escape and this arm is timing an ordinary
			// write, and anything more means the state drifted.
			if got := s.expired.Load() - before; got != uint64(b.N) {
				b.Fatalf("%d entries were reclaimed over %d operations, so this arm is not "+
					"reclaiming exactly one per write and is not timing what it is named for",
					got, b.N)
			}
		})
	}
}

// BenchmarkSetTTLOverwrite times the write path that carries a deadline, on
// both sides of the guard in front of the shard's earliest-expiry hint.
//
// It is the path that hint is maintained on, so a change to how it is held
// shows up here and nowhere else. The keys are rewritten rather than created so
// that the store neither grows nor sweeps while the timer is running, which
// would time the map rather than the write.
//
// Two arms, because the hint's guard has two sides and this benchmark used to
// price only one of them. Every write it made carried a deadline further away
// than the one the shard was already holding, so [widenExpiry] returned on its
// first comparison every single time: instrumented, the compare-and-swap ran
// zero times over a whole run while the comment claimed the arm was where a
// change to the hint would show up. It would not have shown up here at all.
//
// The held arm is that one, kept and now named for what it prices: the write
// that leaves the hint where it is, which is what a store whose deadlines are
// all roughly the same distance away pays on every write. It asserts that the
// hint really did not move.
//
// The lowered arm is the other side. Each write carries a deadline strictly
// nearer than any this store has ever been given, so the first comparison
// cannot return and the swap is taken every time. It asserts that from the
// arithmetic rather than from a counter: the shards' earliest deadline ends
// exactly one step from the instant the clock is frozen at, which is the last
// deadline written, and it can only be there if that write lowered it; and
// since every write is nearer than every write before it, the same is true of
// each of them in turn.
//
// The clock is a frozen fake in both arms, which is not the default and is what
// makes that arithmetic checkable: a real clock moves between two writes, so
// the deadline a write leaves behind would be a number the assertion could only
// bracket. It costs the arms the same: each write reads the clock underneath
// once for its deadline, which here is the fake's atomic load rather than a
// read of the system clock, so what this times of that read is less than a
// program on the system clock pays. The resolution is the default, and the
// steps are whole multiples of it, so rounding a time to live up to it changes
// nothing.
func BenchmarkSetTTLOverwrite(b *testing.B) {
	const (
		keys = 4096
		// The default clock resolution, so that rounding a time to live up to
		// it is the identity and the deadline a write leaves is exactly the
		// time to live it was given.
		step = time.Millisecond
	)
	for _, engine := range []memory.EngineKind{memory.EngineCOW, memory.EngineStriped} {
		for _, lowering := range []bool{false, true} {
			name := engine.String() + "/hint=held"
			if lowering {
				name = engine.String() + "/hint=lowered"
			}
			b.Run(name, func(b *testing.B) {
				start := time.Now()
				fake := clock.NewFake(start)
				s := newStore[string, int](Config[int]{Memory: memory.Config{
					Clock:      fake,
					Expiration: memory.ExpirationConfig{SweepInterval: time.Hour},
				}}, engine)
				b.Cleanup(func() { _ = s.Close() })

				// The fill's deadline is one step beyond every deadline the run
				// will write, so the lowering arm starts with a hint above it
				// and the held arm starts with one below.
				fill := time.Duration(b.N+1) * step
				if !lowering {
					fill = step
				}
				ks := make([]string, keys)
				for i := range ks {
					ks[i] = strconv.Itoa(i)
					if err := s.SetTTL(ks[i], i, fill); err != nil {
						b.Fatal(err)
					}
				}
				before := s.tbl.earliestExpiry()

				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					ttl := time.Hour
					if lowering {
						ttl = time.Duration(b.N-i) * step
					}
					if err := s.SetTTL(ks[i%keys], i, ttl); err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()

				after := s.tbl.earliestExpiry()
				if !lowering {
					if after != before {
						b.Fatalf("the shards' earliest deadline moved from %d to %d, so this arm "+
							"lowered the hint and is not pricing the write that leaves it alone",
							before, after)
					}
					return
				}
				if want := fake.NowNanos() + int64(step); after != want {
					b.Fatalf("the shards' earliest deadline is %d and the last write of this arm "+
						"asked for %d, so the write did not lower the hint and this arm is not "+
						"pricing the swap", after, want)
				}
			})
		}
	}
}

// BenchmarkSetRefusedAtBoundInParallel times the same refusal with every core
// arriving at it at once, which is what a bounded store under pressure actually
// looks like.
//
// It is here because the reclamation on this path takes no store-wide lock, and
// a claim like that is only worth making if somebody measures what happens when
// every writer takes the path together. What they share is the shards' deadline
// hints, which they only read.
//
// Its two arms are [BenchmarkSetRefusedAtBound]'s and they price the same two
// early exits, so they say so the same way; see the assertions there for what
// each of them proves.
func BenchmarkSetRefusedAtBoundInParallel(b *testing.B) {
	const bound = 1024
	for _, engine := range []memory.EngineKind{memory.EngineCOW, memory.EngineStriped} {
		for _, expiring := range []bool{false, true} {
			name := engine.String() + "/permanent"
			if expiring {
				name = engine.String() + "/expiring"
			}
			b.Run(name, func(b *testing.B) {
				s := fullBoundedStore(b, engine, bound, expiring)
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						if err := s.Set("beyond-the-bound", 0); err == nil {
							b.Fatal("a store at its bound admitted a new key")
						}
					}
				})
				b.StopTimer()
				assertTheArmStillTakesItsExit(b, s, expiring)
			})
		}
	}
}

// TestATimeToLiveExpiresWhateverEraTheClockReads holds that the sum a deadline
// is computed by never lands on the value that means there is no deadline.
//
// Zero is the sentinel for "this entry has no deadline", everywhere a deadline
// is stored here. A clock reading and a duration that meet exactly at the epoch
// add up to it, and Config.Clock takes any instant, so one line of
// configuration reaches the collision: the entry becomes permanent instead of
// expiring at the epoch. The byte store's [store.expiryFor] guards it and this
// store's did not.
//
// Two consequences, and the second is why this test also fills a bounded store.
// The entry outlives the time to live it was written with, which is a wrong
// answer to a read. And it holds its slot for ever, so a bounded store refuses
// writes it has the room for, which is a wrong answer to a write.
//
// The eras are what the defect varies with, so they are what is swept. Both
// pre-epoch eras produce a collision for some duration; the two at and after
// the epoch cannot, and they are here so that a fix which broke the ordinary
// case would be caught by the same test.
func TestATimeToLiveExpiresWhateverEraTheClockReads(t *testing.T) {
	eras := []struct {
		name string
		at   time.Time
	}{
		{"long before the epoch", time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC)},
		{"a minute before the epoch", time.Unix(0, 0).Add(-time.Minute)},
		{"the epoch", time.Unix(0, 0)},
		{"after the epoch", time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)},
	}

	for _, era := range eras {
		for _, engine := range []memory.EngineKind{memory.EngineCOW, memory.EngineStriped} {
			t.Run(era.name+"/"+engine.String(), func(t *testing.T) {
				clock := kvtest.NewClockAt(era.at)
				now := clock.Now().UnixNano()

				// The duration that lands the sum exactly on the sentinel where
				// one exists, and an ordinary one where it does not. Asking for
				// the collision directly is the point: a random duration would
				// find it once in a very long while.
				ttl := time.Duration(-now)
				if ttl <= 0 {
					ttl = time.Minute
				}

				const bound = 8
				cfg := Config[int]{Memory: memory.Config{
					Clock:      clock,
					Shards:     1,
					MaxEntries: bound,
					Expiration: memory.ExpirationConfig{
						SweepInterval: time.Hour,
						// Read the injected clock on every operation. The
						// default coarse clock caches its reading and refreshes
						// it on a ticker of its own, so advancing an injected
						// clock would not be seen until that ticker fired, and
						// this test would be about the ticker.
						ClockResolution: -1,
					},
				}}
				s := newStore[string, int](cfg, engine)
				t.Cleanup(func() { s.Close() })

				for i := range bound {
					if err := s.SetTTL("k"+strconv.Itoa(i), i, ttl); err != nil {
						t.Fatal(err)
					}
				}
				clock.Advance(ttl + time.Hour)

				if _, ok := s.Get("k0"); ok {
					t.Errorf("an entry written with a time to live of %v from %s is still readable "+
						"%v past its deadline: the deadline landed on the value that means there is none",
						ttl, era.at.UTC(), ttl+time.Hour)
				}

				// And the slot it holds. Every one of the bound's places is held
				// by an entry no read can see, so a store that has counted them
				// as permanent refuses here and one that has not takes them.
				for i := range bound {
					if err := s.Set("fresh"+strconv.Itoa(i), i); err != nil {
						t.Fatalf("a store of %d whose entries have all expired refused write %d of %d: %v",
							bound, i+1, bound, err)
					}
				}
			})
		}
	}
}

// A key is not gone before its time to live, however far the store's clock lags
// the clock underneath it when the key is written.
//
// It is the byte store's TestAKeyIsNotGoneBeforeItsTimeToLiveHoweverFarTheStoresClockLags
// for this store, which measured its deadlines from its coarse clock in the
// same way and lost a key early in the same way once the refresh caught up. It
// starts its clock before it works a deadline out, so the store that sat idle
// is here to hold that rather than because it failed.
//
// The clock underneath is a fake and the resolution an hour, so that how far
// the store's clock lags at the write is set here, and the only refreshes are
// the store's own Start and the ones taken here by hand.
func TestAKeyIsNotGoneBeforeItsTimeToLiveHoweverFarTheStoresClockLags(t *testing.T) {
	const (
		tick = time.Hour
		// A whole number of ticks, so that rounding moves no deadline.
		ttl = 2 * tick
	)
	startClock := func(t *testing.T, s *genericStore[string, int]) {
		t.Helper()
		if err := s.SetTTL("starts the clock", 0, 1000*time.Hour); err != nil {
			t.Fatal(err)
		}
		s.coarse.Tick()
	}

	for _, lag := range []struct {
		name    string
		arrange func(*testing.T, *genericStore[string, int], *kvtest.Clock)
	}{
		{"the first expiring write on a store that sat idle", func(t *testing.T, _ *genericStore[string, int], under *kvtest.Clock) {
			under.Advance(3 * tick)
		}},
		{"a refresh due within the tick", func(t *testing.T, s *genericStore[string, int], under *kvtest.Clock) {
			startClock(t, s)
			under.Advance(tick - time.Minute)
		}},
		{"a refresh several ticks late", func(t *testing.T, s *genericStore[string, int], under *kvtest.Clock) {
			startClock(t, s)
			under.Advance(5 * tick)
		}},
	} {
		for _, engine := range []memory.EngineKind{memory.EngineCOW, memory.EngineStriped} {
			t.Run(lag.name+"/"+engine.String(), func(t *testing.T) {
				under := kvtest.NewClock()
				s := newStore[string, int](Config[int]{Memory: memory.Config{
					Clock: under,
					Expiration: memory.ExpirationConfig{
						ClockResolution: tick,
						SweepInterval:   100 * tick,
					},
				}}, engine)
				t.Cleanup(func() { _ = s.Close() })

				lag.arrange(t, s, under)
				if err := s.SetTTL("k", 1, ttl); err != nil {
					t.Fatal(err)
				}
				s.coarse.Tick()

				if _, ok := s.Get("k"); !ok {
					t.Fatalf("read back as soon as it was written, the key was gone with all %v of its time to live to run", ttl)
				}
				under.Advance(ttl - time.Nanosecond)
				s.coarse.Tick()
				if _, ok := s.Get("k"); !ok {
					t.Fatalf("the key was gone with a nanosecond of its %v time to live to run", ttl)
				}
				under.Advance(time.Nanosecond)
				s.coarse.Tick()
				if _, ok := s.Get("k"); ok {
					t.Errorf("the key was still there once its %v time to live had run", ttl)
				}
			})
		}
	}
}

// BenchmarkReadWithStatisticsOff measures a single-key read on a store that
// counts nothing, which is what every caller who has not asked for statistics
// is running. The gate that keeps the accounting off the read path is the only
// thing between the caller and the lookup, so this is the arm that would show
// the gate costing something. The value type is an integer so that the read
// copies one word and allocates nothing, and an allocation cannot hide what the
// gate costs.
//
// Serial and parallel, because a write to shared memory only shows when more
// than one core is reading, and that is the thing the gate exists to prevent.
// The arm asserts from the inside that the store is in the mode it is named
// for. No figure is quoted here: what the gate costs belongs to the machine it
// was measured on.
func BenchmarkReadWithStatisticsOff(b *testing.B) {
	const keys = 1 << 10
	for _, engine := range []memory.EngineKind{memory.EngineCOW, memory.EngineStriped} {
		b.Run(engine.String(), func(b *testing.B) {
			s := newStore[string, int](Config[int]{Memory: memory.Config{Stats: memory.StatsOff}}, engine)
			b.Cleanup(func() { _ = s.Close() })
			names := make([]string, keys)
			for i := range names {
				names[i] = "key-" + strconv.Itoa(i)
				if err := s.Set(names[i], i); err != nil {
					b.Fatal(err)
				}
			}
			if s.Stats().ReadAccounting {
				b.Fatal("the store reports read accounting on, so this is not the arm it is named for")
			}

			b.Run("serial", func(b *testing.B) {
				b.ReportAllocs()
				i := 0
				for b.Loop() {
					if _, ok := s.Get(names[i&(keys-1)]); !ok {
						b.Fatal("a key the benchmark wrote is missing")
					}
					i++
				}
			})
			b.Run("parallel", func(b *testing.B) {
				b.ReportAllocs()
				var missing atomic.Int64
				b.RunParallel(func(pb *testing.PB) {
					i := 0
					for pb.Next() {
						if _, ok := s.Get(names[i&(keys-1)]); !ok {
							missing.Add(1)
						}
						i++
					}
				})
				if missing.Load() != 0 {
					b.Fatal("a key the benchmark wrote is missing")
				}
			})
		})
	}
}
