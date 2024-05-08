package memory

import (
	"bytes"
	"context"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/clock"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// --- Expiration.Sweeper, criterion 14 ---------------------------------

// sweeperStrategies returns every value [ExpirationConfig.Sweeper] accepts,
// including the empty one.
//
// The empty name is included in every table below because it is a strategy in
// the sense that matters here: it is the arrangement every store had before the
// field existed, it is what the field defaults to, and the invariants the
// design states for a sweeper have to hold for it as well. Walking the
// offered list rather than writing the names out is what makes a strategy added
// later inherit these tests instead of arriving untested.
func sweeperStrategies() []string { return append([]string{""}, SweeperStrategies()...) }

// A strategy is asked for by name and the store runs that strategy.
//
// The property it protects is the one the field exists for: every strategy the
// configuration offers reaches a store, on both front ends. Before this, the
// alternatives were built and tested inside memory/internal/expire and no
// caller could select one, so the store ran a single fixed arrangement and
// expiry reclamation had nothing to compare. A strategy that the constructor refuses, or
// accepts and drops on the floor, fails here.
//
// It is asserted through reclamation rather than through a field, because a
// store that recorded the name and swept the way it always had would satisfy
// any check on the configuration and none on the behaviour.
func TestEveryStrategyReachesTheStoreAndReclaims(t *testing.T) {
	for _, name := range sweeperStrategies() {
		t.Run(strategyName(name), func(t *testing.T) {
			for _, build := range []struct {
				role string
				make func(Config) interface{ Sweep() }
			}{
				{"balanced", func(c Config) interface{ Sweep() } { return NewBalanced(c) }},
				{"read-mostly", func(c Config) interface{ Sweep() } { return NewReadMostly(c) }},
				{"balanced cache", func(c Config) interface{ Sweep() } { return NewBalancedCache(c) }},
				{"read-mostly cache", func(c Config) interface{ Sweep() } { return NewReadMostlyCache(c) }},
			} {
				t.Run(build.role, func(t *testing.T) {
					cfg := Config{Expiration: ExpirationConfig{
						Sweeper: name,
						// An interval no run can reach, so that reclamation is
						// this test's doing and not a background pass's.
						SweepInterval: time.Hour,
					}}
					s := build.make(cfg)
					store := storeOf(t, s)
					expireEverything(t, store, 64)

					// The strategy the store is running is asked for by name,
					// because a store that accepted the name and swept the way
					// it always had would reclaim exactly as much and satisfy
					// everything below.
					d := store.sweeping.Load()
					switch {
					case name == "" && d != nil:
						t.Fatalf("no strategy was named and the store built the %q one", d.strategy)
					case name != "" && d == nil:
						t.Fatalf("the %s strategy was named and the store built none", name)
					case name != "" && d.strategy != name:
						t.Fatalf("the %s strategy was named and the store is running the %s one",
							name, d.strategy)
					}

					if held := store.Stats().Entries; held != 64 {
						t.Fatalf("before sweeping, the table holds %d of the 64 expired entries", held)
					}
					s.Sweep()
					if held := store.Stats().Entries; held != 0 {
						t.Errorf("after sweeping, the %s strategy left %d of 64 expired entries in the table",
							strategyName(name), held)
					}
				})
			}
		})
	}
}

// Reclamation reaches an entry however it was written.
//
// The property it protects is that the option is not wired to one write path.
// A single key, a plain batch and an atomic batch reach the table by three
// different routes, and a defect that lives only in a batch path has been found
// repeatedly in this phase, so each strategy is made to reclaim entries written
// by each of the three.
func TestEveryStrategyReclaimsEntriesFromEveryWritePath(t *testing.T) {
	ctx := context.Background()
	const ttl = 5 * time.Millisecond

	for _, name := range sweeperStrategies() {
		t.Run(strategyName(name), func(t *testing.T) {
			for _, path := range []struct {
				name  string
				write func(*testing.T, *Balanced, []iqkvs.SetItem)
			}{
				{"one key at a time", func(t *testing.T, s *Balanced, items []iqkvs.SetItem) {
					for _, it := range items {
						if err := s.SetTTL(ctx, it.Key, it.Value, it.TTL); err != nil {
							t.Fatal(err)
						}
					}
				}},
				{"a plain batch", func(t *testing.T, s *Balanced, items []iqkvs.SetItem) {
					if err := s.SetMany(ctx, items); err != nil {
						t.Fatal(err)
					}
				}},
				{"an atomic batch", func(t *testing.T, s *Balanced, items []iqkvs.SetItem) {
					if err := s.AtomicSetMany(ctx, items); err != nil {
						t.Fatal(err)
					}
				}},
			} {
				t.Run(path.name, func(t *testing.T) {
					s := NewBalanced(Config{Expiration: ExpirationConfig{
						Sweeper:       name,
						SweepInterval: time.Hour,
					}})
					defer closeStore(t, s)

					items := make([]iqkvs.SetItem, 32)
					for i := range items {
						items[i] = iqkvs.SetItem{
							Key:   "k" + strconv.Itoa(i),
							Value: []byte("v"),
							TTL:   ttl,
						}
					}
					path.write(t, s, items)
					sleepPast(ttl)

					s.Sweep()
					if held := s.Stats().Entries; held != 0 {
						t.Errorf("written through %s, %d of 32 expired entries survived the sweep",
							path.name, held)
					}
				})
			}
		})
	}
}

// A read enforces expiry and never deletes, under every strategy.
//
// It is the first of the three invariants the design states for decision
// point 16, and it belongs in a table over the strategies so that a strategy
// added later inherits it. The two halves are asserted separately and both
// matter: an expired entry is absent to every operation from the instant it
// expires, whatever has or has not reclaimed it, and reading it does not
// reclaim it, because a read that wrote would turn a lookup on a shared store
// into a write to a line every other reader holds.
//
// Len walks and counts what an operation can see; Stats reports what is
// physically there. The gap between them after the reads is the invariant.
func TestUnderEveryStrategyAReadEnforcesExpiryAndNeverDeletes(t *testing.T) {
	ctx := context.Background()

	for _, name := range sweeperStrategies() {
		t.Run(strategyName(name), func(t *testing.T) {
			s := NewBalanced(Config{Expiration: ExpirationConfig{
				Sweeper:       name,
				SweepInterval: time.Hour,
			}})
			defer closeStore(t, s)

			expireEverything(t, s.store, 32)

			for i := range 32 {
				if _, ok, err := s.Get(ctx, "k"+strconv.Itoa(i)); err != nil {
					t.Fatal(err)
				} else if ok {
					t.Fatalf("k%d had expired and a read returned it", i)
				}
			}
			n, err := s.Len(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if n != 0 {
				t.Errorf("%d expired entries are still visible to an operation", n)
			}
			if held := s.Stats().Entries; held != 32 {
				t.Errorf("reading %d entries reclaimed %d of them, and a read must not delete",
					32, 32-held)
			}
		})
	}
}

// A record from a stale generation never deletes a replacement value, under
// every strategy.
//
// It is the second of the three invariants. A strategy holds deadlines that
// were true when it was told them, and a key rewritten after that leaves it
// holding one that is not. The dangerous shape is the one where the strategy
// acts on its own record rather than on what the table holds, because then a
// value written a moment ago is removed on the strength of a deadline it no
// longer has.
//
// The rewrite is deliberately made after the original deadline has already
// passed, so that the strategy is holding a record it believes to be due at the
// moment the replacement arrives.
func TestUnderEveryStrategyAStaleRecordNeverDeletesAReplacement(t *testing.T) {
	ctx := context.Background()
	const ttl = 5 * time.Millisecond

	for _, name := range sweeperStrategies() {
		t.Run(strategyName(name), func(t *testing.T) {
			s := NewBalanced(Config{Expiration: ExpirationConfig{
				Sweeper:       name,
				SweepInterval: time.Hour,
			}})
			defer closeStore(t, s)

			for i := range 32 {
				if err := s.SetTTL(ctx, "k"+strconv.Itoa(i), []byte("old"), ttl); err != nil {
					t.Fatal(err)
				}
			}
			sleepPast(ttl)

			// Half the keys come back as entries that do not expire at all, and
			// half as entries whose new deadline is beyond any run of this test.
			// Both are replacements the stale record must not touch, and they
			// fail differently: one has no deadline for a sweep to test against
			// and one has a later one.
			for i := range 32 {
				key := "k" + strconv.Itoa(i)
				var err error
				if i%2 == 0 {
					err = s.Set(ctx, key, []byte("new"))
				} else {
					err = s.SetTTL(ctx, key, []byte("new"), time.Hour)
				}
				if err != nil {
					t.Fatal(err)
				}
			}

			for range 3 {
				s.Sweep()
			}

			for i := range 32 {
				key := "k" + strconv.Itoa(i)
				v, ok, err := s.Get(ctx, key)
				if err != nil {
					t.Fatal(err)
				}
				if !ok {
					t.Fatalf("%s was replaced after its old deadline passed and the sweep removed it anyway", key)
				}
				if string(v) != "new" {
					t.Fatalf("%s holds %q rather than the replacement", key, v)
				}
			}
		})
	}
}

// stepNaming takes one pass and reports which keys it named, as shard/key, in a
// fixed order.
//
// The reclaim function reports that it removed everything it was given, which
// is what a table with nothing but expired entries in it would report, so that
// the test is about what the strategy names.
func stepNaming(t *testing.T, d *sweepDriver, now int64) ([]string, int64) {
	t.Helper()
	var (
		named []string
		next  int64
	)
	for part := range d.parts {
		for _, k := range d.takeDue(part, now, 1024) {
			named = append(named, strconv.Itoa(part)+"/"+k)
		}
		d.dropDue(part)
		next = earlierDeadline(next, d.nextDue(part, now))
	}
	slices.Sort(named)
	return named, next
}

// strategyName gives the empty strategy a name a subtest can be called by.
func strategyName(name string) string {
	if name == "" {
		return "the shard sweep"
	}
	return name
}

// storeOf reaches the machinery behind either front end, so that a test can ask
// both of them the same question.
func storeOf(t *testing.T, s any) *store {
	t.Helper()
	switch v := s.(type) {
	case *Balanced:
		t.Cleanup(func() { closeStore(t, v) })
		return v.store
	case *ReadMostly:
		t.Cleanup(func() { closeStore(t, v) })
		return v.store
	case *BalancedCache:
		t.Cleanup(func() { closeStore(t, v) })
		return v.store
	case *ReadMostlyCache:
		t.Cleanup(func() { closeStore(t, v) })
		return v.store
	}
	t.Fatalf("%T is not one of this package's front ends", s)
	return nil
}

// closeStore shuts a store down and fails the test if it will not.
func closeStore(t *testing.T, s interface{ Close() error }) {
	t.Helper()
	if err := s.Close(); err != nil {
		t.Error(err)
	}
}

// expireEverything writes n entries that all expire, and waits until they have.
func expireEverything(t *testing.T, s *store, n int) {
	t.Helper()
	const ttl = 5 * time.Millisecond
	ctx := context.Background()
	for i := range n {
		if err := s.SetTTL(ctx, "k"+strconv.Itoa(i), []byte("v"), ttl); err != nil {
			t.Fatal(err)
		}
	}
	sleepPast(ttl)
}

// sleepPast waits well past a deadline.
//
// The wait is generous rather than exact because the coarse clock a default
// store reads advances on its own ticker, and because a busy machine is the
// ordinary case for these tests rather than an unlucky one.
func sleepPast(ttl time.Duration) {
	deadline := time.Now().Add(20 * ttl)
	for time.Now().Before(deadline) {
		time.Sleep(ttl)
	}
}

// A strategy is told about every key that gains a deadline, and it is what
// names the entries a pass reclaims.
//
// This is the seam criterion 14 is about, seen from the store. Before it
// existed the only reclamation an engine offered was a walk of one whole shard,
// so the store filed one deadline per shard and a strategy held sixty-four of
// them however many keys expired: the wheel's buckets and the heap's sift were
// exercised over the shard count, and incremental, wheel and heap were the same
// behaviour under three names. The expiry reclamation suite would have measured that
// three times and reported it as a choice.
//
// What this fails on is exactly that shape. It writes far more keys than the
// store has shards, all through the public write paths, and then asks the
// strategy what it holds. A store that filed shards rather than keys names the
// wrong things and names too few of them.
//
// Every write path is used, because the filing happens in one place that every
// table calls and a path that reached the table another way would be a set of
// keys nothing in the background ever reclaims.
func TestTheStrategyIsToldEveryKeyThatGainsADeadline(t *testing.T) {
	const (
		keys = 500
		ttl  = 50 * time.Millisecond
	)

	for _, name := range SweeperStrategies() {
		if name == "lazy" {

			continue
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			s := NewBalanced(Config{Expiration: ExpirationConfig{
				Sweeper: name,
				// An interval no run can reach, so that what the strategy holds
				// is what the writes put there and not what a background pass
				// has already taken out.
				SweepInterval: time.Hour,
			}})
			defer closeStore(t, s)

			want := make([]string, 0, keys)
			for i := range keys / 2 {
				k := "single" + strconv.Itoa(i)
				if err := s.SetTTL(ctx, k, []byte("v"), ttl); err != nil {
					t.Fatal(err)
				}
				want = append(want, k)
			}
			batch := make([]iqkvs.SetItem, 0, keys/2)
			for i := range keys / 2 {
				k := "batched" + strconv.Itoa(i)
				batch = append(batch, iqkvs.SetItem{Key: k, Value: []byte("v"), TTL: ttl})
				want = append(want, k)
			}
			if err := s.SetMany(ctx, batch); err != nil {
				t.Fatal(err)
			}

			// An image is the third way entries with deadlines arrive, and it
			// is the one that does not look like a write: it replaces a whole
			// store and suspends the change stream while it does. The filing
			// has to survive that silence, because an image full of expiring
			// entries that nothing files is an image nothing ever reclaims.
			// Loaded into a store that has never seen these keys, so that what
			// its strategy holds can only have come from the load.
			var image bytes.Buffer
			if err := s.SaveImage(ctx, &image); err != nil {
				t.Fatal(err)
			}
			loaded := NewBalanced(Config{Expiration: ExpirationConfig{
				Sweeper:       name,
				SweepInterval: time.Hour,
			}})
			defer closeStore(t, loaded)
			if err := loaded.LoadImage(ctx, bytes.NewReader(image.Bytes())); err != nil {
				t.Fatal(err)
			}

			for _, probe := range []struct {
				what  string
				store *store
			}{{"the writes", s.store}, {"an image of them", loaded.store}} {
				assertStrategyHolds(t, probe.what, name, probe.store, want)
			}
		})
	}
}

// assertStrategyHolds fails unless the store's strategy is holding a deadline
// for exactly these keys.
func assertStrategyHolds(t *testing.T, what, name string, s *store, want []string) {
	t.Helper()

	d := s.sweeping.Load()
	if d == nil {
		t.Fatalf("the %s strategy was named and the store built none", name)
	}
	// Well past every deadline written above, so that everything the strategy
	// holds is due and one step names all of it.
	held, _ := stepNaming(t, d, s.clock.NowNanos()+int64(time.Hour))
	named := make([]string, 0, len(held))
	for _, h := range held {
		named = append(named, h[strings.Index(h, "/")+1:])
	}
	slices.Sort(named)
	slices.Sort(want)
	if !slices.Equal(named, want) {
		t.Fatalf("after %s, the %s strategy holds %d deadlines for %d expiring keys, and the "+
			"first few it names are %v", what, name, len(named), len(want), first(named, 4))
	}
}

// first returns up to n of a slice, for a failure message that must not print a
// thousand keys.
func first(s []string, n int) []string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

// Clearing the store empties the strategy too.
//
// A strategy holds a record and the key string for every entry that has a
// deadline, and it is told about them by the write rather than by the table. So
// a store used as a cache that clears between cycles used to keep one record
// per cleared key until that key's deadline came round, and the memory the
// clear was asked for came back in the table and nowhere else. Under an hour's
// time to live it came back an hour later.
//
// The strategy is asked what it holds well past every deadline written here, so
// a strategy that had merely deferred the records rather than dropping them
// still names them.
func TestClearingTheStoreEmptiesTheStrategyToo(t *testing.T) {
	const keys = 500
	ctx := context.Background()

	for _, name := range SweeperStrategies() {
		if name == "lazy" {
			// It holds nothing to empty.
			continue
		}
		t.Run(name, func(t *testing.T) {
			s := NewBalanced(Config{Expiration: ExpirationConfig{
				Sweeper:       name,
				SweepInterval: time.Hour,
			}})
			defer closeStore(t, s)

			for i := range keys {
				if err := s.SetTTL(ctx, "k"+strconv.Itoa(i), []byte("v"), time.Hour); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.Clear(ctx); err != nil {
				t.Fatal(err)
			}
			assertStrategyHolds(t, "a clear", name, s.store, nil)

			// The store is usable afterwards, and what is written into it is
			// filed: a reset that left the strategy unable to take a new
			// deadline would satisfy the assertion above and lose everything
			// written after it.
			for i := range 8 {
				if err := s.SetTTL(ctx, "after"+strconv.Itoa(i), []byte("v"), time.Hour); err != nil {
					t.Fatal(err)
				}
			}
			after := make([]string, 0, 8)
			for i := range 8 {
				after = append(after, "after"+strconv.Itoa(i))
			}
			assertStrategyHolds(t, "a clear and eight more writes", name, s.store, after)
		})
	}
}

// earliestHeldDeadline is the earliest deadline among the entries the store
// physically holds, which is the bound the gate may never sit past.
//
// The walk is taken at the zero time, so it sees what is in the table rather
// than what an operation can see: an entry whose deadline has passed and which
// no sweep has reached is still there, still holding its place, and still the
// reason a refusal must look.
func (s *store) earliestHeldDeadline() int64 {
	earliest := int64(0)
	s.table.Range(0, func(_ string, rec engine.Record) bool {
		earliest = earlierDeadline(earliest, rec.Exp)
		return true
	})
	return earliest
}

// looksThatWaited adds up the waits every shard has recorded, which is how many
// times a look met a shard it could not get straight into anywhere in this
// store; see [store.reclaimWaits] for why the count is kept a shard at a time.
func (s *store) looksThatWaited() uint64 {
	var n uint64
	for i := range s.reclaimWaits {
		n += s.reclaimWaits[i].Load()
	}
	return n
}

// deadlineEra is one place [Config.Clock] can be set, and the sign it gives
// every deadline the store writes from there.
type deadlineEra struct {
	name string
	at   time.Time
}

// deadlineEras returns the clock settings the deadline sweeps run from.
//
// A function rather than a table for the reason [SweeperStrategies] is one.
// Five of them rather than one because the era is what the defect turned on and
// what every test here had pinned: before the epoch every deadline a store
// writes is a negative integer, a minute before it the deadlines a short time
// to live produces straddle it, at it they are the small positive numbers
// nothing gets wrong, in the present day they are the large positive ones every
// other test in this file uses, and at the far end of the range an ordinary
// time to live asks for an instant that does not exist.
func deadlineEras() []deadlineEra {
	// A tick boundary of the wheel's default resolution, so that a strategy
	// whose slots are ticks lines up with the offsets a test adds to it and the
	// test is about the schedule rather than about where a division fell.
	const nearTheEnd = (math.MaxInt64/int64(time.Millisecond) - 1000) * int64(time.Millisecond)

	return []deadlineEra{
		{"1900", time.Date(1900, time.January, 1, 0, 0, 0, 0, time.UTC)},
		{"a minute before the epoch", time.Unix(0, -int64(time.Minute))},
		{"the epoch", time.Unix(0, 0)},
		{"2000", time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)},
		{"near the end of the range", time.Unix(0, nearTheEnd)},
	}
}

// deadlineTTL is one time to live and the reason it is worth asking for.
type deadlineTTL struct {
	name string
	ttl  time.Duration
}

// deadlineTTLs returns the times to live worth asking for from a clock reading
// now, which is the ends of the arithmetic rather than a sample of the middle.
//
// Two of them exist only in some eras, and both are the sentinel seen from the
// arithmetic's end. A sum can land on the value that means "no deadline" only
// when the clock is set before the epoch, since that is the only place a
// strictly positive duration can reach it from. And a sum can land on the
// smallest instant there is only when the clock is set after the epoch, since
// getting there means travelling the whole width of the range.
func deadlineTTLs(now int64) []deadlineTTL {
	ttls := []deadlineTTL{
		{"one nanosecond", 1},
		{"a minute", time.Minute},
		{"the longest one there is", math.MaxInt64},
	}
	if now < 0 {
		ttls = append(ttls, deadlineTTL{"exactly to the epoch", time.Duration(-now)})
	}
	// The distance to the smallest instant, taken the way the addition itself
	// would take it, which is round the end of the range: adding this to now
	// overflows by exactly the width of it.
	if wrap := math.MinInt64 - now; wrap > 0 {
		ttls = append(ttls, deadlineTTL{"the one that lands on the smallest instant", time.Duration(wrap)})
	}
	return ttls
}

// deadlineStore builds the store one case of the sweep runs against, bounded at
// one entry, and returns it with a way to move its clock to an instant.
//
// The bound is what makes reclamation observable without waiting for anything:
// a store bounded at one holding one expired entry has to give that entry's
// slot back before it can take another key, and under a named strategy the only
// thing that can find it is that strategy. A scheduled pass would prove the same
// property against the clock of the machine the test is running on.
func deadlineStore(t *testing.T, name string, resolution time.Duration, at time.Time) (*store, func(int64)) {
	t.Helper()

	fake := clock.NewFake(at)
	s := storeOf(t, NewBalanced(Config{
		Shards:     1,
		MaxEntries: 1,
		Clock:      fake,
		Expiration: ExpirationConfig{
			Sweeper:         name,
			ClockResolution: resolution,
			// Long enough that no background pass runs during a case, so that
			// what gives the slot back is the escape from the bound and can be
			// told apart from a pass that happened to fire.
			SweepInterval: time.Hour,
		},
	}))
	return s, func(to int64) {
		fake.Set(time.Unix(0, to))
		if s.coarse != nil {
			// A coarse clock samples the one underneath it on a ticker, and a
			// test that slept for that tick would be timing the scheduler.
			// Sampling it by hand is what the clock offers for this.
			s.coarse.Tick()
		}
	}
}

// The property: a time to live becomes a deadline, and a deadline is an
// instant. It is at or after the write that produced it, it is never the one
// value that means the entry has no deadline at all, the entry is visible until
// it and invisible from it, and the slot the entry was holding comes back
// afterwards. None of that depends on which strategy reclaims, on where the
// clock is set, or on how long the caller asked for.
//
// The defect this was written for is one sentinel doing two jobs, met from both
// ends. Zero means "this entry has no deadline" and a negative number means "a
// deadline before 1970", which is what every deadline looks like on a store
// whose clock is set in the past, and [Config.Clock] takes any instant. Three
// of the five strategies opened Record by forgetting any key whose deadline was
// at or below zero, so on such a store each of them dropped every deadline it
// was ever filed. The other end is the same sentinel reached by arithmetic: a
// deadline was a clock reading plus a duration with no saturation, so a long
// enough time to live wrapped the sum back through the bottom of the range,
// where in one case it lands exactly on the instant the front end reserves for
// asking what a table is physically holding.
//
// Reproduced through the public API on the tree as it stood, at the default
// engine through the balanced front end. A store bounded at four on a clock
// reading 1900 took four keys at a minute's time to live and refused the fifth
// two minutes later under the wheel, the heap and the incremental strategy,
// where the same store on a clock reading 2000 took it and the same store on
// either clock took it under the default strategy and under lazy. Eight expired
// entries on a 1900 clock under those three strategies were still held after
// two seconds of background sweeping with the expired counter unmoved, and five
// rounds of two hundred keys under the wheel left a thousand slots held, none
// of them visible and none of them counted. And a store on a clock reading 2000
// given the one time to live that lands the sum on the smallest instant there
// is reported success, counted the entry against its bound, and answered
// missing for it at every instant afterwards.
//
// What is swept is what the defect varies with. The strategy, because three of
// the five had it and two did not, so a run that pinned it proved nothing about
// the other three: the round before this one swept seventeen engine kinds
// through two front ends on two clocks with the strategy held fixed, and three
// strategies shipped broken past it. The era, because that decides the sign of
// every deadline the store writes and the sign was being read as the sentinel.
// The ends of the duration, because those decide whether the sum stays in the
// range at all. And the clock's resolution, because rounding a time to live up
// to a tick is a second addition that can leave the range on its own.
//
// The engine kind is pinned here, and it is the dimension that cannot hide
// this: a table stores the deadline it is handed and compares it as a signed
// instant, which the conformance suite holds every table to in
// DeadlinesBeforeTheEpochAreOrdinaryDeadlines and SweepsDeadlinesFromEveryEra.
// Nothing in this file's defect ever reached a table, since a deadline dropped
// by a strategy is a deadline no table is ever asked about.
func TestADeadlineIsAnInstantUnderEveryStrategyOnEveryClock(t *testing.T) {
	ctx := context.Background()

	for _, name := range sweeperStrategies() {
		t.Run(strategyName(name), func(t *testing.T) {
			for _, res := range []struct {
				name  string
				value time.Duration
			}{
				{"an exact clock", -1},
				{"a coarse clock", 0},
			} {
				t.Run(res.name, func(t *testing.T) {
					for _, era := range deadlineEras() {
						t.Run(era.name, func(t *testing.T) {
							for _, c := range deadlineTTLs(era.at.UnixNano()) {
								t.Run(c.name, func(t *testing.T) {
									s, move := deadlineStore(t, name, res.value, era.at)

									wrote := s.clock.NowNanos()
									if err := s.SetTTL(ctx, "k", []byte("v"), c.ttl); err != nil {
										t.Fatal(err)
									}

									info, err := s.Expiration(ctx, "k")
									if err != nil {
										t.Fatal(err)
									}
									if info.State != iqkvs.ExpirationScheduled {
										t.Fatalf("a key written with a time to live reports its expiry as %v, and a time to live is a deadline",
											info.State)
									}
									exp := info.ExpiresAt.UnixNano()
									if exp < wrote {
										t.Errorf("the deadline is %d and the clock read %d when the write took it, so the entry expired before it was written",
											exp, wrote)
									}
									if info.Remaining <= 0 {
										t.Errorf("a key just written has %s remaining of a time to live of %s", info.Remaining, c.ttl)
									}
									if _, ok, err := s.Get(ctx, "k"); err != nil {
										t.Fatal(err)
									} else if !ok {
										t.Fatal("the entry is invisible before its deadline")
									}

									move(exp)
									if _, ok, err := s.Get(ctx, "k"); err != nil {
										t.Fatal(err)
									} else if ok {
										t.Error("the entry is still visible at its deadline")
									}

									// The store is bounded at one and holds one
									// entry that nothing can see, so the next
									// key needs that entry's slot back and the
									// strategy is the only thing that knows
									// where it is.
									before := s.Stats().Expired
									if err := s.Set(ctx, "other", []byte("v")); err != nil {
										t.Fatalf("a store bounded at one whose only entry has expired refused another key: %v", err)
									}
									if got := s.Stats().Expired - before; got != 1 {
										t.Errorf("making room for that key reclaimed %d entries, and one entry had expired", got)
									}
								})
							}
						})
					}
				})
			}
		})
	}
}
