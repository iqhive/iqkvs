package memory

import (
	"bytes"
	"context"
	"encoding/binary"
	"hash/crc32"
	"iter"
	"math"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/clock"
	"github.com/iqhive/iqkvs/internal/goutil"
	ihash "github.com/iqhive/iqkvs/internal/hash"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/memory/internal/arena"
	"github.com/iqhive/iqkvs/memory/internal/bounded"
	"github.com/iqhive/iqkvs/memory/internal/engine"
	"github.com/iqhive/iqkvs/memory/internal/testhook"
)

// These tests are inside the package rather than beside it. One of the two
// properties they hold is about the silence a wholesale replacement takes out,
// and no exported call lets a test hold that silence open across a sweep of its
// own choosing: a load holds it for exactly as long as the load itself takes.
// [watchHub.silenceChanges] does, and running the sweeper inside it is the
// whole test.

// The defect these tests were written for, and what it did.
//
// [store.sweepOnce] asked once, before the first shard, whether anything was
// listening, and then published from inside the loop. A pass is long: at the
// default shard count and the default budget it may reclaim thousands of
// entries, and it holds no subscriber set still while it does. A subscription
// that began after that one question was therefore told about none of the
// entries the rest of the pass reclaimed, and those are removals that happened
// after it subscribed rather than history from before it, which is the only
// thing [store.Watch] says a subscription does not carry.
//
// Reproduced on the tree as it stood, at the default configuration: a
// subscription taken as soon as the pass could be seen to have started was
// announced none of the thousands of entries the pass went on to reclaim, while
// the same subscription taken before the pass was announced all of them.
//
// The second defect is the same site seen from the other end. The pass asked
// whether anybody was listening and not whether per key events were suspended,
// so an expiry reclaimed inside a wholesale replacement was announced from
// inside the silence that exists to stop exactly that.

// sweepWatchBuffer is how many events one of these tests may buffer.
//
// Large enough that a pass cannot fill it, because a lagged subscriber has a
// hole in its stream and a hole would let a missing announcement through as
// though it were a reported loss. Each test below fails on an
// [iqkvs.EventLagged] rather than trusting that.
const sweepWatchBuffer = 1 << 20

// sweptStore returns a store holding n entries that have all expired, and a
// sweep that has not run yet.
//
// The sweep interval is the one field moved off its default, and only because
// these tests drive the pass themselves through [store.Sweep] so that they know
// when it begins and when it ends. A background pass firing in the middle would
// reclaim entries the run is counting on and leave it proving less than it
// says. Everything that decides how long a pass is, which is the shard count
// and the sweep budget, is the default.
func sweptStore(t *testing.T, n int) *Balanced {
	t.Helper()

	s := NewBalanced(Config{Expiration: ExpirationConfig{SweepInterval: time.Hour}})
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})

	ctx := context.Background()
	const ttl = 5 * time.Millisecond
	for i := range n {
		if err := s.SetTTL(ctx, "k"+strconv.Itoa(i), []byte("v"+strconv.Itoa(i)), ttl); err != nil {
			t.Fatal(err)
		}
	}

	// Waited past rather than stepped past with an injected clock, because the
	// coarse clock a default store reads is what decides when an entry is
	// expired and it advances on its own ticker. It is that clock the wait is
	// for, rather than the wall clock, so that a busy machine cannot leave an
	// entry alive.
	waitPast(t, ttl, s.store)
	return s
}

// expiryCollector reads a subscription and records what these tests assert on.
type expiryCollector struct {
	mu sync.Mutex
	// keys is the key of every expiry event delivered, in the order delivered.
	keys []string
	// valueless counts expiries that reached a subscriber which asked for the
	// previous value carrying none, since what a publisher copies has to be
	// decided for the subscribers it is about to deliver to.
	valueless int
	// lagged reports that the ring overflowed, which would put a hole in
	// everything counted above.
	lagged bool
	// other counts events that are not expiries, so that a test can say a run
	// reached the store at all.
	other int
}

func (c *expiryCollector) run(seq iter.Seq2[iqkvs.Event, error]) {
	for e, err := range seq {
		if err != nil {
			return
		}
		c.mu.Lock()
		switch e.Type {
		case iqkvs.EventLagged:
			c.lagged = true
		case iqkvs.EventExpire:
			c.keys = append(c.keys, e.Key)
			if len(e.Prev) == 0 {
				c.valueless++
			}
		case iqkvs.EventPut, iqkvs.EventDelete, iqkvs.EventEvict,
			iqkvs.EventReset, iqkvs.EventResyncRequired:
			c.other++
		}
		c.mu.Unlock()
	}
}

// count returns how many expiries have been delivered so far.
func (c *expiryCollector) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.keys)
}

// watchExpiries subscribes and starts reading, and returns the collector and a
// function that ends the subscription and waits for everything queued.
//
// The subscription is live when [store.Watch] returns, which is before the
// sequence is first ranged over, so a caller that has to know the exact moment
// it began has it here. The iterator looks at its context only once a pass over
// every queue has found nothing, so cancelling it after the last publication
// yields everything still queued rather than dropping it.
func watchExpiries(t *testing.T, s *store) (*expiryCollector, func()) {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	c := &expiryCollector{}
	seq := s.Watch(ctx, iqkvs.WatchOptions{Buffer: sweepWatchBuffer, PrevValue: true})

	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); c.run(seq) }()

	return c, func() {
		cancel()
		wg.Wait()
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.lagged {
			t.Fatalf("the subscription lagged, so this run proves nothing: raise sweepWatchBuffer above %d",
				sweepWatchBuffer)
		}
	}
}

// The property: a subscription that begins while a sweep is running is told
// about the entries the rest of that pass reclaims.
//
// They are removals that happen after the subscription began, so they are the
// subscriber's to hear. The one thing a subscription is documented not to carry
// is what the store held before it existed, and an entry reclaimed after it
// subscribed is not that; see [store.Watch]. A subscriber rebuilding the key
// set from the stream that is not told keeps a key the store no longer has, and
// nothing later in the stream corrects it.
//
// The subscription joins as soon as the pass can be seen to have started, which
// is the first entry the pass reclaims, so what it is owed is everything the
// pass does afterwards. The count it is owed is measured from the store's own
// entry count either side of the run rather than assumed, because how many
// entries a pass takes from a shard depends on where the hashing put them.
//
// Reverted, with the subscriber set read once before the shard loop, this fails
// on the first assertion in every run: the pass reclaims thousands of entries
// after the subscription began and announces none of them.
func TestASubscriberJoiningDuringASweepIsToldAboutTheExpiriesAfterIt(t *testing.T) {
	// The default budget takes 128 entries from each of the default 64 shards,
	// so this is the most one pass can reclaim. Asking for more would leave the
	// surplus for a pass this test never runs rather than making this one
	// longer.
	const entries = 64 * 128

	s := sweptStore(t, entries)
	before := s.entries.held()

	swept := make(chan struct{})
	go func() {
		defer close(swept)
		s.Sweep()
	}()

	// The pass has started once the first entry has gone. Publication for that
	// entry has not happened yet or has only just happened, so what follows is
	// almost the whole pass.
	//
	// The yield is what makes this work on one processor. A bare spin holds the
	// only one until the scheduler preempts it, by which time the whole pass has
	// run and there is nothing left to be owed, so the test would fail for a
	// reason that is about the machine rather than about the store.
	for s.entries.held() == before {
		runtime.Gosched()
	}

	c, stop := watchExpiries(t, s.store)
	atJoin := s.entries.held()

	<-swept
	after := s.entries.held()
	stop()

	owed := atJoin - after
	got := c.count()
	switch {
	case owed <= 0:
		// The subscription lost the race with the pass, so there is nothing this
		// run could have been owed. That is a fact about how the machine
		// scheduled the two goroutines and not about the store, so it is a skip
		// rather than a failure; the property itself is held unconditionally by
		// TestASubscriberJoiningWhileASweepIsParkedIsToldAboutTheWholePass,
		// which parks the sweeper instead of racing it.
		t.Skipf("the pass had already finished when the subscription began, so this run tested nothing: "+
			"%d entries before it, %d when the subscription began, %d after", before, atJoin, after)
	case int64(got) < owed:
		t.Errorf("the subscriber was told about %d of the %d entries the pass reclaimed after it subscribed: "+
			"an entry reclaimed after a subscription began is that subscriber's event to hear", got, owed)
	}

	c.mu.Lock()
	valueless := c.valueless
	c.mu.Unlock()
	if valueless > 0 {
		t.Errorf("%d of %d expiries reached a subscriber that asked for the previous value carrying none: "+
			"what a publisher copies has to be decided for the subscribers it is about to deliver to",
			valueless, got)
	}
}

// The same property under a chosen schedule rather than under a race the test
// has to win, for the build that has the hooks in it.
//
// The sweeper is parked at the first entry it reclaims, between the entry going
// and anything being decided about who to tell, and the subscription is taken
// while it waits there. Every entry the pass reclaims is therefore reclaimed
// after the subscription began, so the subscriber is owed all of them and the
// assertion is an equality rather than a bound.
//
// Reverted, the sweeper still parks here and the subscriber is still there when
// it is released, and it is told nothing at all.
func TestASubscriberJoiningWhileASweepIsParkedIsToldAboutTheWholePass(t *testing.T) {
	if !testhook.Enabled {
		t.Skip("needs -tags iqkvs_testhooks to park the sweeper between reclaiming an entry and publishing it")
	}

	// Fewer entries than the pass could take, because the schedule rather than
	// the length of the pass is what puts the subscription inside it, and a
	// shorter pass makes the run quicker without weakening it.
	const entries = 512

	s := sweptStore(t, entries)
	before := s.entries.held()

	reclaimed := testhook.NewBarrier("sweep.reclaimed")
	defer reclaimed.Close()

	swept := make(chan struct{})
	go func() {
		defer close(swept)
		s.Sweep()
	}()
	reclaimed.Wait(1)

	c, stop := watchExpiries(t, s.store)

	reclaimed.Release()
	<-swept
	after := s.entries.held()
	stop()

	owed := before - after
	got := c.count()
	if owed == 0 {
		t.Fatal("the pass reclaimed nothing, so this run tested nothing")
	}
	if int64(got) != owed {
		t.Errorf("the subscriber was told about %d of the %d entries a pass reclaimed entirely after it "+
			"subscribed: the set to publish to is the one live when the event is published, not the one "+
			"live when the pass began", got, owed)
	}
}

// The property: an expiry is suspended while the store is being replaced
// wholesale, exactly as a put, a delete and an eviction are.
//
// A wholesale replacement announces itself with one [iqkvs.EventReset] and
// silences the per key events of the replacement itself, because a subscriber
// following them would rebuild a state the store never had; see
// [watchHub.silenceChanges]. The sweeper honoured no such thing: it asked
// whether anybody was listening, which is a different question, so an entry
// whose deadline passed during a load was announced from inside the silence and
// then voided by the reset that followed it.
//
// The second half of the run is the control. A store that announced nothing
// because nothing was listening would pass the first assertion for the wrong
// reason, so the same subscriber is shown an expiry swept outside the silence.
//
// Reverted, this fails on the first assertion every time, with no load and no
// race to win: holding the silence and sweeping delivers the expiry.
func TestAnExpiryIsSilencedWhileTheStoreIsBeingReplaced(t *testing.T) {
	s := sweptStore(t, 1)

	c, stop := watchExpiries(t, s.store)

	release := s.hub.silenceChanges()
	s.Sweep()
	release()

	// A second entry, expired and swept with nothing silencing anything, so
	// that the subscription is shown to be one an expiry does reach.
	ctx := context.Background()
	const ttl = 5 * time.Millisecond
	if err := s.SetTTL(ctx, "control", []byte("v"), ttl); err != nil {
		t.Fatal(err)
	}
	waitPast(t, ttl, s.store)
	s.Sweep()
	stop()

	// Classified after the stream has been settled by stop rather than read off
	// the collector between the two sweeps. A subscriber consumes on its own
	// goroutine, so a count taken the moment the silence lifts says how far the
	// reader has got and not what was published, and a published event that had
	// not been consumed yet would read as an event that was never sent.
	c.mu.Lock()
	defer c.mu.Unlock()
	var silenced, control int
	for _, k := range c.keys {
		if k == "control" {
			control++
			continue
		}
		silenced++
	}
	if silenced > 0 {
		t.Errorf("%d expiries were announced from inside a replacement's silence: every per key event is "+
			"suspended while the store is being replaced, and an expiry is one of them", silenced)
	}
	if control != 1 {
		t.Errorf("the subscriber was told about the expiry swept outside the silence %d times rather than "+
			"once, so the silenced half of this run proves nothing: it saw %v", control, c.keys)
	}
}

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

// Sweeping by hand reclaims every time it is called, under every strategy.
//
// The property it protects is that a strategy governs when the store sweeps of
// its own accord and is not a veto over the caller. A schedule that also gated
// Sweep would make the second of two consecutive calls do nothing, because the
// first one files every shard forward to its next deadline, and a program that
// has just expired a great many entries and asks twice for the memory back
// would get it once.
func TestSweepingByHandReclaimsEveryTime(t *testing.T) {
	for _, name := range sweeperStrategies() {
		t.Run(strategyName(name), func(t *testing.T) {
			s := NewBalanced(Config{Expiration: ExpirationConfig{
				Sweeper:       name,
				SweepInterval: time.Hour,
			}})
			defer closeStore(t, s)

			for round := range 3 {
				expireEverything(t, s.store, 16)
				s.Sweep()
				if held := s.Stats().Entries; held != 0 {
					t.Fatalf("round %d: sweeping by hand left %d of 16 expired entries", round, held)
				}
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
					waitPast(t, ttl, s.store)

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
				switch _, ok, err := s.Get(ctx, "k"+strconv.Itoa(i)); {
				case err != nil:
					t.Fatal(err)
				default:
					if ok {
						t.Fatalf("k%d had expired and a read returned it", i)
					}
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
			waitPast(t, ttl, s.store)

			// Half the keys come back as entries that do not expire at all, and
			// half as entries whose new deadline is beyond any run of this test.
			// Both are replacements the stale record must not touch, and they
			// fail differently: one has no deadline for a sweep to test against
			// and one has a later one.
			for i := range 32 {
				key := "k" + strconv.Itoa(i)
				var err error
				switch i % 2 {
				case 0:
					err = s.Set(ctx, key, []byte("new"))
				default:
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

// How often a store looks for expired entries changes what it reclaims and
// never what it answers, under every strategy.
//
// It is the third of the three invariants, and it is the one that says a
// strategy is a memory decision. Two stores are given the same program and
// nothing but the cleanup schedule between them: one is left to sweep on the
// default interval, and one is given an interval no run can reach. They must
// agree exactly on what an operation can see, and they are free to disagree on
// what is still occupying space.
func TestUnderEveryStrategyTheCleanupScheduleChangesReclamationAndNotAnswers(t *testing.T) {
	ctx := context.Background()
	const ttl = 5 * time.Millisecond

	for _, name := range sweeperStrategies() {
		t.Run(strategyName(name), func(t *testing.T) {
			build := func(interval time.Duration) *Balanced {
				s := NewBalanced(Config{Expiration: ExpirationConfig{
					Sweeper:       name,
					SweepInterval: interval,
				}})
				t.Cleanup(func() { closeStore(t, s) })
				return s
			}
			// One millisecond is short enough that a run of this test contains
			// many passes, and one hour is longer than any run, so the pair
			// brackets whatever a machine does in between.
			eager, idle := build(time.Millisecond), build(time.Hour)

			for i := range 64 {
				key := "k" + strconv.Itoa(i)
				for _, s := range []*Balanced{eager, idle} {
					var err error
					switch i % 2 {
					case 0:
						err = s.SetTTL(ctx, key, []byte("v"), ttl)
					default:
						err = s.Set(ctx, key, []byte("v"))
					}
					if err != nil {
						t.Fatal(err)
					}
				}
			}
			waitPast(t, ttl, eager.store, idle.store)
			// And the eager store has swept since, under every strategy that
			// sweeps of its own accord. A wait on the clocks ends a tick past
			// the deadline, which can be before the eager store's schedule has
			// taken a pass that saw it, and two stores neither of which has
			// reclaimed anything agree whatever a pass would have done to an
			// answer. Two passes, because the first to finish may have begun
			// before its clock passed the deadline.
			if d := eager.sweeping.Load(); d == nil || d.wakes {
				from := eager.Stats().SweepRuns
				giveUp := time.Now().Add(10 * time.Second)
				for eager.Stats().SweepRuns < from+2 {
					if time.Now().After(giveUp) {
						t.Fatal("the store that sweeps every millisecond has not finished two passes in ten seconds")
					}
					time.Sleep(time.Millisecond)
				}
			}

			for i := range 64 {
				key := "k" + strconv.Itoa(i)
				gotEager, okEager, err := eager.Get(ctx, key)
				if err != nil {
					t.Fatal(err)
				}
				gotIdle, okIdle, err := idle.Get(ctx, key)
				if err != nil {
					t.Fatal(err)
				}
				if okEager != okIdle || string(gotEager) != string(gotIdle) {
					t.Fatalf("%s reads back as (%q, %v) on a store that sweeps often and (%q, %v) on one that does not",
						key, gotEager, okEager, gotIdle, okIdle)
				}
				if okEager != (i%2 == 1) {
					t.Fatalf("%s reads back as present=%v, and only the persistent half should survive", key, okEager)
				}
			}

			nEager, err := eager.Len(ctx)
			if err != nil {
				t.Fatal(err)
			}
			nIdle, err := idle.Len(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if nEager != nIdle {
				t.Errorf("the two schedules disagree about how many entries are there: %d and %d", nEager, nIdle)
			}
		})
	}
}

// The lazy strategy reclaims nothing in the background, and the strategies that
// are not lazy do.
//
// The property it protects is that the name selects the strategy rather than
// being recorded and ignored. Lazy is the one strategy whose whole behaviour is
// an absence, so it is the one a store can appear to honour while doing
// something else entirely: a store that filed the name and swept the way it
// always had passes every test that asks whether reclamation happens, and fails
// only this one.
//
// The two halves are run against the same interval and the same program, so the
// only thing between them is the name.
func TestOnlyTheLazyStrategyLeavesTheMemoryAlone(t *testing.T) {
	ctx := context.Background()
	const (
		ttl      = 5 * time.Millisecond
		interval = time.Millisecond
	)

	for _, name := range sweeperStrategies() {
		t.Run(strategyName(name), func(t *testing.T) {
			s := NewBalanced(Config{Expiration: ExpirationConfig{
				Sweeper:       name,
				SweepInterval: interval,
			}})
			defer closeStore(t, s)

			for i := range 64 {
				if err := s.SetTTL(ctx, "k"+strconv.Itoa(i), []byte("v"), ttl); err != nil {
					t.Fatal(err)
				}
			}

			// Generous, because what is being waited for is a background pass
			// on a machine four other test binaries may be sharing. The lazy
			// case waits exactly as long and asserts that nothing happened.
			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) && s.Stats().Entries > 0 {
				time.Sleep(interval)
			}

			held := s.Stats().Entries
			if name == "lazy" {
				if held != 64 {
					t.Errorf("the lazy strategy reclaimed %d of 64 entries in the background, and it reclaims nothing",
						64-held)
				}
				return
			}
			if held != 0 {
				t.Errorf("the %s strategy left %d of 64 expired entries after sweeping in the background for %s",
					strategyName(name), held, 5*time.Second)
			}
		})
	}
}

// A strategy names the keys whose deadline has passed, and no others.
//
// This is the seam criterion 14 is about, held to what a pass names rather
// than to what it eventually reclaims, which is why it drives the driver over a
// reclaim function that records what it was asked instead of over a table. A
// pass that ignored the strategy and swept every shard would reclaim exactly as
// much and would leave the field a label; a pass that named a whole shard
// because one key in it was due would make the wheel and the heap two names for
// the same walk. That is the shape this fails on.
//
// It also pins the two ends of the contract the store depends on. A key is
// named once and then dropped, so a pass cannot offer the same key for ever,
// and the moment a strategy reports is never later than a deadline it is
// holding, so a store sleeping until that moment cannot sleep through one.
//
// The same program is played from every era, because the era is what decides
// the sign of the deadlines in it and the sign is what three of these
// strategies were reading as the sentinel that means "no deadline". Played from
// the one plausible reading in the present day that this test used to have
// written into it, all four strategies name the same keys; played from a
// reading before the epoch, three of them named nothing at all, because each
// had dropped every deadline as it was filed. What the sequence must not depend
// on is where the clock is, so it is asserted against one written expectation
// from all of them.
func TestAStrategyNamesTheKeysWhoseDeadlineHasPassed(t *testing.T) {
	const (
		shards = 4
		ms     = int64(time.Millisecond)
	)

	for _, name := range SweeperStrategies() {
		t.Run(name, func(t *testing.T) {
			for _, era := range deadlineEras() {
				t.Run(era.name, func(t *testing.T) {
					// The eras are tick boundaries of the wheel's default
					// resolution, so that a timing wheel's ticks line up with
					// the offsets below and the test is about the schedule
					// rather than about where a division happened to fall.
					base := era.at.UnixNano()
					namesTheKeysThatAreDue(t, name, shards, base, ms)
				})
			}
		})
	}
}

// namesTheKeysThatAreDue plays one program of deadlines against one strategy
// from one era, and holds it to what it names and to what it reports.
func namesTheKeysThatAreDue(t *testing.T, name string, shards int, base, ms int64) {
	t.Helper()

	d := newSweepDriver(name, shards)
	if d == nil {
		t.Fatalf("%q built no driver, and the configuration offers it", name)
	}

	if name == "lazy" {
		// It files nothing and holds nothing, which is what it
		// documents about itself and what the store reads to decide
		// whether to run a goroutine at all.
		if d.wakes {
			t.Fatalf("the lazy strategy says it reclaims, and it reclaims nothing")
		}
		named, next := stepNaming(t, d, base)
		if len(named) != 0 {
			t.Fatalf("the lazy strategy named %v, and it names nothing", named)
		}
		if next != 0 {
			t.Fatalf("the lazy strategy reported a deadline of %d, and it holds none", next)
		}
		return
	}

	// Three keys in one part at three deadlines and one in another, so
	// that a pass which named whole parts rather than the keys inside
	// them is caught by the first step that finds one key of three due.
	for _, f := range []struct {
		part     int
		key      string
		deadline int64
	}{
		{0, "a", base + 10*ms},
		{0, "b", base + 20*ms},
		{0, "c", base + 30*ms},
		{1, "d", base + 20*ms},
	} {
		d.record(f.part, f.key, f.deadline)
	}

	step := func(now int64, want []string) {
		t.Helper()
		named, next := stepNaming(t, d, now)
		if !slices.Equal(named, want) {
			t.Fatalf("at %s the pass named %v rather than %v",
				time.Duration(now-base), named, want)
		}
		// The moment a strategy reports is never later than a deadline
		// it is holding, because a store sleeping until that moment
		// would otherwise sleep through one.
		if earliest := earliestHeld(d, now); earliest != 0 && (next == 0 || next > earliest) {
			t.Fatalf("at %s the pass reported %d while it still holds a deadline at %s",
				time.Duration(now-base), next, time.Duration(earliest-base))
		}
	}

	// Nothing is due yet, and nothing was seeded as due either: a
	// strategy that is told every deadline has no reason to look at a
	// key it has not been given.
	step(base, nil)
	step(base+10*ms, []string{"0/a"})
	step(base+20*ms, []string{"0/b", "1/d"})
	// The key already named is not named again, because a strategy
	// drops a key when it offers it.
	step(base+20*ms, nil)
	step(base+40*ms, []string{"0/c"})
	step(base+40*ms, nil)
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

// earliestHeld returns the earliest deadline the driver still holds, by asking
// every part what it would report.
func earliestHeld(d *sweepDriver, now int64) int64 {
	var earliest int64
	for i := range d.parts {
		p := &d.parts[i]
		p.mu.Lock()
		_, next := p.sw.Step(now, 0, nil)
		p.mu.Unlock()
		earliest = earlierDeadline(earliest, next)
	}
	return earliest
}

// The schedule sleeps until the moment the strategy named, and no longer than
// the interval, and no shorter than the clock can move.
//
// The property it protects is that the moment a strategy reports is actually
// used. A loop that armed its timer at the interval whatever the strategy said
// would reclaim on the same schedule as a store that named none, which is the
// difference between the four strategies costing something and meaning
// something, and no test that only watches entries disappear can tell the two
// apart.
//
// Both bounds are asserted as well, because both are about the store rather
// than the strategy. A schedule that slept longer than the interval would
// reclaim later than no strategy at all, since a strategy only learns a shard's
// deadline by looking at that shard and cannot hear about a write into one it
// has just left. A schedule that slept for less than the clock's resolution
// would wake inside the tick it just woke in, read the same instant and see the
// same entries.
func TestTheScheduleSleepsUntilTheMomentTheStrategyNamed(t *testing.T) {
	const interval = time.Second

	for _, era := range deadlineEras() {
		// The room left above the clock reading, asked in a way that has room
		// itself: a subtraction from the top of the range to a reading below
		// the epoch is the very overflow this test is about.
		if now := era.at.UnixNano(); now > 0 && math.MaxInt64-now < int64(2*interval) {
			// The offsets this table adds to the clock would leave the range
			// from an era this near the end of it, and a case whose input is
			// not the one its name says proves nothing. What such an era is
			// for, a deadline further from the clock than the difference of
			// the two can hold, is the arm below.
			continue
		}
		t.Run(era.name, func(t *testing.T) {
			s := scheduleStore(t, era.at, interval)

			now := s.clock.NowNanos()
			for _, c := range []struct {
				name string
				next int64
				want time.Duration
			}{
				{"nothing pending", 0, interval},
				{"already due", now - int64(time.Second), interval},
				{"due at this instant", now, interval},
				{"beyond the interval", now + int64(2*interval), interval},
				{"exactly the interval away", now + int64(interval), interval},
				{"inside the interval", now + int64(250*time.Millisecond), 250 * time.Millisecond},
				{"inside one tick of the clock", now + int64(time.Millisecond), 10 * time.Millisecond},
			} {
				t.Run(c.name, func(t *testing.T) {
					if got := s.sweepWait(c.next, now, interval); got != c.want {
						t.Errorf("a deadline %s away arms the timer for %s rather than %s",
							time.Duration(c.next-now), got, c.want)
					}
				})
			}
		})
	}

	// A deadline at the end of the range, which is what a time to live longer
	// than the range leaves once the addition that computes it saturates. From
	// a clock set before the epoch it is further away than the difference of
	// the two can say, and the wrap made it read as long past: the schedule
	// armed its timer for one tick of the clock and woke to find nothing due,
	// over and over, instead of sleeping the interval out. Both eras are here
	// because what this asserts is that they answer the same.
	t.Run("a deadline at the end of the range", func(t *testing.T) {
		for _, era := range deadlineEras() {
			t.Run(era.name, func(t *testing.T) {
				s := scheduleStore(t, era.at, interval)
				now := s.clock.NowNanos()
				if now == math.MaxInt64 {
					t.Fatal("the clock is already at the end of the range, so nothing here is about a deadline still to come")
				}
				if got := s.sweepWait(math.MaxInt64, now, interval); got != interval {
					t.Errorf("the furthest deadline there is arms the timer for %s rather than the interval of %s", got, interval)
				}
			})
		}
	})
}

// scheduleStore is a store whose schedule a test can ask about without
// anything running: the clock is the era's and does not move, and the sweep
// interval is the one the answers are measured against.
func scheduleStore(t *testing.T, at time.Time, interval time.Duration) *store {
	t.Helper()
	return storeOf(t, NewBalanced(Config{
		Clock: clock.NewFake(at),
		Expiration: ExpirationConfig{
			SweepInterval:   interval,
			ClockResolution: 10 * time.Millisecond,
		},
	}))
}

// A store that named no strategy is the store this package always had.
//
// The property it protects is that the option is free when it is off. Nothing
// is built, so no pass takes a lock that did not exist, and the background loop
// is the fixed ticker it was rather than a schedule that happens to agree with
// one. A driver built for the empty name would satisfy every other test here
// and quietly put a mutex and a strategy on the path of every store in the
// repository.
func TestNamingNoStrategyBuildsNothing(t *testing.T) {
	s := NewBalanced(Config{})
	defer closeStore(t, s)

	if d := s.sweeping.Load(); d != nil {
		t.Fatalf("a store that named no strategy built the %q driver", d.strategy)
	}
	if err := s.SetTTL(context.Background(), "k", []byte("v"), time.Minute); err != nil {
		t.Fatal(err)
	}
	if d := s.sweeping.Load(); d != nil {
		t.Errorf("an expiring write built the %q driver on a store that named no strategy", d.strategy)
	}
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
	waitPast(t, ttl, s)
}

// waitPast waits until the clock of each store given is past every deadline a
// write with this time to live has made on it so far.
//
// It waits on the store's clock and not on the wall clock, because the store's
// clock is what decides whether an entry has expired, and the two are not the
// same clock. A default store reads a coarse clock that a goroutine of its own
// refreshes on a ticker, so it reaches an instant only once that goroutine has
// been given a processor, which on a busy machine can be long after the wall
// clock did. A wait on the wall clock ends at the waiter's first turn after its
// deadline whatever the refreshing goroutine has done, so no amount of
// generosity makes it a wait for the store; see
// TestWaitingForAnEntryToExpireWaitsForTheStoresClock.
//
// The instant waited for is worked out from the store's arithmetic rather than
// read out of the table. A deadline already written is a fresh reading of the
// clock underneath taken at the write, which is no later than a fresh reading
// taken now, plus the time to live rounded up to a tick, which is less than a
// tick more than the time to live. It is the fresh reading and not the one the
// store compares against, because that one can lag the other by any amount; see
// [clock.Source.Fresh]. A write path that filed a later deadline than that is
// one whose entries the assertion after the wait finds still there, rather than
// one the wait outlasts. So is a clock underneath that went backwards between
// the write and the wait, which on the system clock is the wall clock being
// stepped back, and which no wait here can allow for.
//
// The patience is not a window the wait is expected to need: an ordinary wait
// ends a tick after the deadline. It turns a store clock that has stopped,
// which no wait outlasts, into a failure that says so, rather than into a sweep
// that reclaims nothing or a hang until the test binary times out.
func waitPast(t *testing.T, ttl time.Duration, stores ...*store) {
	t.Helper()
	const patience = 10 * time.Second

	until := make([]int64, len(stores))
	for i, s := range stores {
		until[i] = s.clock.Fresh() + int64(ttl) + int64(s.clock.Resolution())
	}
	giveUp := time.Now().Add(patience)
	for i, s := range stores {
		for s.clock.NowNanos() < until[i] {
			if time.Now().After(giveUp) {
				t.Fatalf("the store's clock has not passed a deadline %v away in %v of waiting", ttl, patience)
			}
			time.Sleep(time.Millisecond)
		}
	}
}

// heldClock is the system clock with a hold a test can put on it: the first
// reading taken after the hold goes on waits until it lifts, and every other
// reading is taken at once.
//
// Put on once a store's clock has started, while the test's goroutine reads no
// clock, it holds the goroutine that refreshes that clock, because that is the
// only reader left: a store reads [Config.Clock] from that goroutine and from a
// write that files a deadline, and the test is making none. Only that first
// reading is held, so that the test's writes still read the clock once the
// refreshing goroutine is the one waiting. That is the store as an
// oversubscribed machine leaves it when the refreshing goroutine is waiting for
// a processor and the test's goroutine is not: the wall clock goes on, and the
// instant the store compares deadlines against stays where it was.
type heldClock struct {
	held    atomic.Bool
	inside  chan struct{}
	release chan struct{}
	once    sync.Once
}

func newHeldClock() *heldClock {
	return &heldClock{inside: make(chan struct{}, 1), release: make(chan struct{})}
}

// Now returns the time, once the hold has lifted if this is the reading it was
// put on for.
func (c *heldClock) Now() time.Time {
	if c.held.CompareAndSwap(true, false) {
		c.inside <- struct{}{}
		<-c.release
	}
	return time.Now()
}

// lift takes the hold off for good. It is safe to call more than once.
func (c *heldClock) lift() { c.once.Do(func() { close(c.release) }) }

// Waiting for an entry to expire waits for the store's clock.
//
// It holds the helper every test in this file calls when it needs entries to
// have expired. What those tests assert next, that a sweep reclaims an entry or
// that a read does not return one, is decided against the store's clock, so the
// wait has to end with that clock past the deadline. A default store's clock is
// refreshed by a goroutine of its own, and it is behind the wall clock by however
// long that goroutine waits for a processor. The helper used to wait twenty
// times the time to live by the wall clock instead, and on the Windows race leg
// the wait ended first: TestEveryStrategyReclaimsEntriesFromEveryWritePath swept
// against an instant from before the deadline and reported every entry it wrote
// as having survived. Stopping the whole process on Linux for longer than that
// wait, so that the test's goroutine and the refreshing one become runnable
// together and the test's can run first, does the same, and does it under the
// lazy strategy as well as the heap one: a sweep by hand walks every shard and
// asks no strategy which keys are due, so which strategy failed was chance.
//
// Here the refreshing goroutine is held inside its reading of the clock for
// twice as long as that wall-clock wait, which is the same state arranged on
// purpose rather than reached by losing a race.
func TestWaitingForAnEntryToExpireWaitsForTheStoresClock(t *testing.T) {
	const ttl = 5 * time.Millisecond
	ctx := context.Background()

	clk := newHeldClock()
	s := NewBalanced(Config{Clock: clk, Expiration: ExpirationConfig{SweepInterval: time.Hour}})
	defer closeStore(t, s)
	// Lifted before the store is closed, because Close waits for the goroutine
	// the hold is keeping.
	defer clk.lift()

	// An entry that outlives the test starts the store's clock, and reads the
	// clock underneath on the way. The hold goes on after it, so that it is the
	// refreshing goroutine that waits and not this one.
	if err := s.SetTTL(ctx, "outlives", []byte("v"), time.Hour); err != nil {
		t.Fatal(err)
	}
	clk.held.Store(true)
	select {
	case <-clk.inside:
	case <-time.After(10 * time.Second):
		t.Fatal("the goroutine that refreshes the store's clock never read the clock")
	}
	// The refreshing goroutine is held, so the store goes on reading the
	// instant it had until the hold lifts, and the deadline below is a time to
	// live after the write, which is later.
	if err := s.SetTTL(ctx, "expires", []byte("v"), ttl); err != nil {
		t.Fatal(err)
	}
	info, err := s.Expiration(ctx, "expires")
	if err != nil || info.State != iqkvs.ExpirationScheduled {
		t.Fatalf("an entry just written with a time to live reports %v (%v)", info.State, err)
	}
	deadline := info.ExpiresAt.UnixNano()
	time.AfterFunc(40*ttl, clk.lift)
	waitPast(t, ttl, s.store)

	if now := s.clock.NowNanos(); now < deadline {
		t.Errorf("the wait for an entry to expire ended with the store's clock %v short of its deadline",
			time.Duration(deadline-now))
	}
	s.Sweep()
	if n := s.Stats().Entries; n != 1 {
		t.Errorf("after the wait for one of two entries to expire, a sweep left %d of them", n)
	}
}

// A key is not gone before its time to live, however far the store's clock lags
// the clock underneath it when the key is written.
//
// The promise is the package's: an expiry rounds up, never down, so a key never
// disappears earlier than the caller asked. A default store reads the time on
// its read path from a coarse clock, which is a word a goroutine of its own
// refreshes from the clock underneath once a tick, and every write used to
// measure its deadline from that word as well. The word lags the clock
// underneath by up to a tick while the refresh keeps time, by however long the
// refreshing goroutine waits for a processor when it does not, and, until the
// first write that carries a deadline starts the refresh, by however long the
// store has existed, because every write path worked its deadline out before it
// started the clock. A deadline measured from a lagging reading is early by the
// lag, and once the refresh catches up the key is gone that much before its time
// to live. Rounding the time to live up to a whole tick, which is what was meant
// to cover the lag, adds less than a tick, so it covered none of the three. On
// the system clock the third lost every first expiring write on a store that had
// been idle for longer than the write's time to live: the write returned, and
// the next read missed.
//
// The clock underneath is a fake, so that how far the word lags at the write is
// set here rather than by the scheduler, and the resolution is an hour, so that
// the refresh never runs on its ticker while a case is in progress. The only
// refreshes are the ones the store's own Start takes and the ones taken here by
// hand, each standing for the refresh catching up.
func TestAKeyIsNotGoneBeforeItsTimeToLiveHoweverFarTheStoresClockLags(t *testing.T) {
	ctx := context.Background()
	const (
		tick = time.Hour
		// A whole number of ticks, so that rounding moves no deadline and the
		// instant the key is due is exactly a time to live after the write.
		ttl = 2 * tick
	)

	for _, lag := range []struct {
		name string
		// arrange leaves the store's clock lagging the clock underneath.
		arrange func(t *testing.T, s *Balanced, under *clock.Fake)
	}{
		{"the first expiring write on a store that sat idle", func(t *testing.T, s *Balanced, under *clock.Fake) {
			under.Advance(3 * tick)
		}},
		{"a refresh due within the tick", func(t *testing.T, s *Balanced, under *clock.Fake) {
			startClock(t, s)
			under.Advance(tick - time.Minute)
		}},
		{"a refresh several ticks late", func(t *testing.T, s *Balanced, under *clock.Fake) {
			startClock(t, s)
			under.Advance(5 * tick)
		}},
	} {
		for _, path := range []struct {
			name  string
			write func(*testing.T, *Balanced)
		}{
			{"one key", func(t *testing.T, s *Balanced) {
				if err := s.SetTTL(ctx, "k", []byte("v"), ttl); err != nil {
					t.Fatal(err)
				}
			}},
			{"a batch", func(t *testing.T, s *Balanced) {
				if err := s.SetMany(ctx, []iqkvs.SetItem{{Key: "k", Value: []byte("v"), TTL: ttl}}); err != nil {
					t.Fatal(err)
				}
			}},
			{"a touch", func(t *testing.T, s *Balanced) {
				if ok, err := s.Touch(ctx, "k", ttl); err != nil || !ok {
					t.Fatalf("a touch of a present key reported (%v, %v)", ok, err)
				}
			}},
		} {
			t.Run(lag.name+"/"+path.name, func(t *testing.T) {
				under := clock.NewFake(time.Unix(1_000_000_000, 0))
				s := NewBalanced(Config{Clock: under, Expiration: ExpirationConfig{
					ClockResolution: tick,
					SweepInterval:   100 * tick,
				}})
				defer closeStore(t, s)
				if path.name == "a touch" {
					// Persistent, so that it starts no clock.
					if err := s.Set(ctx, "k", []byte("v")); err != nil {
						t.Fatal(err)
					}
				}

				lag.arrange(t, s, under)
				path.write(t, s)
				s.coarse.Tick()

				// No time has passed on the clock underneath since the write.
				if _, ok, err := s.Get(ctx, "k"); err != nil || !ok {
					t.Fatalf("read back as soon as it was written, the key was gone with all %v of its time to live to run (err %v)",
						ttl, err)
				}
				under.Advance(ttl - time.Nanosecond)
				s.coarse.Tick()
				if _, ok, err := s.Get(ctx, "k"); err != nil || !ok {
					t.Fatalf("the key was gone with a nanosecond of its %v time to live to run (err %v)", ttl, err)
				}
				// And it does expire, so that a deadline put off for ever is not
				// what passes the two reads above.
				under.Advance(time.Nanosecond)
				s.coarse.Tick()
				if _, ok, err := s.Get(ctx, "k"); err != nil || ok {
					t.Errorf("the key was still there once its %v time to live had run (err %v)", ttl, err)
				}
			})
		}
	}
}

// startClock starts a store's clock with a write whose deadline outlives the
// test, and leaves the clock reading what the clock underneath reads.
func startClock(t *testing.T, s *Balanced) {
	t.Helper()
	if err := s.SetTTL(context.Background(), "starts the clock", []byte("v"), 1000*time.Hour); err != nil {
		t.Fatal(err)
	}
	if !s.coarse.Started() {
		t.Fatal("a write that carries a deadline did not start the store's clock")
	}
	s.coarse.Tick()
}

// Expiration says how long a key has left from the clock underneath, not from
// the store's lagging clock, and says a key whose deadline that clock has
// passed is gone.
//
// A deadline is measured from a fresh reading of the clock underneath, and the
// store's own clock is a word that lags that clock; see [clock.Source.Fresh].
// Remaining was the deadline less the word, so it was the time to live plus
// however far the word lagged: more time than the key had, and more than the
// bound the conformance suite holds a store to once the lag passed the
// store's resolution. ExpiresAt, the deadline itself, was right, so the two
// halves of one answer disagreed about when the key would go. And a key whose
// deadline the clock underneath had passed was still reported scheduled, with
// time left, for as long as the word had not caught up.
//
// The answer is now measured from one fresh reading: Remaining is the deadline
// less that reading, so ExpiresAt less Remaining is the instant the answer was
// taken, and a key whose deadline is behind that reading is missing. The store
// raises its word to the reading as it says so, so that a read after the
// answer does not contradict it.
//
// The clock underneath is a fake and the resolution an hour, so that how far
// the word lags is set here; see
// TestAKeyIsNotGoneBeforeItsTimeToLiveHoweverFarTheStoresClockLags.
func TestExpirationMeasuresWhatIsLeftFromTheClockUnderneath(t *testing.T) {
	ctx := context.Background()
	const (
		tick = time.Hour
		ttl  = 2 * tick
	)
	for _, lag := range []struct {
		name string
		by   time.Duration
	}{
		{"a refresh due within the tick", tick - time.Minute},
		{"a refresh several ticks late", 5 * tick},
	} {
		t.Run(lag.name, func(t *testing.T) {
			under := clock.NewFake(time.Unix(1_000_000_000, 0))
			s := NewBalanced(Config{Clock: under, Expiration: ExpirationConfig{
				ClockResolution: tick,
				SweepInterval:   100 * tick,
			}})
			defer closeStore(t, s)
			startClock(t, s)
			under.Advance(lag.by)

			if err := s.SetTTL(ctx, "k", []byte("v"), ttl); err != nil {
				t.Fatal(err)
			}
			written := under.Now()

			for _, step := range []struct {
				after time.Duration
				left  time.Duration
			}{{0, ttl}, {ttl - 30*time.Minute, 30 * time.Minute}} {
				under.Set(written.Add(step.after))
				info, err := s.Expiration(ctx, "k")
				if err != nil {
					t.Fatal(err)
				}
				if info.State != iqkvs.ExpirationScheduled {
					t.Fatalf("%v after the write, with %v of its time to live to run, the key is %v",
						step.after, step.left, info.State)
				}
				if info.Remaining != step.left {
					t.Errorf("%v after the write, Remaining = %v, and the key has %v left; the store's clock is %v behind",
						step.after, info.Remaining, step.left, time.Duration(under.NowNanos()-s.coarse.NowNanos()))
				}
				if want := written.Add(ttl); !info.ExpiresAt.Equal(want) {
					t.Errorf("ExpiresAt = %v, want the write plus its time to live, %v", info.ExpiresAt, want)
				}
				if at := info.ExpiresAt.Add(-info.Remaining); !at.Equal(under.Now()) {
					t.Errorf("ExpiresAt less Remaining is %v, and the answer was given at %v", at, under.Now())
				}
			}

			// What a read reports is the same deadline.
			vv, ok, err := s.GetVersioned(ctx, "k")
			if err != nil || !ok {
				t.Fatalf("a versioned read of a key with time to run reported (%v, %v)", ok, err)
			}
			if want := written.Add(ttl); !vv.ExpiresAt.Equal(want) {
				t.Errorf("a versioned read reports ExpiresAt = %v, want %v", vv.ExpiresAt, want)
			}

			// The clock underneath reaches the deadline and the word has not.
			under.Set(written.Add(ttl))
			if _, ok, err := s.Get(ctx, "k"); err != nil || !ok {
				t.Fatalf("with the store's clock behind the deadline a read found nothing (err %v), so this case proves nothing", err)
			}
			info, err := s.Expiration(ctx, "k")
			if err != nil {
				t.Fatal(err)
			}
			if info.State != iqkvs.ExpirationMissing {
				t.Fatalf("at its deadline the key is reported %v, with %v remaining", info.State, info.Remaining)
			}
			if _, ok, err := s.Get(ctx, "k"); err != nil || ok {
				t.Errorf("Expiration reported the key gone and a read after it found it (err %v)", err)
			}
		})
	}
}

// Touch, GetAndTouch and Persist do not bring back a key whose deadline the
// clock underneath has passed, however far the store's own clock lags.
//
// Each of them used to decide whether the key was there against the store's
// word, which lags the clock underneath. A key past its deadline that the word
// still showed was found, and given a new deadline or none at all: GetAndTouch
// served its value and kept it for another time to live, and Persist kept it
// for ever. Touch and GetAndTouch already read the clock underneath for the
// deadline they write, and decide against that reading now; Persist reads it
// once. A key past its deadline is not there for any of them, and the store
// raises its word to the reading as they say so, so that a read after them does
// not find what they did not.
//
// The two lags are a refresh due within the tick, where a read is still inside
// what the store publishes, and a refresh several ticks late, where it is not.
func TestNoTouchBringsBackAKeyPastItsDeadline(t *testing.T) {
	ctx := context.Background()
	const (
		tick = time.Hour
		ttl  = 2 * tick
	)
	for _, lag := range []struct {
		name string
		// arrange takes the clock underneath past the key's deadline, which is
		// ttl after the instant it is called at, and leaves the word behind it.
		arrange func(s *Balanced, under *clock.Fake)
	}{
		{"a refresh due within the tick", func(s *Balanced, under *clock.Fake) {
			under.Advance(ttl - 15*time.Minute)
			s.coarse.Tick()
			under.Advance(45 * time.Minute)
		}},
		{"a refresh several ticks late", func(_ *Balanced, under *clock.Fake) {
			under.Advance(5 * tick)
		}},
	} {
		for _, op := range []struct {
			name string
			// touch reports whether the operation found the key.
			touch func(*testing.T, *Balanced) bool
		}{
			{"Touch", func(t *testing.T, s *Balanced) bool {
				found, err := s.Touch(ctx, "k", ttl)
				if err != nil {
					t.Fatal(err)
				}
				return found
			}},
			{"GetAndTouch", func(t *testing.T, s *Balanced) bool {
				v, found, err := s.GetAndTouch(ctx, "k", ttl)
				if err != nil {
					t.Fatal(err)
				}
				if found && string(v) != "v" {
					t.Errorf("GetAndTouch read back %q", v)
				}
				return found
			}},
			{"Persist", func(t *testing.T, s *Balanced) bool {
				found, err := s.Persist(ctx, "k")
				if err != nil {
					t.Fatal(err)
				}
				return found
			}},
		} {
			t.Run(lag.name+"/"+op.name, func(t *testing.T) {
				under := clock.NewFake(time.Unix(1_000_000_000, 0))
				s := NewBalanced(Config{Clock: under, Expiration: ExpirationConfig{
					ClockResolution: tick,
					SweepInterval:   100 * tick,
				}})
				defer closeStore(t, s)
				startClock(t, s)
				if err := s.SetTTL(ctx, "k", []byte("v"), ttl); err != nil {
					t.Fatal(err)
				}
				deadline := under.Now().Add(ttl)
				lag.arrange(s, under)
				if _, ok, err := s.Get(ctx, "k"); err != nil || !ok {
					t.Fatalf("with the store's clock behind the deadline a read found nothing (err %v), so this case proves nothing", err)
				}

				if op.touch(t, s) {
					t.Errorf("%s found a key %v past its deadline, with the store's clock %v behind",
						op.name, under.Now().Sub(deadline), time.Duration(under.NowNanos()-s.coarse.NowNanos()))
				}
				if _, ok, err := s.Get(ctx, "k"); err != nil || ok {
					t.Errorf("after %s, a read found the key it had passed over (err %v)", op.name, err)
				}
				// Long after any deadline the operation could have given it.
				under.Advance(1000 * tick)
				s.coarse.Tick()
				if _, ok, err := s.Get(ctx, "k"); err != nil || ok {
					t.Errorf("after %s, the key outlived any deadline it was given (err %v)", op.name, err)
				}
			})
		}
	}
}

// No write that carries a deadline finds a key whose own deadline the clock
// underneath has passed, however far the store's clock lags.
//
// Every such write reads the clock underneath for the deadline it measures,
// and each of them used to decide whether the key was there against the store's
// word all the same, which lags that reading. A key past its deadline that the
// word still showed was found. Create refused a lease its holder had let lapse,
// Replace and both compare-and-swaps renewed one for a whole new time to live,
// Swap handed back the lapsed value, Increment counted on in a window that had
// closed rather than starting a new one, and a plain write or a batch told a
// watcher the lapsed value was the one it replaced. Touch had the same defect
// and was mended first; see TestNoTouchBringsBackAKeyPastItsDeadline. Each of
// them now decides at the reading its deadline is measured from, which costs no
// reading it did not already take. A key past its deadline is not there for any
// of them, and one that refuses for that reason raises the word to the reading,
// so that a read after it does not find what it did not.
//
// The lags are the two TestNoTouchBringsBackAKeyPastItsDeadline uses.
func TestNoWriteThatMeasuresADeadlineFindsAKeyPastItsOwn(t *testing.T) {
	ctx := context.Background()
	const (
		tick = time.Hour
		ttl  = 2 * tick
	)
	for _, lag := range []struct {
		name string
		// arrange takes the clock underneath past the key's deadline, which is
		// ttl after the instant it is called at, and leaves the word behind it.
		arrange func(s *Balanced, under *clock.Fake)
	}{
		{"a refresh due within the tick", func(s *Balanced, under *clock.Fake) {
			under.Advance(ttl - 15*time.Minute)
			s.coarse.Tick()
			under.Advance(45 * time.Minute)
		}},
		{"a refresh several ticks late", func(_ *Balanced, under *clock.Fake) {
			under.Advance(5 * tick)
		}},
	} {
		for _, op := range []struct {
			name string
			// write makes the write, and says what it found of the key when it
			// found it.
			write func(t *testing.T, s *Balanced, was iqkvs.Version) (found string)
			// after is the value a read finds once the write has returned, and
			// empty for none.
			after string
		}{
			{"Create", func(t *testing.T, s *Balanced, _ iqkvs.Version) string {
				created, err := s.Create(ctx, "k", []byte("w"), iqkvs.WriteOptions{TTL: ttl})
				if err != nil {
					t.Fatal(err)
				}
				if !created {
					return "Create refused, as though the key were there"
				}
				return ""
			}, "w"},
			{"Replace", func(t *testing.T, s *Balanced, _ iqkvs.Version) string {
				replaced, err := s.Replace(ctx, "k", []byte("w"), iqkvs.WriteOptions{TTL: ttl})
				if err != nil {
					t.Fatal(err)
				}
				if replaced {
					return "Replace renewed it"
				}
				return ""
			}, ""},
			{"CompareAndSwap", func(t *testing.T, s *Balanced, was iqkvs.Version) string {
				swapped, _, err := s.CompareAndSwap(ctx, "k", was, []byte("w"), iqkvs.WriteOptions{TTL: ttl})
				if err != nil {
					t.Fatal(err)
				}
				if swapped {
					return "CompareAndSwap renewed it"
				}
				return ""
			}, ""},
			{"CompareAndSwapValue", func(t *testing.T, s *Balanced, _ iqkvs.Version) string {
				swapped, err := s.CompareAndSwapValue(ctx, "k", []byte("5"), []byte("w"), iqkvs.WriteOptions{TTL: ttl})
				if err != nil {
					t.Fatal(err)
				}
				if swapped {
					return "CompareAndSwapValue renewed it"
				}
				return ""
			}, ""},
			{"Swap", func(t *testing.T, s *Balanced, _ iqkvs.Version) string {
				prev, found, err := s.Swap(ctx, "k", []byte("w"), iqkvs.WriteOptions{TTL: ttl})
				if err != nil {
					t.Fatal(err)
				}
				if found {
					return "Swap handed back its value, " + strconv.Quote(string(prev))
				}
				return ""
			}, "w"},
			{"Increment", func(t *testing.T, s *Balanced, _ iqkvs.Version) string {
				n, err := s.Increment(ctx, "k", 1, ttl)
				if err != nil {
					t.Fatal(err)
				}
				if n != 1 {
					return "Increment counted on to " + strconv.FormatInt(n, 10) + " rather than starting a new window at 1"
				}
				return ""
			}, "1"},
			{"SetTTL", func(t *testing.T, s *Balanced, _ iqkvs.Version) string {
				if prev := prevSeenByAWatcher(t, s, func() error {
					return s.SetTTL(ctx, "k", []byte("w"), ttl)
				}); prev != nil {
					return "SetTTL told a watcher it replaced " + strconv.Quote(string(prev))
				}
				return ""
			}, "w"},
			{"SetMany", func(t *testing.T, s *Balanced, _ iqkvs.Version) string {
				if prev := prevSeenByAWatcher(t, s, func() error {
					return s.SetMany(ctx, []iqkvs.SetItem{{Key: "k", Value: []byte("w"), TTL: ttl}})
				}); prev != nil {
					return "SetMany told a watcher it replaced " + strconv.Quote(string(prev))
				}
				return ""
			}, "w"},
		} {
			t.Run(lag.name+"/"+op.name, func(t *testing.T) {
				under := clock.NewFake(time.Unix(1_000_000_000, 0))
				s := NewBalanced(Config{Clock: under, Expiration: ExpirationConfig{
					ClockResolution: tick,
					SweepInterval:   100 * tick,
				}})
				defer closeStore(t, s)
				startClock(t, s)
				// A counter, so that Increment has one to count on.
				if err := s.SetTTL(ctx, "k", []byte("5"), ttl); err != nil {
					t.Fatal(err)
				}
				deadline := under.Now().Add(ttl)
				vv, ok, err := s.GetVersioned(ctx, "k")
				if err != nil || !ok {
					t.Fatalf("a key just written reads back (%v, %v)", ok, err)
				}
				lag.arrange(s, under)
				if _, ok, err := s.Get(ctx, "k"); err != nil || !ok {
					t.Fatalf("with the store's clock behind the deadline a read found nothing (err %v), so this case proves nothing", err)
				}

				if found := op.write(t, s, vv.Version); found != "" {
					t.Errorf("%s: the key was %v past its deadline, with the store's clock %v behind",
						found, under.Now().Sub(deadline), time.Duration(under.NowNanos()-s.coarse.NowNanos()))
				}
				v, ok, err := s.Get(ctx, "k")
				switch {
				case err != nil:
					t.Fatal(err)
				case op.after == "" && ok:
					t.Errorf("after %s refused a key past its deadline, a read found it, %q", op.name, v)
				case op.after != "" && string(v) != op.after:
					t.Errorf("after %s, a read found (%q, %v), want %q", op.name, v, ok, op.after)
				}
				// Long after any deadline the write could have given it.
				under.Advance(1000 * tick)
				s.coarse.Tick()
				if _, ok, err := s.Get(ctx, "k"); err != nil || ok {
					t.Errorf("after %s, the key outlived any deadline it was given (err %v)", op.name, err)
				}
			})
		}
	}
}

// prevSeenByAWatcher makes write, which writes "k", with a subscriber asking
// for previous values, and returns the previous value the subscriber was told
// of.
func prevSeenByAWatcher(t *testing.T, s *Balanced, write func() error) []byte {
	t.Helper()
	ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
	defer cancel()
	// The subscription is in place when Watch returns.
	next, stop := iter.Pull2(s.Watch(ctx, iqkvs.WatchOptions{Keys: []string{"k"}, PrevValue: true}))
	defer stop()
	if err := write(); err != nil {
		t.Fatal(err)
	}
	e, err, ok := next()
	if !ok || err != nil || e.Type != iqkvs.EventPut {
		t.Fatalf("the subscriber was told (%v, %v, %v) of a write", e.Type, err, ok)
	}
	return e.Prev
}

// readCountingClock is a fake clock that counts how often it is read.
type readCountingClock struct {
	under *clock.Fake
	reads atomic.Int64
}

func (c *readCountingClock) Now() time.Time {
	c.reads.Add(1)
	return c.under.Now()
}

// A batch reads the clock once for all the deadlines in it, however many items
// carry one.
//
// A deadline is measured from a fresh reading of the clock underneath, which on
// the system clock costs about what the rest of a write does; see
// [clock.Source.Fresh]. A batch took one reading for every item that carried a
// deadline, which made a batch of expiring items cost a reading an item where
// one for the batch does. Every item's deadline is now measured from the one
// reading, which is a reading taken during the call, so no item has less time to
// live than it asked for, measured from when the call was made.
func TestABatchReadsTheClockOnceForAllItsDeadlines(t *testing.T) {
	ctx := context.Background()
	const tick = time.Hour
	counted := &readCountingClock{under: clock.NewFake(time.Unix(1_000_000_000, 0))}
	s := NewBalanced(Config{Clock: counted, Expiration: ExpirationConfig{
		ClockResolution: tick,
		SweepInterval:   100 * tick,
	}})
	defer closeStore(t, s)
	// Started first, so that the reading the store's clock takes as it starts
	// is not the batch's.
	startClock(t, s)

	items := make([]iqkvs.SetItem, 64)
	for i := range items {
		items[i] = iqkvs.SetItem{Key: "k" + strconv.Itoa(i), Value: []byte("v")}
		if i%2 == 0 {
			// Whole ticks, so that what each item asked for is what it gets.
			items[i].TTL = time.Duration(1+i) * tick
		}
	}
	before := counted.reads.Load()
	at := counted.under.Now()
	if err := s.SetMany(ctx, items); err != nil {
		t.Fatal(err)
	}
	if n := counted.reads.Load() - before; n != 1 {
		t.Errorf("a batch of %d items, half of them with a deadline, read the clock %d times", len(items), n)
	}
	for _, it := range items {
		info, err := s.Expiration(ctx, it.Key)
		if err != nil {
			t.Fatal(err)
		}
		switch {
		case it.TTL == 0 && info.State != iqkvs.ExpirationPersistent:
			t.Errorf("%s, written without an expiry, is %v", it.Key, info.State)
		case it.TTL != 0 && !info.ExpiresAt.Equal(at.Add(it.TTL)):
			t.Errorf("%s expires at %v, want the batch's reading plus its %v, %v",
				it.Key, info.ExpiresAt, it.TTL, at.Add(it.TTL))
		}
	}
}

// readingClock is a fake clock that runs between after the next reading it is
// asked for and before handing that reading back, so that what between does
// happens after a reader has taken its reading and before it uses it.
type readingClock struct {
	base    *clock.Fake
	armed   atomic.Bool
	between func()
}

func (c *readingClock) Now() time.Time {
	v := c.base.Now()
	if c.armed.CompareAndSwap(true, false) {
		c.between()
	}
	return v
}

// No operation that decides at its own reading of the clock finds a key that a
// read made after that reading missed.
//
// A write that carries a deadline, Touch, GetAndTouch and Persist decide
// whether the key is there at a fresh reading rather than at the store's lagging
// clock, which is what keeps them from finding a key whose deadline has passed;
// see TestNoWriteThatMeasuresADeadlineFindsAKeyPastItsOwn. The reading is
// taken before the update reaches the table, and a read in between compares
// against the store's clock as it then stands: on an exact clock a reading
// later than the operation's, and on a coarse one a word that a refresh may
// have moved past it. Decided at its reading alone, the operation found the key
// that read had missed. Replace renewed it for a whole new time to live, Create
// was refused, and on an exact clock that was new, since every update there
// used to read the clock again as it reached the table. Each now decides at the
// later of its reading and the store's clock as it reaches the table.
//
// On an exact clock the read is made from inside the reading; on the default
// clock it is made while the operation is parked once its deadline exists,
// which needs the hook build tag, because the coarse clock's reading itself
// takes the word into account and only the hook reaches the gap after it.
// Persist computes no deadline, so the hook does not stop it, and it is asked
// on the exact clock only.
func TestNoOperationFindsAKeyAReadMissedAfterItsReading(t *testing.T) {
	ctx := context.Background()
	const ttl = 2 * time.Hour
	for _, op := range []struct {
		name string
		// do makes the operation and says what it found of the key when it
		// found it.
		do func(t *testing.T, s *Balanced) (found string)
		// exactOnly is an operation the hook does not stop.
		exactOnly bool
	}{
		{"Create", func(t *testing.T, s *Balanced) string {
			created, err := s.Create(ctx, "k", []byte("w"), iqkvs.WriteOptions{TTL: ttl})
			if err != nil {
				t.Fatal(err)
			}
			if !created {
				return "Create refused, as though the key were there"
			}
			return ""
		}, false},
		{"Replace", func(t *testing.T, s *Balanced) string {
			replaced, err := s.Replace(ctx, "k", []byte("w"), iqkvs.WriteOptions{TTL: ttl})
			if err != nil {
				t.Fatal(err)
			}
			if replaced {
				return "Replace renewed it"
			}
			return ""
		}, false},
		{"Touch", func(t *testing.T, s *Balanced) string {
			found, err := s.Touch(ctx, "k", ttl)
			if err != nil {
				t.Fatal(err)
			}
			if found {
				return "Touch renewed it"
			}
			return ""
		}, false},
		{"GetAndTouch", func(t *testing.T, s *Balanced) string {
			v, found, err := s.GetAndTouch(ctx, "k", ttl)
			if err != nil {
				t.Fatal(err)
			}
			if found {
				return "GetAndTouch served " + strconv.Quote(string(v)) + " and renewed it"
			}
			return ""
		}, false},
		{"SetMany", func(t *testing.T, s *Balanced) string {
			if prev := prevSeenByAWatcher(t, s, func() error {
				return s.SetMany(ctx, []iqkvs.SetItem{{Key: "k", Value: []byte("w"), TTL: ttl}})
			}); prev != nil {
				return "SetMany told a watcher it replaced " + strconv.Quote(string(prev))
			}
			return ""
		}, false},
		{"Persist", func(t *testing.T, s *Balanced) string {
			found, err := s.Persist(ctx, "k")
			if err != nil {
				t.Fatal(err)
			}
			if found {
				return "Persist kept it for ever"
			}
			return ""
		}, true},
	} {
		for _, arm := range []struct {
			name       string
			resolution time.Duration
		}{
			{"clock=exact", -1},
			{"clock=default", time.Hour},
		} {
			t.Run(arm.name+"/"+op.name, func(t *testing.T) {
				exact := arm.resolution < 0
				if !exact && (op.exactOnly || !testhook.Enabled) {
					t.Skip("the default clock needs the hook build tag, and an operation the hook stops")
				}
				under := &readingClock{base: clock.NewFake(time.Unix(1_000_000_000, 0))}
				s := NewBalanced(Config{Clock: under, Expiration: ExpirationConfig{
					ClockResolution: arm.resolution,
					SweepInterval:   100 * time.Hour,
				}})
				defer closeStore(t, s)
				if !exact {
					startClock(t, s)
				}
				if err := s.SetTTL(ctx, "k", []byte("5"), ttl); err != nil {
					t.Fatal(err)
				}
				// A nanosecond before the deadline, with the store's clock there
				// too, so that the operation's reading finds the key.
				under.base.Advance(ttl - time.Nanosecond)
				if !exact {
					s.coarse.Tick()
				}
				missed := false
				// Two nanoseconds pass, the store's clock with them, and a read
				// misses the key.
				under.between = func() {
					under.base.Advance(2 * time.Nanosecond)
					if !exact {
						s.coarse.Tick()
					}
					_, ok, err := s.Get(ctx, "k")
					if err != nil {
						t.Error(err)
					}
					missed = !ok
				}

				var found string
				switch {
				case exact:
					under.armed.Store(true)
					found = op.do(t, s)
				default:
					park := testhook.NewBarrier("expiry.deadline")
					defer park.Close()
					var wg sync.WaitGroup
					goutil.StartGroup(&wg, func() { found = op.do(t, s) })
					park.Wait(1)
					under.between()
					park.Release()
					wg.Wait()
				}
				if !missed {
					t.Fatal("the read made after the operation's reading found the key, so this case proves nothing")
				}
				if found != "" {
					t.Errorf("%s, after a read made since its reading had missed the key", found)
				}
			})
		}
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
		// Long enough that no deadline passes before the image is loaded,
		// however slow the runner: a store loaded from an image whose
		// deadlines had all passed files nothing and builds no strategy.
		// The strategy is stepped an hour ahead below, well past it.
		ttl = time.Minute
	)

	for _, name := range SweeperStrategies() {
		if name == "lazy" {
			// It is told nothing on purpose, which is what it documents about
			// itself and what TestAStrategyNamesTheKeysWhoseDeadlineHasPassed
			// holds it to.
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
	// holds is due and one step names all of it. Measured from a fresh reading,
	// as the deadlines are: the store's own reading lags it, so an hour past
	// that one falls short of an hour's time to live written a moment ago; see
	// [clock.Source.Fresh].
	held, _ := stepNaming(t, d, s.clock.Fresh()+int64(time.Hour)+int64(s.clock.Resolution()))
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

// A bounded store takes a write once its entries have expired, whatever
// strategy it is running.
//
// This is the defect that made [ExpirationConfig.Sweeper] change what an
// operation is allowed to do rather than only when memory comes back. A bound
// counts what the store holds, and an entry whose deadline has passed is held
// until something reclaims it, so a bounded store filled with entries that have
// since expired refused every new key: for up to one sweep interval under the
// strategies that reclaim, and for ever under the one that does not, since
// nothing there ever decremented the count. Len said nought, Stats said full,
// and a Sweep by hand was the only way out.
//
// The interval is left at its default, which is what makes this the
// reproduction rather than a test of the background pass: the write below
// happens long before any pass is due, so nothing but the refusal path itself
// can be what lets it in.
func TestABoundedStoreTakesAWriteAfterItsEntriesExpire(t *testing.T) {
	const (
		bound = 64
		ttl   = 20 * time.Millisecond
	)

	for _, name := range append([]string{""}, SweeperStrategies()...) {
		t.Run(strategyName(name), func(t *testing.T) {
			ctx := context.Background()
			s := NewBalanced(Config{
				MaxEntries: bound,
				Expiration: ExpirationConfig{Sweeper: name},
			})
			defer closeStore(t, s)

			for i := range bound {
				if err := s.SetTTL(ctx, "k"+strconv.Itoa(i), []byte("v"), ttl); err != nil {
					t.Fatalf("filling the store to its bound: %v", err)
				}
			}
			waitPast(t, ttl, s.store)

			if n, err := s.Len(ctx); err != nil || n != 0 {
				t.Fatalf("after the entries expired the store says it holds %d of them (%v)", n, err)
			}
			if err := s.Set(ctx, "after", []byte("v")); err != nil {
				t.Fatalf("a store holding nothing refused a write: %v", err)
			}
			if n, err := s.Len(ctx); err != nil || n != 1 {
				t.Fatalf("after the write the store says it holds %d entries rather than 1 (%v)", n, err)
			}
			// The refusal was withdrawn rather than counted, because a caller
			// that was served was not rejected.
			if r := s.Stats().Rejected; r != 0 {
				t.Errorf("the store counted %d rejections and refused nothing", r)
			}
		})
	}
}

// A batch is admitted after the entries it would not fit beside have expired.
//
// It is [TestABoundedStoreTakesAWriteAfterItsEntriesExpire] for the path that
// cannot be told no and asked again: a batch decides every one of its keys
// inside the table, so by the time the refusal is known some of it may already
// be written and there is no refusal to withdraw. The room has to be made
// before the batch starts, and this is what says so.
func TestABoundedStoreTakesABatchAfterItsEntriesExpire(t *testing.T) {
	const (
		bound = 64
		ttl   = 20 * time.Millisecond
	)

	for _, name := range append([]string{""}, SweeperStrategies()...) {
		t.Run(strategyName(name), func(t *testing.T) {
			ctx := context.Background()
			s := NewBalanced(Config{
				MaxEntries: bound,
				Expiration: ExpirationConfig{Sweeper: name},
			})
			defer closeStore(t, s)

			for i := range bound {
				if err := s.SetTTL(ctx, "k"+strconv.Itoa(i), []byte("v"), ttl); err != nil {
					t.Fatalf("filling the store to its bound: %v", err)
				}
			}
			waitPast(t, ttl, s.store)

			batch := make([]iqkvs.SetItem, 0, bound)
			for i := range bound {
				batch = append(batch, iqkvs.SetItem{Key: "b" + strconv.Itoa(i), Value: []byte("v")})
			}
			if err := s.SetMany(ctx, batch); err != nil {
				t.Fatalf("a store holding nothing refused a batch that fits: %v", err)
			}
			if n, err := s.Len(ctx); err != nil || n != bound {
				t.Fatalf("after the batch the store says it holds %d entries rather than %d (%v)",
					n, bound, err)
			}
		})
	}
}

// A store whose strategy reclaims nothing says so in its descriptor.
//
// The interface's native models mean the backend expires keys itself, and its
// logically enforced model means the store filters them on read and leaves them
// occupying space. Under a strategy that reclaims nothing the second is what
// happens, and the descriptor said the first, because the model was chosen from
// the clock's resolution alone and never looked at the strategy. A caller
// reading the descriptor to decide whether they have to reclaim by hand was
// told they did not.
func TestTheExpirationModelSaysWhetherTheStoreReclaims(t *testing.T) {
	for _, name := range append([]string{""}, SweeperStrategies()...) {
		t.Run(strategyName(name), func(t *testing.T) {
			s := NewBalanced(Config{Expiration: ExpirationConfig{Sweeper: name}})
			defer closeStore(t, s)

			want := iqkvs.NativeCoarse
			if name == "lazy" {
				want = iqkvs.LogicallyEnforced
			}
			d := s.Descriptor()
			if d.Expiration != want {
				t.Errorf("the %s strategy is described as %v rather than %v",
					strategyName(name), d.Expiration, want)
			}
			// The clock still decides when a read stops seeing the entry,
			// whoever reclaims it, so the resolution is reported either way.
			if d.TTL.Resolution == 0 {
				t.Errorf("the %s strategy reports no TTL resolution", strategyName(name))
			}
		})
	}
}

// The precise clock moves the model, and the strategy still overrides it.
//
// Not the default configuration, because the default clock is the coarse one
// and this is about the arm that is only reachable with a negative resolution.
func TestAPreciseClockDoesNotMakeANonReclaimingStoreNative(t *testing.T) {
	for _, name := range []string{"", "lazy"} {
		t.Run(strategyName(name), func(t *testing.T) {
			s := NewBalanced(Config{Expiration: ExpirationConfig{
				Sweeper:         name,
				ClockResolution: -1,
			}})
			defer closeStore(t, s)

			want := iqkvs.NativeExact
			if name == "lazy" {
				want = iqkvs.LogicallyEnforced
			}
			if got := s.Descriptor().Expiration; got != want {
				t.Errorf("with a precise clock the %s strategy is described as %v rather than %v",
					strategyName(name), got, want)
			}
		})
	}
}

// A part of the schedule is a whole number of cache lines.
//
// A writer files its deadline into its own shard's strategy, so two shards
// whose parts share a line contend on the write path as surely as if they
// shared a lock, which is exactly what one strategy per shard exists to avoid.
// A layout test may use unsafe.Sizeof and nothing else here may.
func TestSweepPartFitsWholeCacheLines(t *testing.T) {
	if size := unsafe.Sizeof(sweepPart{}); size%sweepPartCacheLine != 0 {
		t.Errorf("a sweepPart is %d bytes, which is not a whole number of %d byte lines",
			size, sweepPartCacheLine)
	}
}

// A first burst of expiring writes files every deadline it wrote.
//
// This is the shape a server starts in: nothing has expired yet, the sweeper
// has not been built, and a few dozen goroutines write their first keys at
// once. The flag that says "this store uses expiry" used to be raised before
// the strategy behind it existed, so every writer that read the raised flag
// went on to the table while there was still nowhere to file a deadline, and
// [store.noteDeadline] dropped what it could not file.
//
// What that costs is the entry, not a delay. A scheduled pass reclaims the keys
// its strategy names and no longer walks the shard, so a deadline nothing holds
// is an entry no background pass will ever take back; only a Sweep by hand
// finds it. Reproduced at the default configuration by the burst below: every
// strategy that reclaims dropped deadlines, the wheel most of them, and the
// entries behind the dropped deadlines were still held after every background
// pass a run of this would wait for.
//
// What is asserted is the filing rather than the reclamation, because the
// filing is the property and the reclamation is a consequence that a machine
// under load can be slow about. The sweep interval is the one field off its
// default, so that what the strategy holds is what the writes put there and
// not what a pass has already taken out.
func TestAFirstBurstOfExpiringWritesFilesEveryDeadlineItWrote(t *testing.T) {
	const (
		writers   = 32
		perWriter = 32
		ttl       = 30 * time.Millisecond
	)

	for _, name := range SweeperStrategies() {
		if name == "lazy" {
			// It is told nothing on purpose, which is what it documents about
			// itself.
			continue
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			s := NewBalanced(Config{Expiration: ExpirationConfig{
				Sweeper:       name,
				SweepInterval: time.Hour,
			}})
			defer closeStore(t, s)

			key := func(w, i int) string {
				return "w" + strconv.Itoa(w) + "k" + strconv.Itoa(i)
			}
			want := make([]string, 0, writers*perWriter)
			for w := range writers {
				for i := range perWriter {
					want = append(want, key(w, i))
				}
			}

			// Released together, because the window is between the flag going
			// up and the strategy being built, and a writer that arrives after
			// the first one has finished both never sees it.
			var release, done sync.WaitGroup
			release.Add(1)
			for w := range writers {
				done.Add(1)
				go func() {
					defer done.Done()
					release.Wait()
					for i := range perWriter {
						if err := s.SetTTL(ctx, key(w, i), []byte("v"), ttl); err != nil {
							t.Error(err)
							return
						}
					}
				}()
			}
			release.Done()
			done.Wait()

			assertStrategyHolds(t, "a burst of first writes", name, s.store, want)
		})
	}
}

// A refused write is not a sweep pass.
//
// [iqkvs.Stats.SweepRuns] is how a caller asks how often the store has looked
// for expired entries, and the escape from [Config.MaxEntries] runs on the
// write path, so a bounded store under pressure was counting one pass per
// refused write: the counter moved once for every refusal, which tells a reader
// nothing about the store and puts a figure in a expiry reclamation row that describes
// the load rather than the sweeper.
//
// The store holds one entry with a deadline no run reaches, so it has used
// expiry and the escape is live, and nothing has expired, so every write below
// is refused. A sweep by hand is taken afterwards, because a counter that had
// simply stopped counting would pass the first assertion.
func TestARefusedWriteIsNotASweepPass(t *testing.T) {
	const (
		bound    = 64
		refusals = 2000
	)
	ctx := context.Background()

	for _, name := range append([]string{""}, SweeperStrategies()...) {
		t.Run(strategyName(name), func(t *testing.T) {
			s := NewBalanced(Config{
				MaxEntries: bound,
				Expiration: ExpirationConfig{Sweeper: name, SweepInterval: time.Hour},
			})
			defer closeStore(t, s)

			if err := s.SetTTL(ctx, "expiring", []byte("v"), time.Hour); err != nil {
				t.Fatal(err)
			}
			for i := 1; i < bound; i++ {
				if err := s.Set(ctx, "k"+strconv.Itoa(i), []byte("v")); err != nil {
					t.Fatal(err)
				}
			}

			before := s.Stats().SweepRuns
			for range refusals {
				if err := s.Set(ctx, "refused", []byte("v")); err == nil {
					t.Fatal("the store took a write it had no room for, so this is not measuring refusals")
				}
			}
			if moved := s.Stats().SweepRuns - before; moved != 0 {
				t.Errorf("%d refused writes were counted as %d sweep passes", refusals, moved)
			}

			s.Sweep()
			if moved := s.Stats().SweepRuns - before; moved != 1 {
				t.Errorf("a sweep by hand moved the pass count by %d rather than by one, so the "+
					"counter is not counting passes either", moved)
			}
		})
	}
}

// What a refusal reclaims is still reported as expired.
//
// It is the other half of [TestARefusedWriteIsNotASweepPass]. The entries a
// refusal recovers really did expire and really were given back, so a caller
// reading [iqkvs.Stats.Expired] to find out how much of its key set is turning
// over must see them; only the count of passes is not theirs.
func TestWhatARefusalReclaimsIsCountedAsExpired(t *testing.T) {
	const (
		bound = 64
		ttl   = 20 * time.Millisecond
	)
	ctx := context.Background()

	for _, name := range append([]string{""}, SweeperStrategies()...) {
		t.Run(strategyName(name), func(t *testing.T) {
			s := NewBalanced(Config{
				MaxEntries: bound,
				Expiration: ExpirationConfig{Sweeper: name, SweepInterval: time.Hour},
			})
			defer closeStore(t, s)

			for i := range bound {
				if err := s.SetTTL(ctx, "k"+strconv.Itoa(i), []byte("v"), ttl); err != nil {
					t.Fatal(err)
				}
			}
			waitPast(t, ttl, s.store)

			if err := s.Set(ctx, "after", []byte("v")); err != nil {
				t.Fatalf("a store holding nothing refused a write: %v", err)
			}
			st := s.Stats()
			if st.Expired == 0 {
				t.Error("the refusal gave entries back and none of them was counted as expired")
			}
			if st.SweepReclaimed == 0 {
				t.Error("the refusal gave entries back and none of them was counted as reclaimed")
			}
			if st.SweepRuns != 0 {
				t.Errorf("the refusal was counted as %d sweep passes", st.SweepRuns)
			}
		})
	}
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

// A refusal that found nothing does not stop the next one finding something.
//
// The escape from [Config.MaxEntries] remembers that it looked and found
// nothing, so that the refusals behind it need not repeat the look; that is
// what keeps a full store's refusals from costing an order of magnitude more
// than the refusal itself. What it must never do is remember it for longer than
// the answer is good for. A store that filled up with entries which have since
// expired has to take the next write, whatever a previous refusal concluded.
//
// Two arms, and they fail differently. In the first the deadline that lets the
// second write in is one the earlier look saw for itself, so a gate that simply
// remembered the answer until then is enough. In the second the deadline is
// written after the look, by shortening the time to live of a key already in
// the store, so nothing the look saw predicts it: a gate held open until the
// earliest deadline it happened to see would refuse the write for the hour
// those entries had left. That is why the gate reaches no further than a tick
// of the clock, whatever the look saw.
//
// The first arm's refusal is a refusal of live entries only if it comes before
// the first of them is due. A machine that keeps this goroutine off a processor
// for longer than the time to live between the fill and the refusal makes it
// come after, and then the store is right to take the write and the arm has
// nothing to test, so the fill is taken again on a new store. What is a defect
// whatever the machine did is a store that took the write before a time to live
// had passed since the fill began: every deadline is measured from a reading
// taken at its write, so every entry was still live. Stopping the race test
// binary for 150ms of every 155ms failed that arm once in forty runs when it
// treated every admitted write as the defect.
func TestARefusalThatFoundNothingDoesNotStrandTheNextWrite(t *testing.T) {
	const (
		bound = 64
		ttl   = 30 * time.Millisecond
	)
	ctx := context.Background()

	for _, name := range append([]string{""}, SweeperStrategies()...) {
		t.Run(strategyName(name), func(t *testing.T) {
			for _, arm := range []struct {
				what string
				// fill is the time to live every entry is written with, and
				// shorten is whether one of them is then rewritten with ttl.
				fill    time.Duration
				shorten bool
			}{
				{"a deadline the refusal saw", ttl, false},
				{"a deadline written after it", time.Hour, true},
			} {
				t.Run(arm.what, func(t *testing.T) {
					const attempts = 10
					var s *Balanced
					for attempt := 1; ; attempt++ {
						filled := NewBalanced(Config{
							MaxEntries: bound,
							Expiration: ExpirationConfig{Sweeper: name, SweepInterval: time.Hour},
						})
						t.Cleanup(func() { closeStore(t, filled) })
						s = filled

						began := time.Now()
						for i := range bound {
							if err := s.SetTTL(ctx, "k"+strconv.Itoa(i), []byte("v"), arm.fill); err != nil {
								t.Fatal(err)
							}
						}
						if err := s.Set(ctx, "too soon", []byte("v")); err != nil {
							break
						}
						if time.Since(began) < arm.fill {
							t.Fatal("a full store whose entries are all live took another one")
						}
						if attempt == attempts {
							t.Fatalf("in %d attempts the fill and the refusal never came within a %v time to live",
								attempts, arm.fill)
						}
					}
					if arm.shorten {
						// An overwrite rather than a new key, because the store
						// is full and a new key is exactly what it will not
						// take. It is also the ordinary way a deadline the
						// refusal could not have seen arrives.
						if err := s.SetTTL(ctx, "k0", []byte("v"), ttl); err != nil {
							t.Fatal(err)
						}
					}
					waitPast(t, ttl, s.store)

					if err := s.Set(ctx, "after", []byte("v")); err != nil {
						t.Fatalf("a store with room refused a write after an earlier refusal found "+
							"nothing to reclaim: %v", err)
					}
				})
			}
		})
	}
}

// A load of expired entries makes the next refusal look again.
//
// It is the one thing that puts an entry whose deadline has already passed into
// a store without any time going by, because the deadlines in an image are the
// ones it was saved with. Every other conclusion the escape draws about what
// has expired rests on time having to pass first, so a load has to say so.
//
// The clock is frozen for the whole test, which is what makes this the property
// and not a race: the gate a refusal closes reaches one tick of the clock into
// the future, and on a clock that never ticks that is for ever. With a running
// clock the same defect is a store that refuses for up to one tick after a
// load, which no test could tell from a slow machine.
func TestALoadOfExpiredEntriesMakesTheNextRefusalLookAgain(t *testing.T) {
	const bound = 8
	ctx := context.Background()

	now := time.Now()
	// The image is saved by a store an hour in the past, so that the deadlines
	// it carries are an hour behind the store that loads it however briefly the
	// test runs.
	saver := NewBalanced(Config{Clock: clock.NewFake(now.Add(-time.Hour))})
	defer closeStore(t, saver)
	for i := range bound {
		if err := saver.SetTTL(ctx, "loaded"+strconv.Itoa(i), []byte("v"), time.Millisecond); err != nil {
			t.Fatal(err)
		}
	}
	var image bytes.Buffer
	if err := saver.SaveImage(ctx, &image); err != nil {
		t.Fatal(err)
	}

	for _, name := range append([]string{""}, SweeperStrategies()...) {
		t.Run(strategyName(name), func(t *testing.T) {
			s := NewBalanced(Config{
				MaxEntries: bound,
				Clock:      clock.NewFake(now),
				Expiration: ExpirationConfig{Sweeper: name, SweepInterval: time.Hour},
			})
			defer closeStore(t, s)

			// One entry that expires, so the store has used expiry and the
			// escape is live, and the rest permanent, so the store is full of
			// entries no reclamation can touch.
			if err := s.SetTTL(ctx, "expiring", []byte("v"), time.Hour); err != nil {
				t.Fatal(err)
			}
			for i := 1; i < bound; i++ {
				if err := s.Set(ctx, "k"+strconv.Itoa(i), []byte("v")); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.Set(ctx, "refused", []byte("v")); err == nil {
				t.Fatal("a full store of live entries took another one")
			}

			if err := s.LoadImage(ctx, bytes.NewReader(image.Bytes())); err != nil {
				t.Fatal(err)
			}
			if n, err := s.Len(ctx); err != nil || n != 0 {
				t.Fatalf("the image held only expired entries and the store says it holds %d of them (%v)", n, err)
			}
			if err := s.Set(ctx, "after", []byte("v")); err != nil {
				t.Fatalf("a store holding nothing refused a write after a load brought in entries "+
					"that were already expired: %v", err)
			}
		})
	}
}

// What a bounded store pays to refuse a write it has no room for.
//
// A store at [Config.MaxEntries] refusing writes is the state a bounded store
// is in when it is under pressure, so a refusal is a path rather than a corner.
//
// Three dimensions, because each of them changes what the refusal does. The
// strategy decides whether the store can name the entries that are due or has
// to look for them. The key shape decides whether every writer is aimed at one
// shard or spread over all of them. And whether the store ever wrote an entry
// with a deadline decides whether the refusal looks for room at all, so the arm
// with nothing expiring is the floor the others are read against: it is the
// same store and the same refusal with the escape switched off.
//
// The store that does expire holds one entry with a deadline no run of this
// reaches, so it has used expiry and nothing has expired. That is the state a
// bounded store spends its life in, and the one where a refusal that goes
// looking finds nothing.
//
// Compare reclamation policies using retained measurements from the same workload.
func BenchmarkRefusalAtTheBound(b *testing.B) {
	for _, name := range append([]string{""}, SweeperStrategies()...) {
		b.Run(strategyName(name), func(b *testing.B) {
			for _, shape := range []string{"one key", "a key each"} {
				b.Run(shape, func(b *testing.B) {
					benchmarkRefusal(b, name, shape, true, 0)
				})
				b.Run(shape+", nothing expiring", func(b *testing.B) {
					benchmarkRefusal(b, name, shape, false, 0)
				})
			}
		})
	}
}

// What the same refusal costs a store whose clock is exact.
//
// It is [BenchmarkRefusalAtTheBound]'s expiring arm on the configuration a
// caller chooses when they want precision, and it is a benchmark of its own
// because that configuration used to get no gate at all: the gate a look closes
// reaches one tick of the clock, an exact clock has no tick, and so every
// refusal repeated the look over every shard. Both shapes, because the shape is
// what decides whether the refusing writers are spread over the shards or
// piling into one, and that is where a look repeated shows most.
//
// One strategy rather than the sweep of them the benchmark above makes, because
// what this arm separates is whether the look is taken at all rather than what
// one costs.
//
// Compare reclamation policies using retained measurements from the same workload.
func BenchmarkRefusalAtTheBoundOnAnExactClock(b *testing.B) {
	for _, shape := range []string{"one key", "a key each"} {
		b.Run(shape, func(b *testing.B) {
			benchmarkRefusal(b, "", shape, true, -1)
		})
	}
}

// benchmarkRefusal is one arm of [BenchmarkRefusalAtTheBound]. A negative
// resolution asks for the exact clock, exactly as a caller's configuration
// does.
func benchmarkRefusal(b *testing.B, name, shape string, expiring bool, resolution time.Duration) {
	const bound = 4096
	ctx := context.Background()

	s := NewBalanced(Config{
		MaxEntries: bound,
		Expiration: ExpirationConfig{
			Sweeper:         name,
			ClockResolution: resolution,
			// An interval no run reaches, so that a background pass is never
			// what the writers are queueing behind.
			SweepInterval: time.Hour,
		},
	})
	defer func() {
		if err := s.Close(); err != nil {
			b.Error(err)
		}
	}()

	if expiring {
		if err := s.SetTTL(ctx, "expiring", []byte("v"), time.Hour); err != nil {
			b.Fatal(err)
		}
	}
	// One place is already taken when the store holds the expiring entry, so
	// the fill stops one short of the bound there and fills it here.
	filled := int(s.Stats().Entries)
	for i := filled; i < bound; i++ {
		if err := s.Set(ctx, "k"+strconv.Itoa(i), []byte("v")); err != nil {
			b.Fatal(err)
		}
	}

	var admitted atomic.Bool
	var writer atomic.Int64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		key := "refused"
		if shape != "one key" {
			key = "refused" + strconv.FormatInt(writer.Add(1), 10)
		}
		value := []byte("v")
		for pb.Next() {
			if err := s.Set(ctx, key, value); err == nil {
				admitted.Store(true)
			}
		}
	})
	b.StopTimer()
	if admitted.Load() {
		b.Fatal("the store took a write it had no room for, so this is not a refusal")
	}
}

// What a bounded store pays for a batch it has no room for.
//
// It is [BenchmarkRefusalAtTheBound] for the other write path, and the path is
// different in the one way that matters here: a batch cannot be refused and
// asked again, because some of it may already be written by the time the bound
// bites, so it makes the room before it starts rather than withdrawing a
// refusal afterwards. That is a look that happens on the way in rather than on
// the way out, so it is a look every batch a full store is given would take,
// and it is over every shard rather than the one a single key is aimed at.
//
// The arm with nothing expiring is the same batch with the escape switched off,
// and is the floor the other is read against. Every writer has its own keys, so
// the batches are spread over the shards, which is where looks repeated collide
// with one another.
//
// What the refusing arms price, and it is less than their name suggests: the
// store is full, no key in a batch is resident, and the first position is
// therefore refused its place inside the table and takes the rest of the batch
// down with it. Instrumented, the batch callback is entered once per operation
// for a batch of eight keys, and the physical and the visible view agree on
// every one of those entries, because nothing in the store has expired. Seven
// of the eight keys are never looked at. So those arms are the reclamation, the
// gate and one refused position, and they are not the batch's decision about
// eight of them.
//
// The resident arm is that decision. See
// [benchmarkBatchOverKeysTheStoreAlreadyHolds].
//
// Compare reclamation policies using retained measurements from the same workload.
func BenchmarkBatchAtTheBound(b *testing.B) {
	for _, name := range append([]string{""}, SweeperStrategies()...) {
		b.Run(strategyName(name), func(b *testing.B) {
			b.Run("expiring", func(b *testing.B) {
				benchmarkBatchRefusal(b, name, true)
			})
			b.Run("nothing expiring", func(b *testing.B) {
				benchmarkBatchRefusal(b, name, false)
			})
		})
	}
	b.Run("keys the store already holds", benchmarkBatchOverKeysTheStoreAlreadyHolds)
}

// benchmarkBatchRefusal is one arm of [BenchmarkBatchAtTheBound].
func benchmarkBatchRefusal(b *testing.B, name string, expiring bool) {
	const (
		bound = 4096
		keys  = 8
	)
	ctx := context.Background()

	s := NewBalanced(Config{
		MaxEntries: bound,
		Expiration: ExpirationConfig{
			Sweeper: name,
			// An interval no run reaches, so that a background pass is never
			// what the writers are queueing behind.
			SweepInterval: time.Hour,
		},
	})
	defer func() {
		if err := s.Close(); err != nil {
			b.Error(err)
		}
	}()

	if expiring {
		if err := s.SetTTL(ctx, "expiring", []byte("v"), time.Hour); err != nil {
			b.Fatal(err)
		}
	}
	filled := int(s.Stats().Entries)
	for i := filled; i < bound; i++ {
		if err := s.Set(ctx, "k"+strconv.Itoa(i), []byte("v")); err != nil {
			b.Fatal(err)
		}
	}

	var admitted atomic.Bool
	var writer atomic.Int64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		mine := strconv.FormatInt(writer.Add(1), 10)
		items := make([]iqkvs.SetItem, keys)
		for i := range items {
			items[i] = iqkvs.SetItem{Key: "batched" + mine + "-" + strconv.Itoa(i), Value: []byte("v")}
		}
		for pb.Next() {
			if err := s.SetMany(ctx, items); err == nil {
				admitted.Store(true)
			}
		}
	})
	b.StopTimer()
	if admitted.Load() {
		b.Fatal("the store took a batch it had no room for, so this is not a refusal")
	}
	// Counted from the inside, so the arm says which branch it took rather than
	// being read as though it took the other one. Every operation was refused,
	// once, and no position of any batch was applied.
	st := s.Stats()
	if st.Rejected != uint64(b.N) {
		b.Fatalf("%d of the %d batches were refused, so this arm is not the refusal it is named for", st.Rejected, b.N)
	}
	if st.BatchKeys != 0 {
		b.Fatalf("%d positions were written by batches that were all refused", st.BatchKeys)
	}
}

// What a batch costs a bounded store when every key in it is already resident.
//
// This is the arm [BenchmarkBatchAtTheBound]'s refusing ones do not reach. The
// store is at its bound and the batch fits, because every position reuses the
// slot its key already holds, so the batch runs to the end and the decision
// taken at each of the eight positions is the one the seam was widened for:
// this write needs no place, so no place is claimed and none is reclaimed.
//
// The keys are resident and expired, which is the state the two views disagree
// about and the state a store with a short time to live keeps every one of its
// keys in. Each position therefore reaches the table with the slot physically
// occupied and nothing visible in it, which is the pair the refusing arms never
// produce.
//
// Each batch carries a time to live of one nanosecond, so the entries it writes
// are past their deadline again before the next batch reads them, which is what
// keeps every iteration in that state rather than only the first. The default
// sweeper is the only one here for that reason: a named strategy is told a
// deadline per key as it is written, so an arm writing eight of them per
// iteration would price that strategy's bookkeeping growing without a pass to
// consume it, which is expiry reclamation's question and not this one.
//
// Every writer has its own keys, so no two batches contend for a slot and what
// is priced is the decision rather than the collision.
//
// Compare reclamation policies using retained measurements from the same workload.
func benchmarkBatchOverKeysTheStoreAlreadyHolds(b *testing.B) {
	const (
		bound = 4096
		keys  = 8
	)
	ctx := context.Background()

	s := NewBalanced(Config{
		MaxEntries: bound,
		Expiration: ExpirationConfig{
			// Exact, so a deadline one nanosecond out has really passed by the
			// time the next batch arrives rather than one tick later.
			ClockResolution: -1,
			// An interval no run reaches, so that a background pass is never
			// what the writers are queueing behind, and so that the entries
			// this arm rewrites are still physically there when it does.
			SweepInterval: time.Hour,
		},
	})
	defer func() {
		if err := s.Close(); err != nil {
			b.Error(err)
		}
	}()

	// One set of keys per writer, so that every batch in the loop is a rewrite
	// of that writer's own keys. RunParallel starts one body per processor, and
	// a body that finds no set of its own wraps onto another's rather than
	// writing keys the store does not hold.
	writers := runtime.GOMAXPROCS(0)
	if keys*writers >= bound {
		b.Skipf("%d writers of %d keys each leaves nothing of a bound of %d for the store to be full of",
			writers, keys, bound)
	}

	// The permanent keys first and the expiring ones last, so that nothing at
	// all runs between the writes this arm rewrites and the loop that rewrites
	// them. A write that is refused makes its own room by reclaiming whatever
	// has expired, so a fill taken afterwards would take exactly the entries
	// this arm is about, and the assertions below would be reporting a store
	// that no longer held them.
	for i := range bound - keys*writers {
		if err := s.Set(ctx, "k"+strconv.Itoa(i), []byte("v")); err != nil {
			b.Fatal(err)
		}
	}
	owned := make([][]iqkvs.SetItem, writers)
	for w := range owned {
		owned[w] = make([]iqkvs.SetItem, keys)
		for i := range owned[w] {
			owned[w][i] = iqkvs.SetItem{
				Key:   "resident" + strconv.Itoa(w) + "-" + strconv.Itoa(i),
				Value: []byte("v"),
				TTL:   time.Nanosecond,
			}
		}
		if err := s.SetMany(ctx, owned[w]); err != nil {
			b.Fatal(err)
		}
	}
	if held := s.Stats().Entries; held != bound {
		b.Fatalf("the store holds %d entries against a bound of %d before the loop starts, so it is not full",
			held, bound)
	}

	// The counters as the setup left them, because the setup wrote its keys
	// through the same call the loop uses and its positions are not the loop's.
	before := s.Stats()

	var writer atomic.Int64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		items := owned[int(writer.Add(1)-1)%writers]
		for pb.Next() {
			if err := s.SetMany(ctx, items); err != nil {
				b.Error(err)
				return
			}
		}
	})
	b.StopTimer()

	// Counted from the inside. Every position of every batch was applied, which
	// is the eight this arm exists to reach; nothing was refused and nothing was
	// reclaimed, which is the decision it exists to price; and the store never
	// left its bound, which is what makes it a batch at the bound.
	st := s.Stats()
	if want, got := uint64(b.N)*keys, st.BatchKeys-before.BatchKeys; got != want {
		b.Fatalf("%d positions were applied, not the %d in %d batches of %d, so this arm did not reach the keys it is named for",
			got, want, b.N, keys)
	}
	if st.Rejected != before.Rejected || st.Expired != before.Expired {
		b.Fatalf("%d batches were refused and %d entries reclaimed, so this arm is not the one where a rewrite needs no room",
			st.Rejected-before.Rejected, st.Expired-before.Expired)
	}
	if st.Entries != bound {
		b.Fatalf("the store holds %d entries against a bound of %d, so it was not at its bound", st.Entries, bound)
	}
	visible, err := s.Len(ctx)
	if err != nil {
		b.Fatal(err)
	}
	if visible > bound-keys {
		b.Fatalf("%d of the %d entries are visible, so the two views agreed and this arm priced a slot nothing had expired in",
			visible, st.Entries)
	}
}

// What a write that carries a time to live pays for the escape's gate.
//
// The gate is one word, and a write that has just put a deadline into the store
// is what moves it: see [store.noteWrittenDeadline] for why the write and not
// the arithmetic that computed the deadline. So the write path has three
// possible costs here, and the three arms are those three, in the order a
// caller meets them.
//
// A store with no bound never reads the word. Nothing on either escape can
// refuse such a store, so nothing looks and nothing has to be told; the write
// tests a field it has already fetched and stops, which is what the option
// being free when it is off means.
//
// A bounded store with an open gate reads the word and stops. That is the state
// a bounded store with room spends its life in, and it is the arm that says
// what the feature costs the ordinary write.
//
// A bounded store whose gate a look has closed ahead of the deadline being
// written swaps. That arm is the one this benchmark used to have no way of
// reaching: it built a store with no bound, so nothing ever refused, so nothing
// ever looked, so the gate was never closed and the swap it exists to price was
// never executed once. It priced a load and a branch and was read as the price
// of the loop.
//
// Every arm writes sequentially, and that is a limitation worth stating rather
// than hiding: the swap can only be held as the state of every write while one
// writer is arranging for its own deadlines to fall, because the first write to
// land takes the gate down to itself and the rest then find nothing to move.
// What several writers cost each other on this word is a different question,
// and BenchmarkRefusalAtTheBound is where a crowd of them is.
//
// All three share one clock, because what the arms differ by has to be the gate
// and not the clock: the write reads the clock once whatever this word is
// doing, and reading a fake one keeps that read the same in all three.
//
// Compare reclamation policies using retained measurements from the same workload.
func BenchmarkAWriteThatCarriesADeadline(b *testing.B) {
	const (
		keys = 4096
		// A little under the hour the store is filled with, so that every timed
		// write in the arm that swaps carries a deadline the gate is ahead of.
		base = time.Hour - time.Nanosecond
	)
	ctx := context.Background()

	for _, arm := range []struct {
		name string
		// bound is [Config.MaxEntries], and full says whether the store is
		// filled to it, which is what makes a refusal happen and a look close
		// the gate.
		bound int64
		full  bool
	}{
		{"gate=none", 0, false},
		{"gate=open", 2 * keys, false},
		{"gate=ahead", keys, true},
	} {
		b.Run(arm.name, func(b *testing.B) {
			fake := clock.NewFake(time.Now())
			s := NewBalanced(Config{
				MaxEntries: arm.bound,
				Clock:      fake,
				Expiration: ExpirationConfig{
					// Exact, so that the deadlines this arm writes are the ones
					// it computed rather than a tick apart from each other, and
					// so that the gate a look closes is the earliest deadline it
					// saw rather than one tick.
					ClockResolution: -1,
					// An interval no run reaches, so that a background pass is
					// never what the writer is queueing behind.
					SweepInterval: time.Hour,
				},
			})
			defer func() {
				if err := s.Close(); err != nil {
					b.Error(err)
				}
			}()

			for i := range keys {
				if err := s.SetTTL(ctx, "k"+strconv.Itoa(i), []byte("v"), time.Hour); err != nil {
					b.Fatal(err)
				}
			}
			if arm.full {
				// The refusal that makes the look happen, and the look is what
				// closes the gate an hour ahead of the writes below.
				if err := s.Set(ctx, "refused", []byte("v")); err == nil {
					b.Fatal("a full store took a write it had no room for")
				}
				if gate := s.reclaimGate.Load(); gate <= fake.NowNanos() {
					b.Fatalf("the gate is at %d with the clock at %d, so this arm has nothing "+
						"ahead of it to move", gate, fake.NowNanos())
				}
			}

			value := []byte("v")
			ttl := time.Hour
			b.ResetTimer()
			for i := range b.N {
				if arm.full {
					// Nearer than the write before it, which is what makes the
					// gate move on every write rather than on the first.
					ttl = base - time.Duration(i)
				}
				if err := s.SetTTL(ctx, "k"+strconv.Itoa(i%keys), value, ttl); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()

			// Asserted from in here, because an arm that does not enter the
			// branch it is named for is a benchmark of something else with the
			// right name on it.
			gate := s.reclaimGate.Load()
			switch {
			case !arm.full && gate != 0:
				b.Fatalf("the gate moved to %d, so this arm is not timing a write that leaves "+
					"it alone", gate)
			case arm.full && gate != fake.NowNanos()+int64(base)-int64(b.N-1):
				b.Fatalf("the gate is at %d after %d writes ending at %d, so the swap this arm "+
					"exists to time did not happen on every one of them",
					gate, b.N, fake.NowNanos()+int64(base)-int64(b.N-1))
			}
		})
	}
}

// A batch too large for the room left looks through the same gate a refused
// single key does.
//
// The escape a batch takes cannot be a refusal withdrawn and tried again,
// because a batch decides each of its keys inside the table and part of it may
// already be written by the time the bound bites, so the room is made before
// the batch starts. What that must not become is a look over every shard taken
// by every batch a bounded store is given, whether or not anything has expired.
// The single-key path learned that one round earlier, where a look repeated per
// refusal made the refusal many times dearer than the refusal it was escaping,
// and a batch touches many shards rather than one, so it has more of the same
// to repeat. One look answers for the batches behind it.
//
// The clock is frozen rather than left to run, because the gate a look closes
// reaches one tick of the clock ahead and a running clock would let that tick
// pass between the batch and the assertion, which would make this a race rather
// than a property.
func TestABatchAtTheBoundLooksThroughTheSameGateARefusalDoes(t *testing.T) {
	const (
		bound   = 64
		batches = 200
	)
	ctx := context.Background()

	for _, name := range append([]string{""}, SweeperStrategies()...) {
		t.Run(strategyName(name), func(t *testing.T) {
			s := NewBalanced(Config{
				MaxEntries: bound,
				Clock:      clock.NewFake(time.Now()),
				Expiration: ExpirationConfig{Sweeper: name, SweepInterval: time.Hour},
			})
			defer closeStore(t, s)

			// One entry whose deadline no run of this reaches, so the store has
			// used expiry and the escape is live, and the rest permanent, so
			// there is nothing anywhere for a look to find.
			if err := s.SetTTL(ctx, "expiring", []byte("v"), time.Hour); err != nil {
				t.Fatal(err)
			}
			for i := 1; i < bound; i++ {
				if err := s.Set(ctx, "k"+strconv.Itoa(i), []byte("v")); err != nil {
					t.Fatal(err)
				}
			}
			if gate := s.reclaimGate.Load(); gate != 0 {
				t.Fatalf("the gate is closed at %d before anything had looked", gate)
			}

			items := []iqkvs.SetItem{{Key: "batched", Value: []byte("v")}}
			if err := s.SetMany(ctx, items); err == nil {
				t.Fatal("a full store took a batch it had no room for")
			}
			gate := s.reclaimGate.Load()
			if now := s.clock.NowNanos(); gate <= now {
				t.Fatalf("a batch that looked over every shard and found nothing left the gate at "+
					"%d with the clock at %d, so every batch behind it repeats the look", gate, now)
			}

			for range batches {
				if err := s.SetMany(ctx, items); err == nil {
					t.Fatal("a full store took a batch it had no room for")
				}
			}
			if moved := s.reclaimGate.Load(); moved != gate {
				t.Errorf("%d batches behind a look that found nothing moved the gate from %d to %d, "+
					"so they were looking rather than reading the answer", batches, gate, moved)
			}
		})
	}
}

// A refused batch is not a sweep pass either.
//
// It is [TestARefusedWriteIsNotASweepPass] for the other write path, and the
// counter fails the same way: a bounded store under pressure refuses
// continuously, so a pass counted per refused batch turns
// [iqkvs.Stats.SweepRuns] from how often the store looked into how often it was
// full. What the batch's escape recovers is still reported under Expired,
// because those entries really did expire and really were given back.
func TestARefusedBatchIsNotASweepPass(t *testing.T) {
	const (
		bound    = 64
		refusals = 500
	)
	ctx := context.Background()

	for _, name := range append([]string{""}, SweeperStrategies()...) {
		t.Run(strategyName(name), func(t *testing.T) {
			s := NewBalanced(Config{
				MaxEntries: bound,
				Expiration: ExpirationConfig{Sweeper: name, SweepInterval: time.Hour},
			})
			defer closeStore(t, s)

			if err := s.SetTTL(ctx, "expiring", []byte("v"), time.Hour); err != nil {
				t.Fatal(err)
			}
			for i := 1; i < bound; i++ {
				if err := s.Set(ctx, "k"+strconv.Itoa(i), []byte("v")); err != nil {
					t.Fatal(err)
				}
			}

			items := []iqkvs.SetItem{{Key: "batched", Value: []byte("v")}}
			before := s.Stats().SweepRuns
			for range refusals {
				if err := s.SetMany(ctx, items); err == nil {
					t.Fatal("the store took a batch it had no room for, so this is not measuring refusals")
				}
			}
			if moved := s.Stats().SweepRuns - before; moved != 0 {
				t.Errorf("%d refused batches were counted as %d sweep passes", refusals, moved)
			}

			s.Sweep()
			if moved := s.Stats().SweepRuns - before; moved != 1 {
				t.Errorf("a sweep by hand moved the pass count by %d rather than by one, so the "+
					"counter is not counting passes either", moved)
			}
		})
	}
}

// A store whose clock is exact is gated too.
//
// The gate a look closes used to reach one tick of the clock and no further,
// whatever the look saw, because a write landing during the look carries a
// deadline of at least one tick from now. An exact clock has no tick, so that
// arithmetic closed the gate at the instant the look had just read and every
// refusal behind it repeated the whole look over every shard. Exactness is what
// a caller chooses an exact clock for, and it is not a reason for the escape
// from [Config.MaxEntries] to cost a walk of the store per refused write.
//
// What answers instead is the deadline itself. Nothing already in the store can
// come due before the earliest deadline a look over the whole store saw, and a
// deadline written after the look, which is the case the tick used to cover, is
// one that lowers the gate once it is written; see [store.noteWrittenDeadline]. The
// two halves are the two assertions here, and the second is the one that fails
// if the gate is simply pushed out to what a look happened to see.
//
// The clock is exact rather than the default coarse one because that is the
// whole subject, and it is frozen so that both halves are properties rather
// than races.
func TestTheEscapeIsGatedOnAnExactClockToo(t *testing.T) {
	const bound = 64
	ctx := context.Background()

	for _, name := range append([]string{""}, SweeperStrategies()...) {
		t.Run(strategyName(name), func(t *testing.T) {
			fake := clock.NewFake(time.Now())
			s := NewBalanced(Config{
				MaxEntries: bound,
				Clock:      fake,
				Expiration: ExpirationConfig{
					Sweeper:         name,
					ClockResolution: -1,
					SweepInterval:   time.Hour,
				},
			})
			defer closeStore(t, s)

			if err := s.SetTTL(ctx, "expiring", []byte("v"), time.Hour); err != nil {
				t.Fatal(err)
			}
			for i := 1; i < bound; i++ {
				if err := s.Set(ctx, "k"+strconv.Itoa(i), []byte("v")); err != nil {
					t.Fatal(err)
				}
			}

			if err := s.Set(ctx, "refused", []byte("v")); err == nil {
				t.Fatal("a full store of live entries took another one")
			}
			gate := s.reclaimGate.Load()
			if now := s.clock.NowNanos(); gate <= now {
				t.Fatalf("a refusal that looked over every shard and found nothing left the gate at "+
					"%d with the clock at %d, so the store gets no gate at all", gate, now)
			}

			// A deadline the look cannot have seen, written by shortening the
			// time to live of a key the store already holds, which is also the
			// ordinary way one arrives at a store that is full.
			if err := s.SetTTL(ctx, "expiring", []byte("v"), time.Millisecond); err != nil {
				t.Fatal(err)
			}
			fake.Advance(2 * time.Millisecond)
			if err := s.Set(ctx, "after", []byte("v")); err != nil {
				t.Fatalf("a store with room refused a write after an earlier refusal found nothing "+
					"to reclaim: %v", err)
			}
		})
	}
}

// A pass allocates nothing, however many shards it walks.
//
// The defect: the callback a pass hands the table was written where it is
// passed, so it was a function value the compiler could not prove stayed on the
// stack and it was built afresh for every shard on every pass, on the
// background loop of every default store and again on every refusal a bound
// withdrew. It is bound once now, at construction; see [sweepSink].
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
func TestASweepPassAllocatesNothingPerShard(t *testing.T) {
	ctx := context.Background()
	arms := []struct {
		name string
		fill func(t *testing.T, s *store)
	}{
		{"nothing has a deadline", func(*testing.T, *store) {}},
		{"deadlines in the future", func(t *testing.T, s *store) {
			t.Helper()
			for i := range 256 {
				if err := s.SetTTL(ctx, "k"+strconv.Itoa(i), []byte("v"), time.Hour); err != nil {
					t.Fatal(err)
				}
			}
		}},
	}

	for _, arm := range arms {
		t.Run(arm.name, func(t *testing.T) {
			b := NewBalanced(Config{})
			defer closeStore(t, b)
			if got := b.table.Shards(); got < 2 {
				t.Fatalf("the store has %d shard, so a cost per shard would be invisible here", got)
			}
			arm.fill(t, b.store)

			if got := testing.AllocsPerRun(100, b.sweepOnce); got != 0 {
				t.Errorf("a pass over %d shards allocated %.0f times, and a pass that hands over a "+
					"callback it already has allocates nothing", b.table.Shards(), got)
			}
		})
	}
}

// BenchmarkSweepPass times the pass, which is what the background loop makes on
// every tick and what a caller asking for the memory back pays for.
//
// The arm that matters is the one where nothing has expired yet, because that
// is what a store with live deadlines does on every tick for as long as those
// deadlines are ahead of it: it visits every shard, finds nothing, and used to
// build a callback per shard to find it. The reclaiming arm times the walk that
// really removes entries, and its refill is outside the timer.
//
// Every strategy is here because the strategy decides which of the two walks a
// pass makes, and the two allocate for different reasons.
//
// No figure is quoted here. What a pass costs belongs to the machine it was
// taken on, and expiry reclamation is where it becomes authoritative.
func BenchmarkSweepPass(b *testing.B) {
	const keys = 4096
	ctx := context.Background()

	for _, name := range append([]string{""}, SweeperStrategies()...) {
		b.Run(strategyName(name), func(b *testing.B) {
			b.Run("nothing expired", func(b *testing.B) {
				s := NewBalanced(Config{Expiration: ExpirationConfig{
					Sweeper: name, SweepInterval: time.Hour,
				}})
				defer func() {
					if err := s.Close(); err != nil {
						b.Error(err)
					}
				}()
				for i := range keys {
					if err := s.SetTTL(ctx, "k"+strconv.Itoa(i), []byte("v"), time.Hour); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					s.Sweep()
				}
			})

			b.Run("reclaiming", func(b *testing.B) {
				s := NewBalanced(Config{Expiration: ExpirationConfig{
					Sweeper: name, SweepInterval: time.Hour, ClockResolution: -1,
				}})
				defer func() {
					if err := s.Close(); err != nil {
						b.Error(err)
					}
				}()
				b.ReportAllocs()
				b.ResetTimer()
				for round := range b.N {
					b.StopTimer()
					for i := range keys {
						key := "k" + strconv.Itoa(round*keys+i)
						if err := s.SetTTL(ctx, key, []byte("v"), time.Nanosecond); err != nil {
							b.Fatal(err)
						}
					}
					b.StartTimer()
					s.Sweep()
				}
			})
		})
	}
}

// A look may not publish an answer that a write has already made untrue.
//
// The defect, and what it did. The gate a refusal reads used to be lowered
// where a time to live becomes a deadline, which is before the entry carrying
// that deadline is in the table, and it was lowered by a comparison that only
// ever lowers. So a write whose deadline was computed while the gate was still
// open lowered nothing at all, and a look walking the shards at that moment
// could not see the entry either: it concluded that the earliest deadline
// anywhere was an hour away and wrote that down afterwards. The store then
// refused writes it had the room for until the hour was up. Reproduced on a
// store bounded at sixty-four with an exact clock, filled with hour-long
// deadlines, with one goroutine shortening a key's deadline to twenty
// milliseconds and another taking the refusal and the look: forty milliseconds
// later, with that key expired and its place free, a write that must be
// admitted was refused with the gate an hour ahead of the clock.
//
// The interleaving is forced rather than waited for. Both tests written for the
// gate before this one were strictly sequential, and the mechanism they rest on
// is only sound when the write and the look do not overlap, which is why this
// shipped. The write is parked between the moment its deadline is computed and
// the moment its entry reaches the table, which is the window the whole defect
// lives in, and the look is taken while it waits.
//
// The clock is exact rather than the default coarse one because that is where
// the answer a look publishes is unbounded: a coarse clock's answer never
// reaches past one tick. It is a fake so that the forty milliseconds are a
// property rather than a wait.
func TestALookDoesNotOutliveADeadlineWrittenWhileItWalked(t *testing.T) {
	const (
		bound = 64
		short = 20 * time.Millisecond
	)
	ctx := context.Background()

	for _, name := range append([]string{""}, SweeperStrategies()...) {
		t.Run(strategyName(name), func(t *testing.T) {
			fake := clock.NewFake(time.Now())
			// The second reading is the one between the deadline and the table:
			// a write reads the clock to turn its time to live into a deadline,
			// and again to tell the table what now is.
			parked := &parkedClock{base: fake, at: 2, reached: make(chan struct{}), release: make(chan struct{})}
			s := NewBalanced(Config{
				MaxEntries: bound,
				Clock:      parked,
				Expiration: ExpirationConfig{
					Sweeper:         name,
					ClockResolution: -1,
					SweepInterval:   time.Hour,
				},
			})
			defer closeStore(t, s)

			for i := range bound {
				if err := s.SetTTL(ctx, "k"+strconv.Itoa(i), []byte("v"), time.Hour); err != nil {
					t.Fatal(err)
				}
			}

			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				parked.arm()
				if err := s.SetTTL(ctx, "k0", []byte("v"), short); err != nil {
					t.Error(err)
				}
			}()

			<-parked.reached
			if err := s.Set(ctx, "refused", []byte("v")); err == nil {
				t.Fatal("a full store of live entries took another one")
			}
			close(parked.release)
			wg.Wait()

			if gate, due := s.reclaimGate.Load(), fake.NowNanos()+int64(short); gate > due {
				t.Errorf("the gate is at %d, %v past the earliest deadline the store holds, so the "+
					"look wrote its answer over a deadline it never saw", gate, time.Duration(gate-due))
			}
			fake.Advance(2 * short)
			if err := s.Set(ctx, "after", []byte("v")); err != nil {
				t.Fatalf("a store with an expired entry and a free place refused a write: %v", err)
			}
		})
	}
}

// parkedClock stops one goroutine at a chosen reading of the clock, so that a
// test can decide what happens while a write is halfway through.
//
// It is the injectable clock in the shape [Config.Clock] takes one, wrapping a
// fake so that the test still controls what time it is. Only a store whose
// clock resolution is negative reads it once per operation, which is the
// configuration the tests using it are about.
type parkedClock struct {
	base *clock.Fake

	// at is which reading by the armed goroutine parks, counted from one.
	at int64

	armed   atomic.Bool
	reads   atomic.Int64
	once    sync.Once
	reached chan struct{}
	release chan struct{}
}

// arm makes the calling goroutine the one that parks. It is called by that
// goroutine itself, so that no other reader of the clock can reach the park
// before the one the test means to stop.
func (c *parkedClock) arm() { c.armed.Store(true) }

// Now returns the time, parking the armed goroutine at the chosen reading.
func (c *parkedClock) Now() time.Time {
	if c.armed.Load() && c.reads.Add(1) == c.at {
		c.once.Do(func() {
			// Disarmed from inside the park, so that the goroutine the test
			// releases to is free to read the clock as often as it likes.
			c.armed.Store(false)
			close(c.reached)
			<-c.release
		})
	}
	return c.base.Now()
}

// The same overlap on the clock a store gets when it asks for nothing.
//
// [TestALookDoesNotOutliveADeadlineWrittenWhileItWalked] is this property on an
// exact clock, where a look's answer reaches as far as the earliest deadline it
// saw and a stranded write stays stranded for an hour. The coarse clock, which
// is the default, was argued to be safe from it: a look's answer there never
// reaches past one tick, and a time to live is rounded up to a tick, so no
// deadline can fall inside the answer. That argument compares two instants read
// by two goroutines. A write that reads the clock in one tick and lands during
// a look that read it in the next carries a deadline the answer is allowed to
// sit past, and the write it strands is stranded for a tick rather than for an
// hour, which is why nothing had noticed.
//
// So this runs at the default configuration, which is the whole point of it,
// and the interleaving is forced at the seam the defect lives in: a deadline is
// computed, the clock ticks, a look walks the shards without the entry in them,
// and only then does the entry arrive.
//
// It needs the hook build tag, because a tick that lands between two clock
// readings is a window of nanoseconds and this test is not willing to hunt for
// one.
func TestAWriteThatLandsDuringALookTakesTheLooksAnswerAway(t *testing.T) {
	if !testhook.Enabled {
		t.Skip("build with -tags iqkvs_testhooks: without it the write cannot be parked mid-flight")
	}
	const bound = 64
	ctx := context.Background()

	for _, arm := range []struct {
		name string
		// resolution is what [ExpirationConfig.ClockResolution] is set to, and
		// a negative one asks for the exact clock exactly as a caller does.
		resolution time.Duration
		// tick is what the store's clock is moved on by while the write is
		// parked, which is a whole tick on the coarse clock and nothing at all
		// on the exact one, where the defect needs no help.
		tick time.Duration
	}{
		{"clock=default", 0, time.Millisecond},
		{"clock=exact", -1, 0},
	} {
		t.Run(arm.name, func(t *testing.T) {
			fake := clock.NewFake(time.Now())
			s := NewBalanced(Config{
				MaxEntries: bound,
				Clock:      fake,
				Expiration: ExpirationConfig{
					ClockResolution: arm.resolution,
					SweepInterval:   time.Hour,
				},
			})
			defer closeStore(t, s)

			for i := range bound {
				if err := s.SetTTL(ctx, "k"+strconv.Itoa(i), []byte("v"), time.Hour); err != nil {
					t.Fatal(err)
				}
			}

			// Installed after the fill, so that the barrier parks the one write
			// this test is about rather than the sixty-four that set it up.
			park := testhook.NewBarrier("expiry.deadline")
			defer park.Close()

			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := s.SetTTL(ctx, "k0", []byte("v"), time.Millisecond); err != nil {
					t.Error(err)
				}
			}()
			park.Wait(1)

			// The deadline is computed and the entry is not in the table, which
			// is where the tick belongs: it is what makes the look's own
			// instant later than the write's.
			fake.Advance(arm.tick)
			if s.coarse != nil {
				s.coarse.Tick()
			}
			if err := s.Set(ctx, "refused", []byte("v")); err == nil {
				t.Fatal("a full store of live entries took another one")
			}
			park.Release()
			wg.Wait()

			due := s.earliestHeldDeadline()
			if gate := s.reclaimGate.Load(); gate > due {
				t.Errorf("the gate is at %d, %v past the earliest deadline the store holds, so a "+
					"look that walked before the entry arrived answered for it anyway",
					gate, time.Duration(gate-due))
			}

			// Past the deadline the parked write left behind, so that its entry
			// is one no operation can see and its place is one a write needs.
			fake.Set(time.Unix(0, due+1))
			if s.coarse != nil {
				s.coarse.Tick()
			}
			if err := s.Set(ctx, "after", []byte("v")); err != nil {
				t.Fatalf("a store holding an entry whose deadline has passed, in a place a write "+
					"needs, refused that write: %v", err)
			}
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

// A look that finished walking before a write landed does not answer for it.
//
// It is the other half of the window
// [TestAWriteThatLandsDuringALookTakesTheLooksAnswerAway] holds open. There the
// entry had not reached the table when the look walked past its shard; here the
// look has walked every shard and not yet written down what it concluded, and
// the entry arrives, complete and countable, in between. Both leave a look
// about to publish an answer that is already untrue, and the answer used to
// land: it was a store rather than a swap, so it overwrote the deadline the
// write had just left behind.
//
// The exact clock only, and that is a statement about the coarse one rather
// than an omission. At this seam the look has already read its instant, so a
// write that lands afterwards reads the same tick or a later one, and its
// deadline is a tick past that; the answer a coarse look publishes reaches one
// tick from its own instant and therefore cannot reach past that deadline. The
// exact clock has no such arithmetic: its answer is the earliest deadline the
// look saw, which is an hour away, and the deadline that just landed is twenty
// milliseconds away.
//
// It needs the hook build tag, because the seam is between two statements.
func TestALookThatFinishedWalkingDoesNotAnswerForAWriteThatLanded(t *testing.T) {
	if !testhook.Enabled {
		t.Skip("build with -tags iqkvs_testhooks: without it the look cannot be parked between " +
			"its walk and its answer")
	}
	const (
		bound = 64
		short = 20 * time.Millisecond
	)
	ctx := context.Background()

	fake := clock.NewFake(time.Now())
	s := NewBalanced(Config{
		MaxEntries: bound,
		Clock:      fake,
		Expiration: ExpirationConfig{ClockResolution: -1, SweepInterval: time.Hour},
	})
	defer closeStore(t, s)

	for i := range bound {
		if err := s.SetTTL(ctx, "k"+strconv.Itoa(i), []byte("v"), time.Hour); err != nil {
			t.Fatal(err)
		}
	}

	park := testhook.NewBarrier("expiry.look.walked")
	defer park.Close()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := s.Set(ctx, "refused", []byte("v")); err == nil {
			t.Error("a full store of live entries took another one")
		}
	}()
	park.Wait(1)

	// The whole write, from the deadline to the entry to the accounting, while
	// the look holds an answer that predates all of it.
	if err := s.SetTTL(ctx, "k0", []byte("v"), short); err != nil {
		t.Fatal(err)
	}
	park.Release()
	wg.Wait()

	due := s.earliestHeldDeadline()
	if gate := s.reclaimGate.Load(); gate > due {
		t.Errorf("the gate is at %d, %v past the earliest deadline the store holds, so the look "+
			"published an answer a completed write had already made untrue",
			gate, time.Duration(gate-due))
	}

	fake.Set(time.Unix(0, due+1))
	if err := s.Set(ctx, "after", []byte("v")); err != nil {
		t.Fatalf("a store holding an entry whose deadline has passed, in a place a write needs, "+
			"refused that write: %v", err)
	}
}

// The same two halves again, hunted for rather than forced.
//
// [TestALookDoesNotOutliveADeadlineWrittenWhileItWalked] and
// [TestALookThatFinishedWalkingDoesNotAnswerForAWriteThatLanded] each hold one
// interleaving still and assert what happens in it. This one runs the two
// goroutines against each other and asserts the property the gate has to keep
// however they land: the gate may never sit past the earliest deadline the
// store physically holds, because an entry whose deadline has passed and which
// no sweep has reached is still holding its place, and the refusal that would
// have given that place back reads this word and stops.
//
// It is here because the hooks the other two use are behind a build tag, and a
// property that is only checked in a build nobody runs is not a property that
// is checked. This one needs no tag and no hook, and the interleaving it is
// looking for is common enough that a few hundred rounds find it: on the tree
// this was written against it failed in the first fifty.
//
// The deadline the store holds is read from the table at the zero time, which
// is the physical view rather than the visible one, and that is the whole of
// what makes it the right bound: a look that skipped an entry nothing can see
// would be skipping exactly the room the escape exists to find.
//
// The clock is exact rather than the default coarse one because that is where a
// look's answer reaches past a tick, and frozen because nothing here should
// depend on a deadline arriving while the round is still running.
func TestAWriteAndALookThatOverlapLeaveTheGateOnTheNearerDeadline(t *testing.T) {
	const (
		bound  = 64
		rounds = 400
		short  = 20 * time.Millisecond
	)
	ctx := context.Background()

	for round := range rounds {
		fake := clock.NewFake(time.Now())
		s := NewBalanced(Config{
			MaxEntries: bound,
			Clock:      fake,
			Expiration: ExpirationConfig{ClockResolution: -1, SweepInterval: time.Hour},
		})
		for i := range bound {
			if err := s.SetTTL(ctx, "k"+strconv.Itoa(i), []byte("v"), time.Hour); err != nil {
				t.Fatal(err)
			}
		}

		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if err := s.SetTTL(ctx, "k0", []byte("v"), short); err != nil {
				t.Error(err)
			}
		}()
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if err := s.Set(ctx, "refused", []byte("v")); err == nil {
				t.Error("a full store of live entries took another one")
			}
		}()
		close(start)
		wg.Wait()

		gate, due := s.reclaimGate.Load(), s.earliestHeldDeadline()
		if gate > due {
			t.Fatalf("round %d: the gate is at %d, %v past the earliest deadline the store holds, "+
				"so a write that lands while a look is walking can be refused a place that is free",
				round, gate, time.Duration(gate-due))
		}
		closeStore(t, s)
	}
}

// A look that cannot get straight into a shard still learns what is in it.
//
// The defect, and what it cost. A look walked the shards with a try rather than
// a wait, and a shard another reclaimer was already inside was walked past. It
// then wrote down what it had concluded as though it had seen the store: on the
// coarse clock, which is the default, the gate closes one tick from the instant
// the look read, and the reasoning behind that tick is about deadlines this
// store issues from that instant onwards, not about one issued earlier and
// already passed. So a store with an expired entry in a shard the look could
// not enter closed the gate past that entry's deadline, and the refusal behind
// the look read the gate, did not look, and was turned away from a place that
// was free. The exact clock was spared, and only by accident: its own
// arithmetic leaves the gate at the instant just read, which is no gate, so it
// went on looking.
//
// [TestAWriteThatLandsDuringALookTakesTheLooksAnswerAway] and
// [TestALookThatFinishedWalkingDoesNotAnswerForAWriteThatLanded] are the same
// stranded write through the other two doors, where the entry arrives while the
// look is walking or after it has finished. This one is the door where the
// entry was there all along and the look was not let in, so a fix aimed at
// either of those does not close it.
//
// Both clocks, because the gate has an answer for each of them and the
// completed walk is now what both of them rest on. The exact arm passed before
// the fix, for the accident above, and is here so that the answer it now gives,
// which is a real gate rather than none, stays honest.
//
// Nothing is hoped for. The shard is held by the test itself, which is what a
// background pass, a [store.Sweep] by hand and another refusal's look each do
// to a shard while they are inside it, and the lock is handed over only once
// the look has tried it, failed, and started waiting: [store.reclaimWaits] is
// the word that says so, and spinning on it rather than sleeping is what makes
// the interleaving the test's rather than the scheduler's.
//
// The bound and the injected clock are the state under examination rather than
// a convenience: the gate is only ever read by a write a bound is refusing, and
// a clock the test moves is what puts an entry past its deadline at an instant
// the test chooses instead of one it waits for.
func TestALookThatCannotGetIntoAShardStillSeesTheDeadlineInIt(t *testing.T) {
	// Two entries in the one held shard, so that the look which waits for it
	// has a place for the write it is escaping on behalf of and a place left
	// over for the write behind that one. With a single entry the two writes
	// would be competing for the same slot and neither answer would say
	// anything about the gate.
	const bound = 64
	ctx := context.Background()

	for _, arm := range []struct {
		name string
		// resolution is what [ExpirationConfig.ClockResolution] is set to, and
		// a negative one asks for the exact clock exactly as a caller does.
		resolution time.Duration
	}{
		{"clock=default", 0},
		{"clock=exact", -1},
	} {
		t.Run(arm.name, func(t *testing.T) {
			fake := clock.NewFake(time.Now())
			s := NewBalanced(Config{
				MaxEntries: bound,
				Clock:      fake,
				Expiration: ExpirationConfig{
					ClockResolution: arm.resolution,
					// An interval no run reaches, so the background pass is
					// never what reclaims here or what holds the shard.
					SweepInterval: time.Hour,
				},
			})
			defer closeStore(t, s)

			held, doomed := twoKeysInOneShard(t, s.store)
			for _, key := range doomed {
				if err := s.SetTTL(ctx, key, []byte("v"), time.Millisecond); err != nil {
					t.Fatal(err)
				}
			}
			for i := len(doomed); i < bound; i++ {
				if err := s.SetTTL(ctx, "k"+strconv.Itoa(i), []byte("v"), time.Hour); err != nil {
					t.Fatal(err)
				}
			}

			// Past those two deadlines, so their entries are physically present
			// and invisible to every operation, and their places are the room
			// the writes below need.
			fake.Advance(time.Second)
			if s.coarse != nil {
				s.coarse.Tick()
			}
			for _, key := range doomed {
				if _, ok, err := s.Get(ctx, key); err != nil || ok {
					t.Fatalf("%q is still visible after its deadline passed (%v)", key, err)
				}
			}

			s.sweepLocks[held].Lock()
			done := make(chan struct{})
			go func() {
				defer close(done)
				if err := s.Set(ctx, "behind", []byte("v")); err != nil {
					t.Errorf("the write whose look had to wait for a shard was refused a place "+
						"that shard was holding for it: %v", err)
				}
			}()
			waitForALookToWait(t, s.store)
			s.sweepLocks[held].Unlock()
			<-done

			due := s.earliestHeldDeadline()
			if gate := s.reclaimGate.Load(); gate > due {
				t.Errorf("the gate is at %d, %v past the earliest deadline the store holds, so a "+
					"look that could not get into a shard answered for what was in it anyway",
					gate, time.Duration(gate-due))
			}
			if err := s.Set(ctx, "after", []byte("v")); err != nil {
				t.Fatalf("a store holding an entry whose deadline has passed, in a place a write "+
					"needs, refused that write: %v", err)
			}
		})
	}
}

// twoKeysInOneShard returns a shard of the store's table and two keys that land
// in it.
//
// The keys are found rather than written down, because the hasher a store is
// built with is not the same from one store to the next and a pair that shared
// a shard yesterday need not share one today. What the test needs is only that
// the pair share a shard with each other, so any pair that does will do.
func twoKeysInOneShard(t *testing.T, s *store) (shard int, keys []string) {
	t.Helper()

	shards := s.table.Shards()
	seen := make(map[int]string, shards)
	for i := range 1000 {
		key := "expiring" + strconv.Itoa(i)
		at := ihash.Shard(s.table.Hash(key), shards)
		if first, dup := seen[at]; dup {
			return at, []string{first, key}
		}
		seen[at] = key
	}
	t.Fatalf("no two of a thousand keys shared one of %d shards, so this store's hasher is "+
		"not distributing keys at all", shards)
	return 0, nil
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

// waitForALookToWait blocks until a look has met a shard it could not get
// straight into, so that a test holding such a shard hands it over at a moment
// it chose rather than one the scheduler chose.
//
// It spins rather than sleeping, because what it is waiting for is a goroutine
// reaching a lock this one already holds, which is microseconds away or never.
// The bound is there so that a look which stops waiting altogether fails this
// test with something to read instead of hanging it until the go test deadline.
func waitForALookToWait(t *testing.T, s *store) {
	t.Helper()

	for range 1 << 22 {
		if s.looksThatWaited() > 0 {
			return
		}
		runtime.Gosched()
	}
	t.Fatal("no look ever waited for the shard this test is holding, so either the look walked " +
		"past it or it never reached it, and nothing below is about a contended look")
}

// Every table keeps the gate behind the deadlines it is holding, including when
// a look has to wait for the shard those deadlines are in.
//
// [TestALookThatCannotGetIntoAShardStillSeesTheDeadlineInIt] holds this at the
// default engine, which is where the defect was found. This holds it at every
// engine registered, through both front ends, because the gate is the store's
// and the deadline it must stay behind is the table's: the earliest deadline a
// look learns about comes back from [engine.Engine.SweepShard], so a table that
// reports one later than a deadline it still holds strands a write through a
// front end that is doing everything right. The last two rounds each corrected
// a front end and left tables wrong underneath it, and this is the sweep that
// would have said so.
//
// One shard, because a bound is divided across the shards and the evicting
// table keeps its share per shard: at the default count a store bounded at
// eight holds at most one entry in each of them, and there would be nothing to
// fill. The evicting table is also given the policy that refuses rather than
// discarding, because a table that quietly drops a key when it is full never
// refuses a write and so never asks the gate anything. Which table that is
// comes from Validate rather than from a name written here, so a second
// evicting candidate is covered on the day it is registered.
//
// The clock is the default coarse one, which is the one the defect was in, and
// a fake so that the deadlines pass at an instant this test chooses rather than
// at one it waits for.
func TestEveryTableKeepsTheGateBehindTheDeadlinesItHolds(t *testing.T) {
	const (
		bound   = 8
		expired = 2
	)
	ctx := context.Background()

	for _, kind := range EngineKinds() {
		for _, role := range []EngineKind{EngineCOW, EngineStriped} {
			t.Run(kind.String()+"/"+roleName(role), func(t *testing.T) {
				fake := clock.NewFake(time.Now())
				cfg := Config{
					Engine:     kind,
					Shards:     1,
					MaxEntries: bound,
					Clock:      fake,
					Expiration: ExpirationConfig{SweepInterval: time.Hour},
				}
				evicts := cfg.Validate(role) != nil
				if evicts {
					cfg.Eviction = bounded.RejectPolicy
				}
				if err := cfg.Validate(role); err != nil {
					t.Skipf("this kind cannot serve this role at all: %v", err)
				}

				var s *store
				switch role {
				case EngineCOW:
					s = NewReadMostly(cfg).store
				default:
					s = NewBalanced(cfg).store
				}
				defer closeStore(t, s)

				for i := range bound {
					ttl := time.Hour
					if i < expired {
						ttl = time.Millisecond
					}
					if err := s.SetTTL(ctx, "k"+strconv.Itoa(i), []byte("v"), ttl); err != nil {
						t.Fatal(err)
					}
				}
				fake.Advance(time.Second)
				if s.coarse != nil {
					s.coarse.Tick()
				}

				// The one shard, held, which is what a background pass, a Sweep
				// by hand and another refusal's look each do to a shard while
				// they are inside it.
				s.sweepLocks[0].Lock()
				done := make(chan struct{})
				var behind error
				go func() {
					defer close(done)
					behind = s.Set(ctx, "behind", []byte("v"))
				}()
				waited := aLookWaitedOrTheWriteFinished(s, done)
				s.sweepLocks[0].Unlock()
				<-done

				// Which of the two paths a table takes is the table's own, and
				// this is the assertion that each of them took the one it is
				// here for. A table that keeps a bound of its own takes back
				// the room an expired entry is holding inside its own critical
				// section, so a write into it is never refused and never asks
				// the store's gate anything; every other table hands the
				// refusal to the store, and the store's look is what has to
				// wait for the shard this test is holding. Both still owe the
				// two writes below.
				if !evicts && !waited {
					t.Fatal("no look ever waited for the shard this test is holding, so nothing " +
						"here is about a look that met a shard it could not get into")
				}
				if behind != nil {
					t.Errorf("a store whose slots are held by %d entries no operation can see "+
						"refused a write (a look waited for the shard: %v): %v",
						expired, waited, behind)
				}
				due := s.earliestHeldDeadline()
				if gate := s.reclaimGate.Load(); gate > due {
					t.Errorf("the gate is at %d, %v past the earliest deadline the store holds "+
						"(a look waited for the shard: %v)", gate, time.Duration(gate-due), waited)
				}
				if err := s.Set(ctx, "after", []byte("v")); err != nil {
					t.Errorf("the write behind the look was refused a place an expired entry "+
						"was holding (a look waited for the shard: %v): %v", waited, err)
				}
			})
		}
	}
}

// aLookWaitedOrTheWriteFinished blocks until either a look has met a shard it
// could not get straight into, or the write that would have taken one finished
// without needing to.
//
// The second outcome is not a failure and is why this reports which happened. A
// table that keeps a bound of its own takes back the room an expired entry is
// holding inside its own critical section, so a write into such a store is
// never refused, never asks the store's gate anything, and never takes a look
// at all. What both outcomes still owe the caller is the same: the write is
// admitted and the gate is behind what the store is holding.
func aLookWaitedOrTheWriteFinished(s *store, done <-chan struct{}) bool {
	for {
		if s.looksThatWaited() > 0 {
			return true
		}
		select {
		case <-done:
			return false
		default:
			runtime.Gosched()
		}
	}
}

// residentBatchStore builds one engine kind through one front end, bounded at
// n, over a clock the test drives from at, and reports whether the kind can
// serve that role at all.
//
// None of the three settings is the default and each of them is the state under
// examination. One shard, because a bound is divided across the shards and at
// the default count a store bounded at four holds at most one entry in each of
// them, so there would be nothing at the bound to rewrite. An exact clock and a
// driven one, so the deadlines pass at the instant the test says rather than at
// one it waits for. A sweep interval of an hour, so no background pass reaches
// the entries: the whole question is what the two write paths do about entries
// that are physically present and invisible, and a swept store has none.
func residentBatchStore(t *testing.T, kind, role EngineKind, n int64, at time.Time) (s *store, fake *clock.Fake, evicts, ok bool) {
	t.Helper()

	fake = clock.NewFake(at)
	cfg := Config{
		Engine:     kind,
		Shards:     1,
		MaxEntries: n,
		Clock:      fake,
		Expiration: ExpirationConfig{ClockResolution: -1, SweepInterval: time.Hour},
	}
	if cfg.Validate(role) != nil {
		// The kind discards entries rather than refusing, so it has to be told
		// what to discard. Which kind that is comes from Validate rather than
		// from a name written here, so a second evicting candidate is covered
		// on the day it is registered. Such a table keeps the bound itself, so
		// the store stands its own escape down and what it gives back is the
		// table's own business, which is why the caller is told which kind it
		// has.
		cfg.Eviction = bounded.RejectPolicy
		evicts = true
	}
	if err := cfg.Validate(role); err != nil {
		return nil, nil, false, false
	}
	if role == EngineCOW {
		return storeOf(t, NewReadMostly(cfg)), fake, evicts, true
	}
	return storeOf(t, NewBalanced(cfg)), fake, evicts, true
}

// The property: one front end's two write paths tell a caller the same thing
// about the same workload. Rewriting keys the store already holds needs no room
// at all, because such a write reuses the slot the key is already in, so
// neither path reclaims anything and neither announces an expiry, whether the
// writes arrive one at a time or as a batch.
//
// The defect this was written for: the reclamation in front of a batch asked for
// one place per item and took no account of whether that item's key already held
// a slot. A store at its bound therefore reclaimed its own expired entries to
// make room the batch did not need, counted each of them under
// [iqkvs.Stats.Expired] and published an [iqkvs.EventExpire] for each, where the
// same writes done one at a time reuse the slot inside the table's own critical
// section and announce nothing. Measured on every engine kind through both front
// ends: a store bounded at four holding four of its own expired entries, given
// those four keys again, moved Expired from zero to four and published four
// expiry events through SetMany and through AtomicSetMany, and moved nothing at
// all through four Sets.
//
// The batch paths are held against the single-key path rather than against zero,
// because what a store gives back is the table's business on a table that keeps
// its own bound, and a number written here would be asserting one table's answer
// of all of them. What no table gets to differ about is whether the answer
// depends on which door the same writes came through.
//
// See [residentBatchStore] for why this is not the default configuration.
func TestABatchRewritingResidentKeysReclaimsWhatTheSameWritesDoSingly(t *testing.T) {
	const bound = 4
	ctx := context.Background()

	// what one arm did to the two things a caller can see.
	type outcome struct {
		expired uint64
		events  int
	}

	arms := []struct {
		name string
		run  func(t *testing.T, s *store, items []iqkvs.SetItem)
	}{
		{"Set", func(t *testing.T, s *store, items []iqkvs.SetItem) {
			for _, it := range items {
				if err := s.Set(ctx, it.Key, it.Value); err != nil {
					t.Fatal(err)
				}
			}
		}},
		{"SetMany", func(t *testing.T, s *store, items []iqkvs.SetItem) {
			if err := s.SetMany(ctx, items); err != nil {
				t.Fatal(err)
			}
		}},
		{"AtomicSetMany", func(t *testing.T, s *store, items []iqkvs.SetItem) {
			if err := s.AtomicSetMany(ctx, items); err != nil {
				t.Fatal(err)
			}
		}},
	}

	for _, kind := range EngineKinds() {
		for _, role := range []EngineKind{EngineCOW, EngineStriped} {
			t.Run(kind.String()+"/"+roleName(role), func(t *testing.T) {
				got := make(map[string]outcome, len(arms))
				// Set by every arm to the same answer, since every arm builds
				// the same store; it decides which assertion below applies.
				var evicts bool
				for _, arm := range arms {
					s, fake, discards, ok := residentBatchStore(t, kind, role, bound, time.Now())
					evicts = discards
					if !ok {
						// Not every kind can serve every role; the role's own
						// tests cover which, and this one covers the ones that
						// can.
						t.Skipf("%s cannot serve as the %s engine", kind, roleName(role))
					}

					items := make([]iqkvs.SetItem, bound)
					for i := range items {
						items[i] = iqkvs.SetItem{Key: "k" + strconv.Itoa(i), Value: []byte("v")}
						if err := s.SetTTL(ctx, items[i].Key, []byte("v"), time.Minute); err != nil {
							t.Fatal(err)
						}
					}
					// Past every deadline, with no sweep to run, so the store
					// is at its bound and everything in it is invisible.
					fake.Advance(2 * time.Minute)
					switch n, err := s.Len(ctx); {
					case err != nil:
						t.Fatal(err)
					default:
						if n != 0 {
							t.Fatalf("%d entries are still visible after their deadlines passed, so this run is not about expired entries", n)
						}
					}
					if n := s.Stats().Entries; n != bound {
						t.Fatalf("the table holds %d entries and the bound is %d, so the store is not at its bound and nothing here has to make room", n, bound)
					}

					c, stop := watchExpiries(t, s)
					before := s.Stats().Expired
					arm.run(t, s, items)
					stop()
					got[arm.name] = outcome{expired: s.Stats().Expired - before, events: c.count()}

					switch n, err := s.Len(ctx); {
					case err != nil:
						t.Fatal(err)
					default:
						if n != bound {
							t.Errorf("%s: the store holds %d of the %d keys it was just given", arm.name, n, bound)
						}
					}
				}

				single := got["Set"]
				for _, arm := range arms[1:] {
					if batch := got[arm.name]; batch != single {
						t.Errorf("%s reclaimed %d entries and published %d expiries where the same writes one at a time reclaimed %d and published %d, for keys the store already held",
							arm.name, batch.expired, batch.events, single.expired, single.events)
					}
				}
				if !evicts && single != (outcome{}) {
					// Held as well as the comparison, because two paths that
					// agree can agree on the wrong answer: this is the answer.
					// Only a table that keeps its own bound is exempt, and only
					// because what it gives back to make room is its own.
					t.Errorf("rewriting %d keys the store already held reclaimed %d entries and published %d expiries, and such a write needs no room at all",
						bound, single.expired, single.events)
				}
			})
		}
	}
}

// The property: the escape from [Config.MaxEntries] runs on a store whose clock
// reads an instant before the epoch exactly as it does on one whose clock does
// not. A bounded store holding nothing but entries whose deadlines have passed
// has room for a new key, and what makes that room is a look, so a look that is
// never taken is a store that refuses for ever.
//
// The defect this was written for: the gate a look closes is one word holding
// three different things, and only one of them is an instant; see
// [store.gateHolds]. A refusal decided whether to look by comparing the clock
// against that word, which reads an open gate as an instant in the future as
// soon as the clock itself is negative. [Config.Clock] set to 1900 is one line
// of configuration and makes every clock reading negative, so on such a store
// no refusal ever looked, nothing was ever given back, and the bound was kept
// against entries that no operation could see.
//
// Both clocks are here rather than only the one that failed, because what this
// asserts is that they answer the same, and a test of the failing one alone
// would pass on a store that had stopped reclaiming for everybody.
//
// See [residentBatchStore] for why this is not the default configuration.
func TestABoundedStoreReclaimsOnAClockBeforeTheEpoch(t *testing.T) {
	const bound = 4
	ctx := context.Background()

	for _, at := range []time.Time{
		time.Date(1900, time.January, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC),
	} {
		t.Run(strconv.Itoa(at.Year()), func(t *testing.T) {
			for _, kind := range EngineKinds() {
				for _, role := range []EngineKind{EngineCOW, EngineStriped} {
					t.Run(kind.String()+"/"+roleName(role), func(t *testing.T) {
						s, fake, evicts, ok := residentBatchStore(t, kind, role, bound, at)
						if !ok {
							t.Skipf("%s cannot serve as the %s engine", kind, roleName(role))
						}
						if evicts {
							// The table keeps the bound itself and takes the
							// room back inside its own critical section, so
							// there is no refusal here for a look to answer.
							t.Skip("this kind discards entries rather than refusing, so the escape this measures is stood down")
						}

						for i := range bound {
							if err := s.SetTTL(ctx, "k"+strconv.Itoa(i), []byte("v"), time.Minute); err != nil {
								t.Fatal(err)
							}
						}
						// Past every deadline, with no sweep to run, so every
						// place in the store is held by an entry nothing can
						// see and nothing has reclaimed.
						fake.Advance(2 * time.Minute)

						if err := s.Set(ctx, "fresh", []byte("v")); err != nil {
							t.Errorf("a store bounded at %d whose %d entries have all expired refused another one: %v",
								bound, bound, err)
						}
					})
				}
			}
		})
	}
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
									switch _, ok, err := s.Get(ctx, "k"); {
									case err != nil:
										t.Fatal(err)
									default:
										if !ok {
											t.Fatal("the entry is invisible before its deadline")
										}
									}

									move(exp)
									switch _, ok, err := s.Get(ctx, "k"); {
									case err != nil:
										t.Fatal(err)
									default:
										if ok {
											t.Error("the entry is still visible at its deadline")
										}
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

// What the deadline a write computes costs, at each end of the arithmetic.
//
// [store.expiryFor] is the one place a time to live becomes a deadline and it
// is on every write path there is, so what it costs is what every expiring
// write pays. It used to be an addition; it is now an addition and the two
// comparisons that decide whether the sum left the range, plus one that keeps
// it off the value that means "no deadline at all". The arms are the three
// answers those comparisons can reach, and the first of them is the ordinary
// write that pays for the other two.
//
// The store here is unbounded and names no strategy, so nothing but the table
// and this arithmetic is in the measurement: a bounded store also moves the
// gate on such a write, and BenchmarkAWriteThatCarriesADeadline is where that
// is priced.
//
// Each arm asserts from inside that its own time to live really does reach the
// branch it is named for, and it asserts it about the inputs rather than about
// the deadline that comes out, so that the same assertion holds whichever way
// the arithmetic behaves.
//
// Compare reclamation policies using retained measurements from the same workload.
func BenchmarkTheDeadlineAWriteComputes(b *testing.B) {
	ctx := context.Background()

	for _, arm := range []struct {
		name string
		at   time.Time
		// ttl is computed from the clock reading, because two of the three
		// branches are reached by a time to live that depends on where the
		// clock is.
		ttl func(now int64) time.Duration
	}{
		{
			"a deadline that fits",
			time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC),
			func(int64) time.Duration { return time.Hour },
		},
		{
			"a deadline past the end of the range",
			time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC),
			func(int64) time.Duration { return math.MaxInt64 },
		},
		{
			"a deadline that lands on the sentinel",
			time.Date(1900, time.January, 1, 0, 0, 0, 0, time.UTC),
			func(now int64) time.Duration { return time.Duration(-now) },
		},
	} {
		b.Run(arm.name, func(b *testing.B) {
			fake := clock.NewFake(arm.at)
			s := NewBalanced(Config{
				Shards: 1,
				Clock:  fake,
				Expiration: ExpirationConfig{
					// Exact, so the arm pays for no rounding, and an interval
					// no run reaches, so no background pass is in the way.
					ClockResolution: -1,
					SweepInterval:   time.Hour,
				},
			})
			defer func() {
				if err := s.Close(); err != nil {
					b.Error(err)
				}
			}()

			now := fake.NowNanos()
			ttl := arm.ttl(now)

			// The clock does not move during the run, so what is asserted here
			// about this one time to live is true of every write below.
			fits := int64(ttl) <= math.MaxInt64-now
			switch arm.name {
			case "a deadline that fits":
				if !fits || now+int64(ttl) == 0 {
					b.Fatalf("a time to live of %s from %d does not reach the branch this arm is named for", ttl, now)
				}
			case "a deadline past the end of the range":
				if fits {
					b.Fatalf("a time to live of %s from %d stays inside the range, so this arm times no saturation", ttl, now)
				}
			case "a deadline that lands on the sentinel":
				if now+int64(ttl) != 0 {
					b.Fatalf("a time to live of %s from %d sums to %d rather than to the sentinel", ttl, now, now+int64(ttl))
				}
			}

			value := []byte("v")
			b.ResetTimer()
			for range b.N {
				if err := s.SetTTL(ctx, "k", value, ttl); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// imageOfOneEntry builds a well-formed image holding one entry with a chosen
// deadline, which is the only way to name a deadline no write can produce.
//
// It is here rather than beside the other image tests because those are outside
// the package and this test is inside it: what it asserts is what the table is
// physically holding, and the physical view is not something an exported call
// offers. The layout is the format's own, a content region followed by one
// thirty-two byte record, wrapped in the header the arena writes.
func imageOfOneEntry(t *testing.T, key, value string, exp int64) []byte {
	t.Helper()

	// The content region opens with a zero byte so that no key or value sits at
	// offset zero, which the format uses for an absent reference.
	payload := make([]byte, 0, 1+len(key)+len(value)+imageRecordSize)
	payload = append(payload, 0)
	payload = append(payload, key...)
	payload = append(payload, value...)

	record := make([]byte, imageRecordSize)
	binary.BigEndian.PutUint64(record[imageRecKey:imageRecVal], 1<<24|uint64(len(key)))
	binary.BigEndian.PutUint64(record[imageRecVal:imageRecVer], (1+uint64(len(key)))<<24|uint64(len(value)))
	binary.BigEndian.PutUint64(record[imageRecVer:imageRecExp], 1)
	binary.BigEndian.PutUint64(record[imageRecExp:], uint64(exp))

	payload = append(payload, record...)
	head, err := arena.Header{
		PayloadLen: uint64(len(payload)),
		Entries:    1,
		PayloadCRC: crc32.Checksum(payload, crc32.MakeTable(crc32.Castagnoli)),
	}.MarshalBinary()
	if err != nil {
		t.Fatalf("building an image header: %v", err)
	}
	return append(head, payload...)
}

// The property: no entry in a store carries the instant the front end names to
// ask a table what it is physically holding.
//
// That instant is [physicalNow], and [engine.Record.Expired] answers true for a
// deadline of exactly that value, so an entry carrying it is expired even to
// the question that is supposed to see everything. Such an entry is invisible
// to every operation and to the enumeration a load makes of the entries it is
// replacing, so a load never removes it, the count kept against
// [Config.MaxEntries] never gets its slot back, and nothing in the store can
// ever explain the space.
//
// Both doors into a store are held here. A written deadline is a clock reading
// plus a strictly positive duration and the addition saturates, so it can only
// ever move later and can never reach the bottom of the range; that is what
// TestADeadlineIsAnInstantUnderEveryStrategyOnEveryClock asserts from the front
// of the store. An image names whatever sixty-four bits it likes, which is this
// one, and [decodeImage] raises that single value by a nanosecond on the way
// in. Nothing a caller can observe changes, because an entry that far before
// the epoch has expired at every clock reading either way.
//
// What the invariant buys is that the two views this package distinguishes
// coincide at that instant for every entry a store can hold, so a load's
// enumeration is complete and the count it takes is exact.
func TestNoEntryCarriesTheInstantThePhysicalViewAsksAt(t *testing.T) {
	ctx := context.Background()

	s := storeOf(t, NewBalanced(Config{
		Shards:     1,
		MaxEntries: 8,
		Clock:      clock.NewFake(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)),
		Expiration: ExpirationConfig{ClockResolution: -1, SweepInterval: time.Hour},
	}))

	if err := s.LoadImage(ctx, bytes.NewReader(imageOfOneEntry(t, "alpha", "first", physicalNow))); err != nil {
		t.Fatal(err)
	}

	// The physical view, which is the one thing an entry carrying that instant
	// is invisible to.
	held := map[string]int64{}
	s.table.Range(physicalNow, func(key string, r engine.Record) bool {
		held[key] = r.Exp
		return true
	})
	if len(held) != 1 {
		t.Fatalf("a walk at the instant the physical view asks at found %v, and the load put one entry in", held)
	}
	switch got := held["alpha"]; got {
	case physicalNow:
		t.Errorf("the entry carries the instant the physical view asks at, so nothing that walks the table can see the slot it holds")
	default:
		if got != physicalNow+1 {
			t.Errorf("the entry carries the deadline %d, and the smallest one a store can hold is %d", got, physicalNow+1)
		}
	}

	// Invisible to a caller either way, which is what makes raising it by a
	// nanosecond a change to nothing anybody can observe.
	switch _, ok, err := s.Get(ctx, "alpha"); {
	case err != nil:
		t.Fatal(err)
	default:
		if ok {
			t.Error("an entry whose deadline is before the epoch by the width of the range is visible")
		}
	}

	// And the slot is reclaimable, which is the whole of what the invariant is
	// for: a second load replaces the store's contents, and an entry no
	// enumeration can see survives every load there will ever be.
	if err := s.LoadImage(ctx, bytes.NewReader(imageOfOneEntry(t, "beta", "second", 0))); err != nil {
		t.Fatal(err)
	}
	if n := s.Stats().Entries; n != 1 {
		t.Errorf("after a load carrying one entry the store holds %d, so the entry the first load left is still there", n)
	}
}

// The property: what a store says about the time left on a deadline is the
// truth however far apart the deadline and the clock are.
//
// The furthest apart they can be is the whole width of the range, and the
// subtraction that measures the distance wrapped there: an entry an image had
// named the last representable instant for, in a store whose clock is set
// before the epoch, was reported as scheduled with a negative time remaining,
// which says the deadline has passed about an entry the same call had just
// found. A caller deciding whether to rewrite the key reads that as a key it
// has already lost.
//
// The image is what makes the pair reachable. A written deadline is the clock
// reading plus a duration no longer than the range, so the distance from the
// clock to it fits by construction; the deadlines in an image are the ones it
// was saved with, and a store may load one saved by a store whose clock was
// nowhere near its own.
func TestTheTimeLeftOnADeadlineAtTheEndOfTheRange(t *testing.T) {
	ctx := context.Background()

	s := storeOf(t, NewBalanced(Config{
		Shards:     1,
		Clock:      clock.NewFake(time.Date(1900, time.January, 1, 0, 0, 0, 0, time.UTC)),
		Expiration: ExpirationConfig{ClockResolution: -1, SweepInterval: time.Hour},
	}))

	if err := s.LoadImage(ctx, bytes.NewReader(imageOfOneEntry(t, "alpha", "first", math.MaxInt64))); err != nil {
		t.Fatal(err)
	}

	switch _, ok, err := s.Get(ctx, "alpha"); {
	case err != nil:
		t.Fatal(err)
	default:
		if !ok {
			t.Fatal("the entry is invisible, and its deadline is the furthest one there is")
		}
	}

	info, err := s.Expiration(ctx, "alpha")
	if err != nil {
		t.Fatal(err)
	}
	if info.State != iqkvs.ExpirationScheduled {
		t.Fatalf("the entry reports its expiry as %v, and it has a deadline", info.State)
	}
	if info.ExpiresAt.UnixNano() != math.MaxInt64 {
		t.Errorf("the entry expires at %d rather than at the %d the image named", info.ExpiresAt.UnixNano(), int64(math.MaxInt64))
	}
	if info.Remaining <= 0 {
		t.Errorf("the entry has %s left of a deadline that is still to come, so the store reports it as gone while it is holding it", info.Remaining)
	}
}
