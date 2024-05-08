package memory_test

import (
	"context"
	"encoding/binary"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sequtil"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
)

// The defect these tests were written for, and what it did.
//
// Events used to be published after the table had released the key, so nothing
// ordered a publication against the change it described. Two consequences came
// out of the tree as it stood, with no injected schedule, on one shard and with
// eight goroutines writing four hundred times each. Put events for one key
// arrived carrying a lower revision than the event before them, so a subscriber
// tracking the value ended up holding a value the store had already replaced.
// A four entry cache under the same load delivered eviction events for keys
// whose put event had not arrived, so a subscriber tracking the key set was
// told to remove keys it had never been given.
//
// How many of either a run produces is a property of the machine and of what
// else is on it, so no count of them is written down anywhere here. The load
// that produces them is, because that is what a reader needs to take it again.
//
// The tests below run on the default shard count rather than on the one shard
// that reproduced it, because the configuration a test runs on should be the
// configuration callers get. Sixty-four shards spread the race, so the load
// carries the weight instead; each test says what it saw when the fix was
// reverted under it.
//
// Both halves are now published from inside the section the table applies the
// change in, which is the only place the order still exists; see
// engine.ChangeHook.

// watchers is how many events one of these tests may buffer.
//
// Large enough that nothing here can lag, because a lagged subscriber has a
// hole in its stream and a hole would let a reordering through unnoticed.
// Every test below also fails outright on an [iqkvs.EventLagged], so a run that
// outgrows this says so rather than quietly proving less.
const watchBuffer = 1 << 20

// revisionOf returns the revision half of a version token this package issued.
//
// The token is sixteen bytes, the store's instance and then the key's revision,
// both big-endian; see store.version. A test has to reach into it because the
// revision is the only record of the order the table applied a key's changes
// in, and reproducing that order any other way would mean the test deciding it
// rather than observing it. Every test that uses this also checks the last
// revision it saw against what GetVersioned reports, so a change to the token's
// shape fails on that rather than silently making the ordering check vacuous.
func revisionOf(t *testing.T, v iqkvs.Version) uint64 {
	t.Helper()
	if len(v.Token) != 16 {
		t.Fatalf("a put event carried a %d byte version token, not 16", len(v.Token))
	}
	return binary.BigEndian.Uint64(v.Token[8:])
}

// collector reads a subscription and records what the ordering properties need.
type collector struct {
	mu sync.Mutex
	// lastRev is the highest revision seen for each key, which is what a
	// backwards step is measured against.
	lastRev map[string]uint64
	// announced is the keys a put event has already been delivered for.
	announced map[string]bool
	// backwards counts put events carrying a revision below the one before them
	// for the same key.
	backwards int
	// earlyRemovals counts removals of keys no put event had announced and
	// which the store did not already hold when the subscription began.
	earlyRemovals int
	// held is the keys the store already held when the subscription began. A
	// removal of one of those is not an early removal but the subscription
	// boundary working as documented: a subscription describes the store from
	// the moment it exists, so those keys were never going to be announced.
	// Nil for a test whose store was empty when it subscribed, which is every
	// test here but the one about the boundary itself.
	held map[string]bool
	// boundaryRemovals counts removals of keys in held, so that a test about
	// the boundary can fail if its run never reached it.
	boundaryRemovals int
	// removals counts removals of keys the subscriber had been told about,
	// which is the case earlyRemovals is the negation of. A run with none of
	// these has not tested the removal half of anything.
	removals int
	// lagged reports that the ring overflowed, which would put a hole in every
	// count above.
	lagged bool
	puts   int
}

func newCollector() *collector {
	return &collector{lastRev: map[string]uint64{}, announced: map[string]bool{}}
}

func (c *collector) run(t *testing.T, seq iqkvs.PairVisitor[iqkvs.Event, error]) {
	t.Helper()
	// Invoke the callback in the collector goroutine, as the later native
	// iterator loop does. A pull bridge would add a handoff for every event.
	seq(func(e iqkvs.Event, err error) bool {
		if err != nil {
			return false
		}
		c.mu.Lock()
		switch e.Type {
		case iqkvs.EventLagged:
			c.lagged = true
		case iqkvs.EventPut:
			c.puts++
			c.announced[e.Key] = true
			rev := revisionOf(t, e.Version)
			if last, seen := c.lastRev[e.Key]; seen && rev < last {
				c.backwards++
			} else {
				c.lastRev[e.Key] = rev
			}
		case iqkvs.EventDelete, iqkvs.EventEvict, iqkvs.EventExpire:
			switch {
			case c.announced[e.Key]:
				c.removals++
			case c.held[e.Key]:
				c.boundaryRemovals++
			default:
				c.earlyRemovals++
			}
		case iqkvs.EventReset, iqkvs.EventResyncRequired:
		}
		c.mu.Unlock()
		return true
	})
}

type watchableStore interface {
	iqkvs.Store
	iqkvs.Watcher
	StoreString(key, value string) error
}

// watched is a store, a subscription to it and the collector reading that
// subscription.
type watched struct {
	store  watchableStore
	c      *collector
	cancel context.CancelFunc
	wg     *sync.WaitGroup
}

// subscribe starts a collector and does not return until the subscription is
// actually in place.
//
// The marker loop is not politeness. A subscription exists when the hub has
// been told about it, not when the goroutine that asked for it was created, so
// a test that started writing straight away would be measuring a stream that
// began somewhere in the middle of its own load, and the keys it missed would
// look exactly like the defect being tested for.
func subscribe(t *testing.T, s watchableStore) *watched {
	t.Helper()
	ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
	w := &watched{store: s, c: newCollector(), cancel: cancel, wg: &sync.WaitGroup{}}
	taskGroup := w.wg
	taskGroup.Add(1)
	go func() {
		defer taskGroup.Done()
		w.c.run(t, s.Watch(ctx, iqkvs.WatchOptions{Buffer: watchBuffer}))
	}()

	w.mark(t, "probe")
	return w
}

// mark writes one key and does not return until the collector has seen it.
//
// It is what makes the start of a run a known point. A subscription exists once
// the hub has been told about it, and a test that started writing before this
// returned would be reading a stream that began somewhere inside its own load.
//
// It is not what makes the end of a run complete, and it used to be described
// as though it were: the claim was that a subscriber's queue is drained in the
// order it was appended to, so an event that came out after this key had come
// out could not have been offered before it. That was true of one queue and is
// not true of sixty-four; a subscriber now holds one queue per stripe of the
// key space and drains them in stripe order, which is not offer order. What
// makes the end complete is [watched.stop] and the shape of the iterator: the
// sequence only looks at its context once a pass over every queue has found
// nothing, so cancelling it after the writers have stopped yields everything
// still queued before it returns.
func (w *watched) mark(t *testing.T, key string) {
	t.Helper()
	for {
		if err := w.store.StoreString(key, "m"); err != nil {
			t.Fatal(err)
		}
		w.c.mu.Lock()
		seen := w.c.announced[key]
		w.c.mu.Unlock()
		if seen {
			return
		}
	}
}

// stop settles the stream and ends the subscription.
func (w *watched) stop(t *testing.T) {
	t.Helper()
	w.mark(t, "settle")
	w.cancel()
	w.wg.Wait()
}

// check reports what the collector saw and fails on anything the ordering
// promise rules out.
func (c *collector) check(t *testing.T) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.lagged {
		t.Fatalf("the subscription lagged, so this run proves nothing: raise watchBuffer above %d", watchBuffer)
	}
	if c.backwards > 0 {
		t.Errorf("%d of %d put events carried a lower revision than the event before them for the same key: "+
			"a subscriber rebuilding state from this stream ends up holding a value the store has replaced",
			c.backwards, c.puts)
	}
	if c.earlyRemovals > 0 {
		t.Errorf("%d removal events named a key no put event had announced: "+
			"a subscriber rebuilding state from this stream is told to remove something it was never given",
			c.earlyRemovals)
	}
}

// The property: every event about one key reaches a subscriber in the order the
// table applied the changes. A subscriber that cannot rely on that cannot
// rebuild the store's state from the stream, which is what watching is for.
//
// It is asked of every registered engine rather than of the default alone,
// because the publication happens inside each table's own critical section and
// a table that took the hook and forgot to call it would be a store whose event
// order depended on a configuration field. That is the failure this sweep
// exists to catch, and it catches it on the day the engine is registered.
//
// The shard count is the default. One key lands in one shard whatever the
// count, so pinning it to one would neither strengthen nor weaken this, and the
// configuration a test runs on should be the configuration callers get.
func TestOneKeysChangesReachASubscriberInTheOrderTheyWereApplied(t *testing.T) {
	t.Parallel()
	for _, kind := range memory.EngineKinds() {
		t.Run(kind.String(), func(t *testing.T) {
			t.Parallel()
			const (
				writers = 8
				each    = 200
			)

			s := memory.NewBalanced(configFor(kind, kvtest.NewClock()))
			defer func() {
				if err := s.Close(); err != nil {
					t.Error(err)
				}
			}()

			w := subscribe(t, s)

			var wg sync.WaitGroup
			for range writers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := range each {
						if err := s.StoreString("k", strconv.Itoa(i)); err != nil {
							t.Error(err)
						}
					}
				}()
			}
			// Every writer publishes before its write returns, so once they
			// have all joined there is nothing still to arrive.
			wg.Wait()
			w.stop(t)

			w.c.check(t)

			// Anchors the revision the events carried to the one the store
			// reports, so that a change to the version token's shape fails here
			// rather than making the ordering check above vacuous.
			vv, ok, err := s.GetVersioned(testutil.CleanupContext(t), "k")
			if err != nil || !ok {
				t.Fatalf("the key written %d times is not there: %v", writers*each, err)
			}
			w.c.mu.Lock()
			defer w.c.mu.Unlock()
			if got, want := w.c.lastRev["k"], revisionOf(t, vv.Version); got != want {
				t.Errorf("the last put event carried revision %d and the store reports %d", got, want)
			}
		})
	}
}

// The property: a subscriber is never told that a key was evicted before it is
// told the key was written. A subscriber tracking a cache's key set applies the
// eviction to a key it does not hold, then applies the write, and from then on
// believes the cache holds a key it does not.
//
// This is the half the eviction callback made visible. The eviction was
// published from inside the shard's write lock and the write from outside it,
// so an eviction could overtake the write of the very entry it displaced.
//
// The shard count is the default and the bound is expressed per shard, because
// a bounded table shares its bound out across its shards: a flat bound of four
// on the default shard count would leave most shards with nothing to hold and
// the store refusing writes rather than evicting them. Two per shard keeps
// every shard at its bound and evicting on nearly every write, which is what
// makes the window this test is looking for a wide one. Reverting the fix and
// running this again gives removals of keys that had never been announced, in
// every run, out of the same eight thousand writes.
//
// The load is what it is because the defect is a race and the default shard
// count spreads it: sixteen writers over sixty-four shards collide on one shard
// far less often than the eight writers over one shard that first reproduced
// it. Pinning the shard count to one would make the failure louder and the
// configuration a fiction, so the load carries the weight instead.
func TestACacheNeverAnnouncesAnEvictionBeforeTheWrite(t *testing.T) {
	t.Parallel()
	const (
		writers   = 16
		each      = 500
		perShard  = 2
		shardsUse = 64
	)

	s := memory.NewBalancedCache(memory.Config{
		MaxEntries: perShard * shardsUse,
		Eviction:   memory.EvictionPolicies()[0],
	})
	defer func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	}()

	w := subscribe(t, s)

	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := range each {
				if err := s.StoreString("k"+strconv.Itoa(w)+"-"+strconv.Itoa(i), "v"); err != nil {
					t.Error(err)
				}
			}
		}(w)
	}
	wg.Wait()
	w.stop(t)

	w.c.check(t)

	// A run that evicted nothing would pass this test without exercising it.
	if st := s.Stats(); st.Evicted == 0 {
		t.Fatalf("nothing was evicted from a %d entry cache written %d times, so the ordering was never tested",
			perShard*shardsUse, writers*each)
	}
}

// The property: an expiry is never announced before the write that created the
// entry, which is the same promise as the eviction and is kept by the same
// thing.
//
// It is a separate test because it is a separate door. An expiry is published
// from the sweeper's callback rather than from a write, so it would still race
// the write of its own key if any table called that callback after releasing
// the section. All fifteen call it while they hold it, and this is what says so
// rather than fifteen readings of fifteen sweep loops.
//
// This one is a net and not a proof, and the difference is worth stating. The
// window it is fishing in is the few nanoseconds between a write releasing its
// shard and publishing, so it needs the sweeper to reclaim that key inside
// them. Reverting the fix and running this eight times caught it six times; it
// never fails on a tree that publishes inside the section, because there is no
// window there at all. What actually holds this property is the in-lock
// publication, and what pins that deterministically is
// TestOneKeysChangesReachASubscriberInTheOrderTheyWereApplied.
//
// The sweep interval is short and the expiry shorter, so that the sweeper is
// running against the writers rather than after them. The clock is the real one
// because the sweeper is a goroutine on a ticker and a manual clock does not
// drive it.
func TestAnExpiryIsNeverAnnouncedBeforeTheWrite(t *testing.T) {
	t.Parallel()
	const (
		writers = 8
		each    = 2000
	)

	s := memory.NewBalanced(memory.Config{
		Expiration: memory.ExpirationConfig{
			SweepInterval:   50 * time.Microsecond,
			SweepBudget:     512,
			ClockResolution: -1,
		},
	})
	defer func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	}()

	w := subscribe(t, s)

	ctx := testutil.CleanupContext(t)
	var wg sync.WaitGroup
	for g := range writers {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := range each {
				key := "e" + strconv.Itoa(g) + "-" + strconv.Itoa(i)
				if err := s.SetTTL(ctx, key, []byte("v"), time.Microsecond); err != nil {
					t.Error(err)
				}
			}
		}(g)
	}
	wg.Wait()

	// The sweeper is a goroutine on a ticker, so the writes are finished long
	// before the reclamation is. Waiting for the counter is what makes this
	// test about the order of the events rather than about how quickly the
	// ticker fired.
	deadline := time.Now().Add(10 * time.Second)
	for s.Stats().Expired < writers*each {
		if time.Now().After(deadline) {
			t.Fatalf("only %d of %d entries had been reclaimed after ten seconds",
				s.Stats().Expired, writers*each)
		}
	}
	w.stop(t)

	w.c.check(t)
}

// The property: a key changed by a batch is ordered against a key changed on
// its own, because they are the same key.
//
// It is here because the batch is the door next to the one the defect was
// reported through. SetMany and DeleteMany reach the table by a different
// method from Set, and a fix that put the publication inside the single-key
// path alone would leave a store whose events were ordered until somebody used
// a batch. Both atomic and non-atomic batches run, because a table applies them
// by different code.
func TestBatchedAndSingleWritesOfOneKeyAreOrderedTogether(t *testing.T) {
	t.Parallel()
	for _, kind := range memory.EngineKinds() {
		t.Run(kind.String(), func(t *testing.T) {
			t.Parallel()
			const rounds = 200

			s := memory.NewBalanced(configFor(kind, kvtest.NewClock()))
			defer func() {
				if err := s.Close(); err != nil {
					t.Error(err)
				}
			}()

			w := subscribe(t, s)

			ctx := testutil.CleanupContext(t)
			var wg sync.WaitGroup
			wg.Add(3)
			go func() {
				defer wg.Done()
				for i := range rounds {
					if err := s.StoreString("k", strconv.Itoa(i)); err != nil {
						t.Error(err)
					}
				}
			}()
			go func() {
				defer wg.Done()
				for i := range rounds {
					items := []iqkvs.SetItem{
						{Key: "k", Value: []byte(strconv.Itoa(i))},
						{Key: "other", Value: []byte("v")},
					}
					if err := s.SetMany(ctx, items); err != nil {
						t.Error(err)
					}
				}
			}()
			go func() {
				defer wg.Done()
				for i := range rounds {
					items := []iqkvs.SetItem{
						{Key: "k", Value: []byte(strconv.Itoa(i))},
						{Key: "third", Value: []byte("v")},
					}
					if err := s.AtomicSetMany(ctx, items); err != nil {
						t.Error(err)
					}
				}
			}()
			wg.Wait()
			w.stop(t)

			w.c.check(t)
		})
	}
}

// The property: a reset reaches a subscriber that has fallen behind ahead of
// everything that was waiting for it, and those events are not delivered after
// it.
//
// It is a property of the striping rather than of the store. A subscriber holds
// one queue per stripe of the key space, so that writers of different keys do
// not queue behind each other, and queues in different stripes have no order
// between them. A reset appended to one of them like any other event could
// therefore be drained ahead of events offered before it, and a subscriber that
// had re-read the store on the strength of that reset would then apply an older
// value over what it had just read. With the single ring the striping replaced
// that could not happen, and a fix for contention that quietly gave it up would
// be a worse defect than the contention.
//
// Nothing is drained until the store has been cleared, because a subscriber
// that is keeping up has no backlog for a reset to get ahead of. Watch
// registers the subscriber when it is called rather than when the sequence is
// ranged over, which is what makes that possible.
func TestAResetOvertakesWhatASlowSubscriberHasNotRead(t *testing.T) {
	t.Parallel()
	const queued = 512

	s := memory.NewBalanced(memory.Config{})
	defer func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	}()

	ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
	seq := s.Watch(ctx, iqkvs.WatchOptions{Buffer: watchBuffer})

	// Spread over many keys on purpose: one key is one stripe, and a backlog
	// in one stripe would leave the ordering to chance rather than testing it.
	for i := range queued {
		if err := s.StoreString("q"+strconv.Itoa(i), "v"); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Clear(ctx); err != nil {
		t.Fatal(err)
	}
	cancel()

	var puts, resets, putsAfterReset int

	advance, finish := sequtil.Pull2(seq)
	defer finish()
	for {
		e, err, available := advance()
		if !available {
			break
		}

		if err != nil {
			break
		}
		switch e.Type {
		case iqkvs.EventPut:
			puts++
			if resets > 0 {
				putsAfterReset++
			}
		case iqkvs.EventReset:
			resets++
		case iqkvs.EventDelete, iqkvs.EventExpire, iqkvs.EventEvict,
			iqkvs.EventLagged, iqkvs.EventResyncRequired:
		}

	}
	finish()

	if resets != 1 {
		t.Fatalf("the subscriber was given %d resets for one Clear, so this run tested nothing", resets)
	}
	if puts > 0 {
		t.Errorf("%d of the %d writes queued before the store was cleared were still delivered, "+
			"%d of them after the reset: a reset voids what is behind it, and a subscriber that "+
			"re-read the store on it would apply those over what it read",
			puts, queued, putsAfterReset)
	}
}

// The property: a subscriber gets the ring it asked for.
//
// [iqkvs.WatchOptions] describes Buffer as the number of events held for this
// subscriber before the oldest are dropped, and it was not: the option sized
// the first allocation and the drop was decided against the store's own
// default, so a subscriber asking for four times the default was cut back to
// the default without being told so. Before the fix, a subscription published
// one event short of the ring it had asked for lost most of them and heard only
// that it had lagged.
//
// It matters more now that the stream is ordered. A subscriber rebuilding state
// has to resynchronise from scratch when it lags, so the depth it chooses is
// how it buys the right not to, and an option that quietly does nothing is the
// worst way to find that out.
//
// Nothing is drained until the writes are finished, because a ring that is
// being emptied never fills. Watch registers the subscriber when it is called
// rather than when the sequence is ranged over, which is what makes that
// possible.
func TestASubscriberGetsTheBufferItAskedFor(t *testing.T) {
	t.Parallel()
	const want = iqkvs.DefaultWatchBuffer * 4

	s := memory.NewBalanced(memory.Config{})
	defer func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	}()

	ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
	seq := s.Watch(ctx, iqkvs.WatchOptions{Buffer: want})

	for range want - 1 {
		if err := s.StoreString("k", "v"); err != nil {
			t.Fatal(err)
		}
	}
	cancel()

	var received, dropped int

	advance2, finish2 := sequtil.Pull2(seq)
	defer finish2()
	for {
		e, err, available2 := advance2()
		if !available2 {
			break
		}

		if err != nil {
			break
		}
		if e.Type == iqkvs.EventLagged {
			dropped += int(e.Dropped)
		}
		received++

	}
	finish2()

	if dropped > 0 {
		t.Errorf("a subscription that asked to hold %d events dropped %d of the %d published, "+
			"and kept %d: the store used its own default instead of the option",
			want, dropped, want-1, received)
	}
}

// The property: the depth a subscriber asks for is the depth it gets in total,
// not the depth it gets in each of its queues.
//
// A subscriber holds one queue per stripe of the key space so that writers of
// different keys do not queue behind each other. The depth stays a property of
// the subscriber: a queue asked to take an event when the subscriber is already
// holding as many as it asked for drops its own oldest rather than growing.
// Giving each queue the whole depth instead would be a simpler implementation
// of the same striping, and it would quietly turn a subscriber that asked to
// hold a thousand events into one that can hold sixty-four thousand, which is
// the unbounded buffer [iqkvs.WatchOptions] says a bounded one exists to avoid.
//
// TestASubscriberGetsTheBufferItAskedFor is the other half of this and cannot
// be merged with it: that one writes a single key, so it fails if the depth is
// divided between the queues in advance, and this one writes a key per event,
// so it fails if the depth is handed to each of them.
func TestASubscribersDepthIsSharedAcrossItsQueues(t *testing.T) {
	t.Parallel()
	const (
		depth = iqkvs.DefaultWatchBuffer
		sent  = depth * 4
	)

	s := memory.NewBalanced(memory.Config{})
	defer func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	}()

	ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
	seq := s.Watch(ctx, iqkvs.WatchOptions{Buffer: depth})

	// A key per event, so that the events are spread over every queue. Nothing
	// is drained until they are all published, because a queue that is being
	// emptied never reaches its bound.
	for i := range sent {
		if err := s.StoreString("k"+strconv.Itoa(i), "v"); err != nil {
			t.Fatal(err)
		}
	}
	cancel()

	var received, dropped int

	advance3, finish3 := sequtil.Pull2(seq)
	defer finish3()
	for {
		e, err, available3 := advance3()
		if !available3 {
			break
		}

		if err != nil {
			break
		}
		if e.Type == iqkvs.EventLagged {
			dropped += int(e.Dropped)
			continue
		}
		received++

	}
	finish3(

	// Twice the depth rather than the depth exactly. A queue with nothing in
	// it has no oldest event to displace and takes the event instead, so the
	// total can sit a little above what was asked for, by at most one event
	// per queue. Twice is well inside that and far below the four times a
	// per queue depth would allow.
	)

	if received > 2*depth {
		t.Errorf("a subscriber that asked to hold %d events was holding %d of the %d published: "+
			"the depth is the subscriber's and not each queue's",
			depth, received, sent)
	}
	if received+dropped != sent {
		t.Errorf("%d events received and %d reported dropped, of %d published: every event a "+
			"subscriber does not get has to be counted in the loss it is told about",
			received, dropped, sent)
	}
}
