package memory_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sequtil"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/memory/internal/testhook"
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

// The property: a subscriber that arrives after a store has been written to is
// ordered per key like any other, and the only removals it is handed for keys
// it was never told about are removals of keys the store already held when it
// subscribed.
//
// The subscription boundary is the one gap the ordering promise does not close,
// and this pins what it is: keys the store already held are not announced, so a
// removal of one of those can be the first thing a subscriber hears about it.
// That is what subscribing to changes means rather than a defect. A removal of
// a key the store took after the subscription began is the defect, and the two
// are one line apart in the collector, which is why they are tested together.
//
// What this test was before, and why it was worth rewriting rather than
// deleting. It was described as pinning exactly this, and it performed no
// delete, set no TTL and configured no bound, so no removal event of any kind
// was produced and the removal half asserted nothing at all. Every key it wrote
// also had exactly one writer, so the backwards counter could not move either.
// It passed five times out of five on a tree with the publication moved back
// outside the critical section, while the four other ordering tests failed.
//
// What makes this one fail on that tree is the contended writers: thirty-odd of
// six thousand put events arrive with a lower revision than the one before
// them, five runs out of five. The two removal loads are here for the doors
// they open rather than because they reproduce anything. The deletion of the
// preloaded keys crosses the subscription boundary, which nothing else here
// does, and the handover pair puts the ordinary Delete path under the same
// assertion the eviction and expiry paths are under, which matters because
// those are three different callers of the publication.
//
// A delete cannot be made to overtake the write that created the entry, and it
// is worth writing down why rather than leaving a weak assertion looking
// strong. The window a removal has to win is between the table releasing the
// key and the front end publishing, and on the reverted tree the front end
// closes that window itself in the same call, so the whole of the deleting
// goroutine's update and publication has to fit inside it. Probed on the
// reverted tree with two hundred thousand racing write and delete pairs on
// fresh keys: the probe produced removals of entries that really existed in
// quantity, and not one of them arrived before its put. The removal half of the ordering promise is
// caught by TestACacheNeverAnnouncesAnEvictionBeforeTheWrite, where the
// eviction is published from inside the table's section while the write is
// published outside it, so the removal wins reliably rather than rarely, and
// by TestAnExpiryIsNeverAnnouncedBeforeTheWrite on the sweeper's path.
func TestALateSubscriptionIsOrderedAndOnlyRemovesKeysItWasGiven(t *testing.T) {
	t.Parallel()
	const (
		preloaded = 256
		writers   = 8
		hot       = 16
		each      = 250
		churn     = 4000
	)

	s := memory.NewBalanced(memory.Config{})
	defer func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	}()

	// Written before anything subscribes, so that these are the keys the
	// subscription can never have been told about.
	held := make(map[string]bool, preloaded)
	for i := range preloaded {
		key := "held" + strconv.Itoa(i)
		held[key] = true
		if err := s.StoreString(key, "v"); err != nil {
			t.Fatal(err)
		}
	}

	w := subscribe(t, s)
	w.c.mu.Lock()
	w.c.held = held
	w.c.mu.Unlock()

	ctx := testutil.CleanupContext(t)
	var wg sync.WaitGroup

	// Contended writers of a few keys. This is what can move the backwards
	// counter: one key written by eight goroutines has an order only the
	// table knows, and a publication outside the table's section loses it.
	for g := range writers {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := range each {
				key := "hot" + strconv.Itoa(i%hot)
				if err := s.StoreString(key, strconv.Itoa(g*each+i)); err != nil {
					t.Error(err)
				}
			}
		}(g)
	}

	// A fresh key written and then removed, by two goroutines, with the write
	// handed over rather than raced. The handover is what makes the assertion
	// sharp: the write of that key has returned before the delete of it is
	// asked for, so the table applied them in that order and there is no
	// reading of the run in which the removal came first. A removal that
	// reaches the subscriber before the put is therefore a publication that
	// lost the order, and nothing else.
	//
	// A fresh key each round rather than a fixed set, because a key that has
	// been announced once stays announced and the race is only observable on
	// a key's first event. Deleted by the other goroutine rather than the one
	// that wrote it, so that the two publications are made by different
	// goroutines, which is the case that reorders.
	handover := make(chan int, 64)
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(handover)
		for i := range churn {
			if err := s.StoreString("churn"+strconv.Itoa(i), "v"); err != nil {
				t.Error(err)
				return
			}
			handover <- i
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range handover {
			if err := s.Delete(ctx, "churn"+strconv.Itoa(i)); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	wg.Add(1)
	go

	// The boundary itself: removals of keys the subscriber was never told
	// about, which it must tolerate.
	func() {
		defer wg.Done()
		for i := range preloaded {
			if err := s.Delete(ctx, "held"+strconv.Itoa(i)); err != nil {
				t.Error(err)
			}
		}
	}()

	wg.Wait()
	w.stop(t)

	w.c.mu.Lock()
	defer w.c.mu.Unlock()

	if w.c.lagged {
		t.Fatalf("the subscription lagged, so this run proves nothing: raise watchBuffer above %d", watchBuffer)
	}
	if w.c.backwards > 0 {
		t.Errorf("%d of %d put events carried a lower revision than the event before them for the same key: "+
			"a late subscription orders each key it sees like any other",
			w.c.backwards, w.c.puts)
	}
	if w.c.earlyRemovals > 0 {
		t.Errorf("%d removal events named a key the store took after this subscription began and no put "+
			"event had announced: a subscriber is only ever unsurprised by a removal of a key that was "+
			"already there when it arrived",
			w.c.earlyRemovals)
	}

	// The loads have to have happened. Without these, a run whose handover
	// deadlocked into doing nothing, or whose writers never collided, reports
	// success for a property it never reached.
	if w.c.removals < churn {
		t.Errorf("%d of %d handed-over keys were removed while the subscriber watched, so the ordinary "+
			"delete path was not put under the removal assertion",
			w.c.removals, churn)
	}
	if w.c.boundaryRemovals == 0 {
		t.Errorf("none of the %d preloaded keys was removed while the subscriber watched, so the "+
			"subscription boundary was never crossed", preloaded)
	}
	if !w.c.announced["hot0"] {
		t.Error("the contended keys written entirely after the subscription were never announced")
	}
}

// firingClock runs a function every time it is asked for the time.
//
// It is a scheduling point rather than a clock, and it is the only way to
// observe a window a few instructions long from outside the package. The store
// reads the time once per published event and once for the reset a load
// announces, so a function run from inside Now lands exactly where the caller
// was when it asked, which is the moment being tested.
//
// It never runs the function re-entrantly. Whatever the function does will
// itself ask for the time on the same goroutine, and firing again there would
// recurse without end.
type firingClock struct {
	mu    sync.Mutex
	armed bool
	busy  bool
	fired []bool
	fire  func() bool
}

// Now returns the time and, while armed, runs the function first.
func (c *firingClock) Now() time.Time {
	c.mu.Lock()
	run := c.armed && !c.busy
	if run {
		c.busy = true
	}
	fire := c.fire
	c.mu.Unlock()

	if run {
		ok := fire()
		c.mu.Lock()
		c.busy = false
		c.fired = append(c.fired, ok)
		c.mu.Unlock()
	}
	return time.Now()
}

// The property: a load publishes its reset after it has stopped silencing per
// key events, and not from inside the silence.
//
// The silence is store wide, and the justification for that is that an ordinary
// write racing a load is a write the reset tells the subscriber to go and
// re-read. That justification is only sound while the reset is the last thing
// to happen: a write silenced after the reset had been published would be a
// write no reset covers, so a subscriber that resynchronised on that reset
// would hold a stale value for that key until something wrote it again.
//
// The defect was in the defer order. The silence was taken with a defer and the
// reset was published before the function returned, so every write that landed
// between the two was dropped and nothing announced it. Writes do land in the
// silenced region in quantity: a twenty thousand entry load against one
// goroutine writing a single key swallowed between seven and thirteen thousand
// of its writes over three runs. The tail after the reset was too short to hit
// by racing, so it was shown by widening it: with fifty milliseconds inserted
// between the publication and the release, two hundred thousand writes landed
// in it and one reached the subscriber.
//
// Nothing is widened here. The store reads its clock to stamp the reset, so a
// write performed from inside that read is a write at exactly that instant, and
// whether it was published or silenced is the property. Stats rather than the
// stream because the answer has to be read at that instant: an event is counted
// as delivered when it is offered, while the stream is drained later and, since
// a reset discards what is queued behind it, would not carry this write at all.
func TestALoadPublishesItsResetAfterTheSilenceHasLifted(t *testing.T) {
	t.Parallel()

	source := memory.NewBalanced(memory.Config{})
	defer func() {
		if err := source.Close(); err != nil {
			t.Error(err)
		}
	}()
	for i := range 64 {
		if err := source.StoreString("img"+strconv.Itoa(i), "v"); err != nil {
			t.Fatal(err)
		}
	}
	var image bytes.Buffer
	if err := source.SaveImage(testutil.CleanupContext(t), &image); err != nil {
		t.Fatal(err)
	}

	clock := &firingClock{}
	// A negative resolution selects the precise clock, so the store asks this
	// one for the time rather than a cached copy of it. With the coarse clock a
	// background goroutine does the asking and nothing would be fired from the
	// place being tested.
	s := memory.NewBalanced(memory.Config{
		Clock:      clock,
		Expiration: memory.ExpirationConfig{ClockResolution: -1},
	})
	defer func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	}()

	ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
	defer cancel()
	drained := make(chan struct{})
	go func() {
		defer close(drained)

		advance, finish := sequtil.Pull2(s.Watch(ctx, iqkvs.WatchOptions{Buffer: watchBuffer}))
		defer finish()
		for {
			_, nextValue, available := advance()
			if !available {
				break
			}
			err := nextValue
			{
				if err != nil {
					return
				}
			}
		}
		finish()

	}()
	for s.Stats().Watchers == 0 {
		if err := s.StoreString("probe", "p"); err != nil {
			t.Fatal(err)
		}
	}

	// One ordinary write, and whether the store published it. Written on this
	// goroutine because a write takes no lock the load is holding, and because
	// the answer is only meaningful at this instant.
	var round int
	clock.fire = func() bool {
		round++
		before := s.Stats().EventsDelivered
		if err := s.StoreString("during"+strconv.Itoa(round), "v"); err != nil {
			t.Error(err)
			return false
		}
		return s.Stats().EventsDelivered > before
	}

	clock.mu.Lock()
	clock.armed = true
	clock.mu.Unlock()
	err := s.LoadImage(testutil.CleanupContext(t), bytes.NewReader(image.Bytes()))
	clock.mu.Lock()
	clock.armed = false
	fired := slices.Clone(clock.fired)
	clock.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}

	if len(fired) == 0 {
		// The store asks for the time once to stamp the reset. A run that
		// never fired is a run in which this test observed nothing, whatever
		// the rest of it says.
		t.Fatal("the store never read the clock during the load, so nothing was written at the " +
			"moment the reset was stamped and this run tested nothing")
	}
	// The last read of the clock during a load is the one that stamps the
	// reset, because the swap itself passes a zero time and the silenced
	// publications return before they reach the clock. A write at that instant
	// is published if and only if the silence has already lifted.
	if !fired[len(fired)-1] {
		t.Error("a write made at the instant the reset was stamped was silenced, so it is a write " +
			"the reset does not cover: a subscriber resynchronising on that reset holds a stale " +
			"value for that key until something writes it again")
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
	finish2()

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
		}
		received++

	}
	finish3()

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

	advance4, finish4 := sequtil.Pull2(seq)
	defer finish4()
	for {
		e, err, available4 := advance4()
		if !available4 {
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
	finish4(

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

// The write path is what a subscriber must not cost, so the price of the
// publication moving inside the critical section is measured where it is paid:
// on a store nobody is watching.
//
// What it should show against the same benchmark on the tree before the change
// is no difference. The publication test on an unwatched store is one relaxed
// atomic load, and it replaces the one the front end used to do outside the
// lock rather than adding to it, so nothing is allocated and nothing is built
// that was not built before. No number is written down here: this is run on a
// shared machine whose noise is wider than any difference it could show, and
// what would rank it is a suite on a machine nobody else is using, which does
// not exist yet.
func BenchmarkSetWithNobodyWatching(b *testing.B) {
	s := memory.NewBalanced(memory.Config{})
	defer func() {
		if err := s.Close(); err != nil {
			b.Error(err)
		}
	}()

	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			if err := s.StoreString("k"+strconv.Itoa(i%1024), "v"); err != nil {
				b.Error(err)
			}
			i++
		}
	})
}

// The counterpart, so that what a subscriber does cost is on the record next to
// what it does not.
//
// A write on a watched store builds its event and appends it to one of each
// subscriber's queues while it still holds the shard, so the ordering costs a
// hash of the key, an uncontended mutex and the copy of an event into a ring,
// all inside the section. It used to cost one mutex shared by every writer in
// the store, taken from inside a shard lock other operations were waiting on,
// and the comment here claimed that was every writer in a shard queueing behind
// one subscriber rather than every writer in the store. The measurement said
// otherwise, and [subscriber] now records what it said.
//
// What is left is not the ordering but the publication: building an event per
// write and putting it in a queue is work an unwatched store does not do, and
// it is work any publication site pays wherever it sits. The shape of that is
// in [watchHub] and no figure for it is anywhere in this package: a comparison
// of this publication site against one outside the table's section cannot be
// taken at all, because this tree cannot be built the other way, and a
// comparison of this benchmark against the one above is a number this shared
// machine's noise is wider than. This pair is the two arms such a measurement
// needs, and the suite that would run them on a machine nobody else is using
// has still to be written; it belongs with the iteration and watch rules, the decision for
// watching.
func BenchmarkSetWithOneSubscriber(b *testing.B) {
	s := memory.NewBalanced(memory.Config{})
	defer func() {
		if err := s.Close(); err != nil {
			b.Error(err)
		}
	}()

	ctx, cancel := context.WithCancel(testutil.CleanupContext(b))
	defer cancel()
	drained := make(chan struct{})
	go func() {
		defer close(drained)

		advance5, finish5 := sequtil.Pull2(s.Watch(ctx, iqkvs.WatchOptions{Buffer: 1024}))
		defer finish5()
		for {
			_, nextValue2, available5 := advance5()
			if !available5 {
				break
			}
			err := nextValue2
			{
				if err != nil {
					return
				}
			}
		}
		finish5()

	}()
	for {
		if err := s.StoreString("probe", "p"); err != nil {
			b.Fatal(err)
		}
		if s.Stats().Watchers > 0 {
			break
		}
	}

	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			if err := s.StoreString("k"+strconv.Itoa(i%1024), "v"); err != nil {
				b.Error(err)
			}
			i++
		}
	})
	b.StopTimer()
	cancel()
	<-drained
}

// The lost update these next tests pin, and what it did.
//
// A publisher used to store its event in a subscriber's queue, release the
// queue, and only then count the event against the depth the subscriber shares
// between its queues. Two publishers of two keys that hash to one queue could
// therefore both admit into a queue that was already full: the first stored its
// event and was preempted before counting it, and the second read a count one
// short of the limit and admitted as well. The array is never grown past the
// subscriber's depth, so the second event landed on top of the oldest and left
// the queue claiming one more event than it holds.
//
// Reproduced on the tree as it stood, at the default configuration, with one
// subscriber two events deep and eight goroutines each writing its own key.
// Trials of a quarter of a second delivered, more often than not, at least one
// put event for a key nothing had written, which is the queue reading a slot it
// had already emptied, and the real event that slot held was gone with no lag
// reported. Runs of ten seconds of the same load died of an index out of range
// in ringStripe.store, raised from inside the shard lock the writer was still
// holding, because the tail had run past the end of the array and the single
// subtraction that wraps it could not bring it back.
//
// The race detector is clean on all of it. Nothing here is a data race: every
// write to the queue is under the queue's own mutex, and the count is an
// atomic. What was wrong is the order, so the tests below either force the
// order with [testhook] or run the load long enough to say what they saw.

// probeWait is how long a probe waits for a goroutine that should be able to
// reach a site.
//
// Generous, because a goroutine that has been released from a barrier and has
// only an uncontended mutex to take does not need a fraction of it unless the
// machine is desperate, and short enough that the probe is seconds rather than
// minutes: it is spent in full only on a candidate that cannot move at all,
// which is one in a shard the anchor is holding. A wait that expires early
// costs the probe a usable pair and not its correctness, because every pair it
// returns is confirmed by the candidate taking the queue the moment the anchor
// lets go of it.
const probeWait = 750 * time.Millisecond

// writeInBackground starts a write and returns a channel closed when it
// returns, so that a test can park the publisher inside it and still know when
// it has finished.
func writeInBackground(t *testing.T, s *memory.Balanced, key, value string) <-chan struct{} {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := s.StoreString(key, value); err != nil {
			t.Errorf("writing %q: %v", key, err)
		}
	}()
	return done
}

// arrivedWithin reports whether n goroutines reached a barrier's site inside d.
//
// [testhook.Barrier.Wait] is not used, because the interesting answer here is
// sometimes that a goroutine cannot arrive: a publisher waiting for a queue
// another publisher holds is exactly what these tests are checking for, and
// Wait would hang the test rather than report it.
func arrivedWithin(b *testhook.Barrier, n int, d time.Duration) bool {
	deadline := time.Now().Add(d)
	for b.Arrived() < n {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(time.Millisecond)
	}
	return true
}

// keysInOneQueue returns two keys whose events this store's hub puts in one
// subscriber queue, in two different shards.
//
// It has to find them rather than compute them. The hub seeds its striping per
// store instance, deliberately, so that a caller cannot drive every key into
// one queue, and a test is a caller. Two different shards matter as much as one
// queue: two keys in one shard are serialised by the shard lock long before
// they reach a subscriber, so a pair like that could never put two publishers
// in one queue at once and a test built on it would prove nothing.
//
// The probe is a live subscriber and two writes. The anchor's publisher is
// parked holding its queue; a candidate that cannot even reach a queue is in
// the anchor's shard and is discarded, one that reaches a queue and takes it is
// in a different queue and is discarded, and one that reaches a queue, cannot
// take it, and takes it the moment the anchor lets go was waiting for the
// anchor's queue and for nothing else.
func keysInOneQueue(t *testing.T, s *memory.Balanced) (string, string) {
	t.Helper()

	// Subscribed here and drained in the goroutine, not subscribed in it. A
	// subscription exists from the moment [iqkvs.Store.Watch] returns rather
	// than from the moment somebody reads it, and a probe that started writing
	// before the goroutine had been scheduled would publish to nobody and wait
	// for a publisher that never came.
	ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
	seq := s.Watch(ctx, iqkvs.WatchOptions{Buffer: watchBuffer})
	drained := make(chan struct{})
	go func() {
		defer close(drained)

		advance6, finish6 := sequtil.Pull2(seq)
		defer finish6()
		for {
			_, nextValue3, available6 := advance6()
			if !available6 {
				break
			}
			err := nextValue3
			{
				if err != nil {
					return
				}
			}
		}
		finish6()

	}()
	defer func() {
		cancel()
		<-drained
	}()

	const anchor = "anchor"
	for i := range 512 {
		candidate := "candidate" + strconv.Itoa(i)
		if sharesAQueue(t, s, anchor, candidate) {
			return anchor, candidate
		}
	}
	t.Fatal("no key among 512 landed in the anchor's queue in another shard, which 64 queues over 64 shards makes " +
		"vanishingly unlikely: the probe is measuring something other than the striping")
	return "", ""
}

// sharesAQueue reports whether candidate's events go to the queue anchor's do.
func sharesAQueue(t *testing.T, s *memory.Balanced, anchor, candidate string) bool {
	t.Helper()

	taken := testhook.NewBarrier("watch.taken")
	defer taken.Close()
	anchorDone := writeInBackground(t, s, anchor, "probe")
	// The anchor's publisher now holds one queue and the shard the anchor is
	// in, and holds both until this returns.
	taken.Wait(1)

	reached := testhook.NewBarrier("watch.reached")
	defer reached.Close()
	candidateDone := writeInBackground(t, s, candidate, "probe")

	shares := false
	if arrivedWithin(reached, 1, probeWait) {
		// It is past the shard lock, so it is in another shard, and it is not
		// holding any queue yet. If it takes one now, the one it takes is not
		// the anchor's, because the anchor is still holding that.
		reached.Release()
		shares = !arrivedWithin(taken, 2, probeWait)
	}

	taken.Release()
	if shares {
		// Confirmed rather than inferred from the wait expiring: a publisher
		// blocked on the anchor's queue arrives the moment the anchor releases
		// it, and one that was blocked on something this probe has not
		// accounted for does not.
		shares = arrivedWithin(taken, 2, probeWait)
	}
	reached.Release()
	<-anchorDone
	<-candidateDone
	return shares
}

// A publisher that has stored an event in a queue and not yet counted it still
// holds that queue, so no other publisher can admit an event on the strength of
// the count it has not yet made.
//
// This is the property the lost update broke, and the reason it has to be
// forced rather than hoped for is that the race detector cannot see it: the two
// publishers take the queue's mutex properly and the count is an atomic, so
// there is no data race to find, only an order that produces a queue holding
// more events than its array.
//
// The subscriber holds two events rather than the default thousand because the
// defect is an admission into a queue that is already at the subscriber's
// depth, and a depth of two puts the second write at that boundary exactly.
// Nothing is drained until the end for the same reason: a queue that is being
// emptied is never at the depth this is about.
//
// Reverted, with the count moved back below the queue's release, this fails
// every time, and only if the site is reverted with it. "watch.stored" means a
// publisher that has written its event and not yet counted it, which in the
// reverted code is a publisher that has already released the queue and here is
// one that still holds it. Parked at a site inside the lock, the second
// publisher cannot enter the queue at all and this passes without having tested
// anything, so what it protects is protected only for a reader who moves the
// site along with the code.
//
// Which of the two is holding the line, then:
// TestNoSubscriberIsHandedAnEventNoWriterPublished is, because it catches the
// same revert in the default build with no hooks and no help from whoever is
// doing the reverting. This one stays for what that one cannot do, which is to
// put two publishers in one queue in a chosen order rather than run a load and
// hope: it is what shows the mechanism, and it is the only thing here that
// fails on the first interleaving rather than on the millionth write.
func TestTwoPublishersOnOneQueueCannotOverfillIt(t *testing.T) {
	if !testhook.Enabled {
		t.Skip("needs -tags iqkvs_testhooks to park a publisher between storing its event and counting it")
	}

	s := memory.NewBalanced(memory.Config{})
	defer func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	}()

	first, second := keysInOneQueue(t, s)

	ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
	seq := s.Watch(ctx, iqkvs.WatchOptions{Buffer: 2, WithValues: true})

	// One event in the queue, so that the next admission is the last one the
	// subscriber has room for and the one after it must displace.
	if err := s.StoreString(first, "one"); err != nil {
		t.Fatal(err)
	}

	stored := testhook.NewBarrier("watch.stored")
	defer stored.Close()
	firstDone := writeInBackground(t, s, first, "two")
	stored.Wait(1)

	taken := testhook.NewBarrier("watch.taken")
	defer taken.Close()
	secondDone := writeInBackground(t, s, second, "three")

	// Whether the second publisher can get into the queue at all is the defect
	// itself, so it is reported rather than asserted on: what must hold is what
	// the subscriber is handed, and a future accounting that is safe for some
	// other reason should not fail here for being different.
	entered := arrivedWithin(taken, 1, probeWait)
	taken.Release()

	// A second publisher that got into the queue is let store its event before
	// the first one is allowed to count its own. Releasing both and leaving the
	// order to the scheduler is not the same test and does not test this: the
	// first publisher's count lands before the second one reads it about as
	// often as not, and the second one then displaces correctly and the run
	// says nothing at all. It can only reach the store while the counting is
	// outside the queue's lock, so on a tree that counts inside it this waits
	// out its wait once and finds nobody, which is the answer.
	admitted := entered && arrivedWithin(stored, 2, probeWait)
	stored.Release()
	<-firstDone
	<-secondDone
	cancel()

	published := map[string]bool{"one": true, "two": true, "three": true}
	var received int
	var dropped uint64

	advance7, finish7 := sequtil.Pull2(seq)
	defer finish7()
	for {
		e, err, available7 := advance7()
		if !available7 {
			break
		}

		if err != nil {
			break
		}
		if e.Type == iqkvs.EventLagged {
			dropped += e.Dropped
			continue
		}
		received++
		if e.Key == "" {
			t.Errorf("a subscriber was handed a %v event for no key at all, so its queue read a slot it had "+
				"already emptied; the second publisher reached the queue while the first was in it: %t, "+
				"and stored an event in it: %t", e.Type, entered, admitted)
			continue
		}
		if e.Key != first && e.Key != second {
			t.Errorf("a subscriber was handed a %v event for %q, which no writer wrote", e.Type, e.Key)
		}
		if !published[string(e.Value)] {
			t.Errorf("a put of %q carried %q, which no writer wrote", e.Key, e.Value)
		}

	}
	finish7()

	if uint64(received)+dropped != uint64(len(published)) {
		t.Errorf("%d events received and %d reported dropped, of %d published: an event a subscriber does not "+
			"get has to be counted in the loss it is told about",
			received, dropped, len(published))
	}
}

// The same property under load rather than under a schedule, so that the
// default build protects it too.
//
// The forced version above needs the hook tag, and the tag is deliberately
// absent from the default build and from the release matrix, so without this
// the ordering would be unguarded in every run anybody actually makes. This
// cannot force the interleaving, so it runs the load that produced it instead
// and says what it saw.
//
// One event deep rather than the default thousand, because every admission into
// a queue holding one event is then an admission at the subscriber's depth,
// which is the boundary the defect lives on; the configuration is the default.
// On the tree before the fix a single trial of this length reproduced it far
// more often than not, so eight trials leave a miss vanishingly unlikely
// without making the test long.
func TestNoSubscriberIsHandedAnEventNoWriterPublished(t *testing.T) {
	const (
		trials  = 8
		writers = 8
		trial   = 250 * time.Millisecond
	)

	for range trials {
		s := memory.NewBalanced(memory.Config{})
		ctx, cancel := context.WithCancel(testutil.CleanupContext(t))

		var (
			mu         sync.Mutex
			delivered  int
			fabricated int
			wrongKey   string
		)
		seq := s.Watch(ctx, iqkvs.WatchOptions{Buffer: 1})
		drained := make(chan struct{})
		go func() {
			defer close(drained)

			advance8, finish8 := sequtil.Pull2(seq)
			defer finish8()
			for {
				e, err, available8 := advance8()
				if !available8 {
					break
				}

				if err != nil {
					return
				}
				if e.Type == iqkvs.EventLagged {
					continue
				}
				mu.Lock()
				delivered++
				// Every key written below is one of these, so an event for
				// anything else is an event the store never published. The
				// empty key is what a slot a queue has already emptied reads
				// as, since a zeroed event is a put of no key at all.
				if _, err := strconv.Atoi(strings.TrimPrefix(e.Key, "key")); err != nil || e.Key == "" {
					fabricated++
					wrongKey = e.Key
				}
				mu.Unlock()

			}
			finish8()

		}()

		var wg sync.WaitGroup
		deadline := time.Now().Add(trial)
		for w := range writers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				key := "key" + strconv.Itoa(w)
				// The clock is read once every so many writes rather than on
				// every one, because a write is faster than the read and the
				// trial would otherwise be measuring the clock.
				for time.Now().Before(deadline) {
					for range 256 {
						if err := s.StoreString(key, "v"); err != nil {
							t.Error(err)
							return
						}
					}
				}
			}()
		}
		wg.Wait()
		cancel()
		<-drained
		if err := s.Close(); err != nil {
			t.Error(err)
		}

		mu.Lock()
		bad, seen, key := fabricated, delivered, wrongKey
		mu.Unlock()
		if bad > 0 {
			t.Fatalf("%d of %d events delivered in %v were for keys nothing wrote, one of them %q: a queue that "+
				"admits an event it has no room for reads a slot it has already emptied",
				bad, seen, trial, key)
		}
		if seen == 0 {
			t.Fatalf("nothing was delivered in %v, so this trial tested nothing", trial)
		}
	}
}

// A subscriber that asked for values is never handed a put without one.
//
// The hub used to answer the two halves of that separately. A publication site
// asked whether anybody wanted values, built the event accordingly, and then
// asked who to deliver it to; a subscriber that joined between the two was
// delivered to on terms decided before it existed, and the puts it received
// carried no value. A subscriber rebuilding state from the stream records the
// key as holding nothing, which is worse than not being told: it is being told
// something false about a key it will not hear about again until the key next
// changes.
//
// The window is the width of building one event, so this forces it rather than
// waiting for it. A publisher is parked with its event built and not yet
// delivered, the subscriber joins while it waits, and the publisher is let go.
// Either outcome is correct as far as the subscription boundary goes: the
// joiner may be handed that event or may be too late for it, because a
// subscription describes the store from the moment it exists. What it may never
// be handed is that event stripped of the value it asked for.
//
// Reverted, with the flags read from the hub instead of from the snapshot the
// delivery uses, this fails every time, on the very first event.
func TestASubscriberJoiningIsNeverHandedAPutWithNoValue(t *testing.T) {
	if !testhook.Enabled {
		t.Skip("needs -tags iqkvs_testhooks to park a publisher between building an event and delivering it")
	}

	s := memory.NewBalanced(memory.Config{})
	defer func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	}()

	// One subscriber that asked for neither value, which is what makes a
	// publisher decide there is no value worth copying. It is the default
	// [iqkvs.WatchOptions], so this is the ordinary subscription rather than an
	// unusual one.
	quietCtx, quietCancel := context.WithCancel(testutil.CleanupContext(t))
	quietSeq := s.Watch(quietCtx, iqkvs.WatchOptions{Buffer: watchBuffer})
	quiet := make(chan struct{})
	go func() {
		defer close(quiet)

		advance9, finish9 := sequtil.Pull2(quietSeq)
		defer finish9()
		for {
			_, nextValue4, available9 := advance9()
			if !available9 {
				break
			}
			err := nextValue4
			{
				if err != nil {
					return
				}
			}
		}
		finish9()

	}()
	defer func() {
		quietCancel()
		<-quiet
	}()

	built := testhook.NewBarrier("watch.built")
	defer built.Close()
	parked := writeInBackground(t, s, "k", "first")
	built.Wait(1)

	joinCtx, joinCancel := context.WithCancel(testutil.CleanupContext(t))
	defer joinCancel()
	seq := s.Watch(joinCtx, iqkvs.WatchOptions{Buffer: watchBuffer, WithValues: true})

	built.Release()
	<-parked

	// A second write, published after the join is visible to everyone, so that
	// a run in which the joiner was too late for the first event still shows it
	// receiving one. Without it a failure to deliver anything would read as
	// success.
	if err := s.StoreString("k", "second"); err != nil {
		t.Fatal(err)
	}

	var puts, valueless int

	advance10, finish10 := sequtil.Pull2(seq)
	defer finish10()
	for {
		e, err, available10 := advance10()
		if !available10 {
			break
		}

		if err != nil {
			break
		}
		if e.Type != iqkvs.EventPut {
			continue
		}
		puts++
		if len(e.Value) == 0 {
			valueless++
		}
		// The second write is the last thing published, so there is nothing
		// after it to wait for.
		if string(e.Value) == "second" {
			break
		}

	}
	finish10()

	if valueless > 0 {
		t.Errorf("%d of %d puts reached a subscriber that asked for values carrying none: what a publisher "+
			"copies has to be decided for the subscribers it is about to deliver to", valueless, puts)
	}
	if puts == 0 {
		t.Error("the joining subscriber received no put at all, so nothing here was tested")
	}
}

// The same property under load rather than under a schedule, for the default
// build, which has no hooks in it.
//
// Subscribers join and leave a store that is being written to hard and that
// already has a subscriber asking for neither value, and every put any of them
// receives has to carry the value it asked for. With the ordering reverted
// under it this fails in a fraction of a second, in every run, with the race
// detector and without it; the detector sees nothing wrong here of its own
// accord, because nothing here is a data race.
func TestSubscribersJoiningUnderWritesAlwaysGetTheValuesTheyAskedFor(t *testing.T) {
	const (
		joins   = 50
		writers = 8
		// Enough events per join to be sure the subscription was live and
		// receiving, and few enough that fifty joins are seconds rather than
		// minutes under the race detector.
		perJoin = 50
	)

	s := memory.NewBalanced(memory.Config{})
	defer func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	}()

	// The default depth throughout, not the enormous one the ordering tests
	// use. Lag is not a problem here: what is being checked is what a put
	// carries when it is delivered, and a subscriber that is told it lagged has
	// still been told the truth. A subscription a thousand deep also stops each
	// join from ending with a backlog of a million events to count.
	ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
	quietSeq := s.Watch(ctx, iqkvs.WatchOptions{})
	quiet := make(chan struct{})
	go func() {
		defer close(quiet)

		advance11, finish11 := sequtil.Pull2(quietSeq)
		defer finish11()
		for {
			_, nextValue5, available11 := advance11()
			if !available11 {
				break
			}
			err := nextValue5
			{
				if err != nil {
					return
				}
			}
		}
		finish11()

	}()

	stop := make(chan struct{})
	var writing sync.WaitGroup
	for w := range writers {
		writing.Add(1)
		go func() {
			defer writing.Done()
			key := "key" + strconv.Itoa(w)
			for {
				select {
				case <-stop:
					return
				default:
				}
				for range 64 {
					if err := s.StoreString(key, "value"); err != nil {
						t.Error(err)
						return
					}
				}
			}
		}()
	}

	var puts, valueless int
	for range joins {
		joinCtx, joinCancel := context.WithCancel(ctx)
		seq := s.Watch(joinCtx, iqkvs.WatchOptions{WithValues: true})

		var counted sync.WaitGroup
		counted.Add(1)
		go func() {
			defer counted.Done()
			seen := 0

			advance12, finish12 := sequtil.Pull2(seq)
			defer finish12()
			for {
				e, err, available12 := advance12()
				if !available12 {
					break
				}

				if err != nil {
					return
				}
				if e.Type != iqkvs.EventPut {
					continue
				}
				puts++
				if len(e.Value) == 0 {
					valueless++
				}
				// A fixed number of events and then out, rather than reading
				// until the subscription is cancelled. The first events a
				// subscriber is handed are the ones a publisher decided about
				// before it joined, which is what this is looking for, and a
				// subscriber whose queues never empty does not reach the point
				// where the loop looks at its context, so reading to the end
				// would mean reading until the writers stopped.
				if seen++; seen == perJoin {
					return
				}

			}
			finish12()

		}()
		counted.Wait()
		joinCancel()
	}

	close(stop)
	writing.Wait()
	cancel()
	<-quiet

	if valueless > 0 {
		t.Errorf("%d of %d puts delivered to subscribers that asked for values carried none: a subscriber that "+
			"joins is told what it asked for or is not told at all", valueless, puts)
	}
	if puts == 0 {
		t.Error("no put reached any of the joining subscribers, so nothing here was tested")
	}
}
