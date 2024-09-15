package kvtest

import (
	"context"
	"fmt"
	"runtime/pprof"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
)

func (s *suite) testWatch(t *testing.T) {
	t.Run("DeliversChanges", func(t *testing.T) {
		st := s.store(t)
		w, _ := iqkvs.FeaturesOf(st).Watcher()

		ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
		defer cancel()

		sub := subscribe(ctx, w, iqkvs.WatchOptions{WithValues: true})
		awaitSubscribed(ctx, t, st, sub, "")

		if err := st.Set(ctx, "k", []byte("v")); err != nil {
			t.Fatal(err)
		}

		if !s.contract.WatchComplete {
			t.Skip("this store's watches are best-effort, so no particular event is guaranteed")
		}

		select {
		case e, ok := <-sub.events:
			if !ok {
				sub.ended(t, "an event arrived")
			}
			if e.Type != iqkvs.EventPut {
				t.Errorf("the first event was %v, want a put", e.Type)
			}
			if e.Key != "k" {
				t.Errorf("the event was for %q", e.Key)
			}
			if s.contract.WatchValues && string(e.Value) != "v" {
				t.Errorf("the event carried %q", e.Value)
			}
		case <-time.After(eventWait):
			t.Fatalf("no event arrived within %v", eventWait)
		}
	})

	// An empty value and an absent value must remain distinct in watch events.
	// Wire formats that erase that distinction must restore it before a typed
	// decoder can mistake an empty payload for a missing value.
	t.Run("AnEmptyValueIsPresentRatherThanAbsent", func(t *testing.T) {
		if !s.contract.WatchComplete || !s.contract.WatchValues {
			t.Skip("this store's watches do not guarantee an event carrying a value")
		}
		st := s.store(t)
		w, _ := iqkvs.FeaturesOf(st).Watcher()

		ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
		defer cancel()

		sub := subscribe(ctx, w, iqkvs.WatchOptions{WithValues: true, PrevValue: true})
		awaitSubscribed(ctx, t, st, sub, "")

		if err := st.Set(ctx, "empty", []byte{}); err != nil {
			t.Fatal(err)
		}
		select {
		case e, ok := <-sub.events:
			if !ok {
				sub.ended(t, "an event arrived")
			}
			if e.Type != iqkvs.EventPut {
				t.Fatalf("the first event was %v, want a put", e.Type)
			}
			if e.Value == nil {
				t.Error("a put of a value holding no bytes arrived with no value at all, " +
					"which is what an event says of a key that has none")
			}
			if len(e.Value) != 0 {
				t.Errorf("the event carried %q for a value holding no bytes", e.Value)
			}
		case <-time.After(eventWait):
			t.Fatalf("no event arrived within %v", eventWait)
		}
	})

	t.Run("DeliversDeletions", func(t *testing.T) {
		if !s.contract.WatchComplete {
			t.Skip("this store's watches are best-effort")
		}
		st := s.store(t)
		w, _ := iqkvs.FeaturesOf(st).Watcher()

		ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
		defer cancel()

		if err := st.Set(ctx, "k", []byte("v")); err != nil {
			t.Fatal(err)
		}

		sub := subscribe(ctx, w, iqkvs.WatchOptions{})
		awaitSubscribed(ctx, t, st, sub, "")

		if err := st.Delete(ctx, "k"); err != nil {
			t.Fatal(err)
		}

		deadline := time.After(eventWait)
		for {
			select {
			case e, ok := <-sub.events:
				if !ok {
					sub.ended(t, "a deletion arrived")
				}
				if e.Type == iqkvs.EventDelete && e.Key == "k" {
					return
				}
			case <-deadline:
				t.Fatalf("no deletion event arrived within %v", eventWait)
			}
		}
	})

	t.Run("PrefixFilter", func(t *testing.T) {
		if !s.contract.WatchComplete {
			t.Skip("this store's watches are best-effort")
		}
		st := s.store(t)
		w, _ := iqkvs.FeaturesOf(st).Watcher()

		ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
		defer cancel()

		sub := subscribe(ctx, w, iqkvs.WatchOptions{Prefix: "wanted:"})
		awaitSubscribed(ctx, t, st, sub, "wanted:")

		if err := st.Set(ctx, "ignored:1", []byte("v")); err != nil {
			t.Fatal(err)
		}
		if err := st.Set(ctx, "wanted:1", []byte("v")); err != nil {
			t.Fatal(err)
		}

		select {
		case e, ok := <-sub.events:
			if !ok {
				sub.ended(t, "an event arrived")
			}
			if e.Key != "wanted:1" {
				t.Errorf("the filter let through %q", e.Key)
			}
		case <-time.After(eventWait):
			t.Fatalf("no event arrived within %v", eventWait)
		}
	})

	// The property that matters most: a subscriber that stops reading must not
	// be able to stall a writer. The alternative turns an observability feature
	// into an outage on the write path.
	//
	// The writes are timed against the same writes made before any
	// subscription was open, rather than against a fixed wall-clock limit.
	// A thousand remote writes can exceed a fixed wall-clock bound on a
	// loaded machine without waiting for the subscriber. A writer that
	// blocks behind the subscriber stops once the subscription's buffer is full
	// and never finishes, and fails. One that only waits a while for the
	// subscriber on each write and then goes on fails only if the stalled run
	// takes longer than the floor plus twenty times the unwatched run: a store
	// whose writes take a millisecond and which waits twelve more on each for
	// the stalled subscriber passes, as it did not under the fixed bound.
	t.Run("SlowSubscriberNeverBlocksAWriter", func(t *testing.T) {
		st := s.store(t)
		w, _ := iqkvs.FeaturesOf(st).Watcher()

		ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
		defer cancel()

		var unwatchedDone atomic.Int64
		began := time.Now()
		if err := stallWrites(ctx, st, "u", &unwatchedDone); err != nil {
			t.Fatal(err)
		}
		unwatched := time.Since(began)

		started := make(chan struct{})
		go func() {
			first := true
			for range w.Watch(ctx, iqkvs.WatchOptions{Buffer: 4}) {
				if first {
					close(started)
					first = false
				}
				// Then stop consuming entirely.
				<-ctx.Done()
				return
			}
		}()

		// Written repeatedly rather than once, until an event arrives. A
		// subscription is established by the goroutine above and the write is
		// made by this one, so a single write races the registration and a
		// store whose watch begins at the moment of subscription simply never
		// sees it. This case then skipped itself after two seconds, on every
		// driver in this repository, so the property it exists for was checked
		// nowhere while costing two seconds in every conformance run.
		warmup := time.NewTicker(2 * time.Millisecond)
		defer warmup.Stop()
		deadline := time.After(2 * time.Second)
	warm:
		for i := 0; ; i++ {
			if err := st.Set(ctx, "warmup"+strconv.Itoa(i), []byte("v")); err != nil {
				t.Fatal(err)
			}
			select {
			case <-started:
				break warm
			case <-deadline:
				t.Skip("the subscription delivered no event to stall on")
			case <-warmup.C:
			}
		}

		var stalledDone atomic.Int64
		done := make(chan error, 1)
		go func() { done <- stallWrites(ctx, st, "s", &stalledDone) }()

		budget := stallFloor + stallFactor*unwatched
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(budget):
			logGoroutines(t)
			t.Fatalf("writes stalled behind a subscriber that stopped reading: %d of %d returned in %v, "+
				"where all %d took %v with no subscription open",
				stalledDone.Load(), stallWriteCount, budget, unwatchedDone.Load(), unwatched)
		}
	})
}

// eventWait is how long a case waits for an event a store with complete
// watches owes it, once the subscription has proved itself live.
const eventWait = 10 * time.Second

// The slow-subscriber case's writes and what it allows them.
//
// The allowance is the floor plus the factor times what the same writes took
// with nobody subscribed. The floor is the fixed bound the case used to have,
// so the allowance is never less than it was, and it is what a store whose
// writes take microseconds is held to, where the timing is the scheduler's
// rather than the store's. The factor is generous because what it has to tell
// apart is a writer that finishes from one that does not.
const (
	stallWriteCount = 1000
	stallFloor      = 5 * time.Second
	stallFactor     = 20
)

// Counts alone cannot identify where a stalled writer is waiting. Complete
// stacks distinguish a blocked subscriber from scheduler delay without hiding
// the frame that explains the stall. Only test inputs are involved here.
func logGoroutines(t testing.TB) {
	t.Helper()
	var stacks strings.Builder
	if err := pprof.Lookup("goroutine").WriteTo(&stacks, 2); err != nil {
		t.Logf("writing every goroutine's stack: %v", err)
		return
	}
	t.Logf("every goroutine's stack, the stalled writer's among them:\n%s", stacks.String())
}

// stallWrites makes the slow-subscriber case's writes, counting each one that
// returns in done.
func stallWrites(ctx context.Context, st iqkvs.Store, run string, done *atomic.Int64) error {
	for i := range stallWriteCount {
		if err := st.Set(ctx, "k"+string(rune('a'+i%26)), []byte(run+strconv.Itoa(i))); err != nil {
			return err
		}
		done.Add(1)
	}
	return nil
}

// subscription is a watch ranged over on a goroutine of its own, so that a
// case can wait for its events with a bound.
//
// How a subscription ended reaches the case through the close that tells the
// case it is over. The error used to be sent on a channel of its own, after
// which the goroutine closed the channel of events, so a case that reached its
// wait after both found two cases of its select ready and Go chose between them
// at random. A receive from the closed channel is the zero event, which is a
// put of the empty key carrying nothing, and DeliversChanges failed a store
// whose subscription had failed with "the event was for """ rather than with
// the store's error, in about one run in twenty-five under the race detector
// on two busy processors. The cases that dropped the error read the same zero
// event every time.
type subscription struct {
	events chan iqkvs.Event
	// err is what the watch ended with, or nil if it ended without an error.
	// It is written before events is closed and read only after a receive
	// from events has found it closed, so the close orders the two.
	err error
}

// subscribe starts a subscription that lasts until ctx ends.
func subscribe(ctx context.Context, w iqkvs.Watcher, o iqkvs.WatchOptions) *subscription {
	sub := &subscription{events: make(chan iqkvs.Event)}
	q := newEventQueue()
	go func() {
		for e, err := range w.Watch(ctx, o) {
			if err != nil {
				q.end(err)
				return
			}
			q.push(e)
		}
		q.end(nil)
	}()
	go func() {
		defer close(sub.events)
		for {
			e, ok := q.next(ctx)
			if !ok {
				sub.err = q.failure()
				return
			}
			select {
			case sub.events <- e:
			case <-ctx.Done():
				return
			}
		}
	}()
	return sub
}

// eventQueue holds what a watch has delivered and its reader has not yet
// taken. A subscription reads its watch as fast as the watch delivers and
// hands the events on as fast as the test reads them, so a test slow to read
// never holds the watch up. The queue is guarded by a mutex rather than being a
// buffered channel, and arrived only says that something changed.
type eventQueue struct {
	mu      sync.Mutex
	events  []iqkvs.Event
	ended   bool
	err     error
	arrived chan struct{}
}

func newEventQueue() *eventQueue { return &eventQueue{arrived: make(chan struct{}, 1)} }

// push adds an event.
func (q *eventQueue) push(e iqkvs.Event) {
	q.mu.Lock()
	q.events = append(q.events, e)
	q.mu.Unlock()
	q.nudge()
}

// end says the watch has stopped, with the error it stopped with, if any.
func (q *eventQueue) end(err error) {
	q.mu.Lock()
	q.ended, q.err = true, err
	q.mu.Unlock()
	q.nudge()
}

func (q *eventQueue) nudge() {
	select {
	case q.arrived <- struct{}{}:
	default:
	}
}

// next takes the oldest event, waiting for one. It reports false once the
// watch has stopped and every event before the stop has been taken, or when
// ctx ends first.
func (q *eventQueue) next(ctx context.Context) (iqkvs.Event, bool) {
	for {
		q.mu.Lock()
		if len(q.events) > 0 {
			e := q.events[0]
			q.events = q.events[1:]
			q.mu.Unlock()
			return e, true
		}
		ended := q.ended
		q.mu.Unlock()
		if ended {
			return iqkvs.Event{}, false
		}
		select {
		case <-q.arrived:
		case <-ctx.Done():
			return iqkvs.Event{}, false
		}
	}
}

// failure returns the error the watch stopped with.
func (q *eventQueue) failure() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.err
}

// ended fails a case whose subscription ended before what the case was waiting
// for, which before names, with the error the subscription ended with if it
// had one, since that is the cause. It is called only once a receive from
// events has found the channel closed.
func (sub *subscription) ended(t *testing.T, before string) {
	t.Helper()
	if sub.err != nil {
		t.Fatalf("the subscription failed before %s: %v", before, sub.err)
	}
	t.Fatalf("the subscription ended before %s", before)
}

// awaitSubscribed waits until a subscription is delivering, rather than
// sleeping for a moment and hoping.
//
// A watch is established asynchronously: the goroutine ranging over it has to
// be scheduled, the driver has to register the subscriber, and on a remote
// store a request has to reach the server. A fixed sleep is a bet that all of
// that happens within it, and the bet is against a machine's load rather than
// against the store. Under the race detector with several dozen conformance
// runs in parallel it loses, and it loses as "no event arrived within two
// seconds" several lines later, which is the wrong place to read about it.
//
// So the subscription proves itself. A sentinel key is written until an event
// for it arrives, and every event this returns is one the subscription was live
// for. The sentinel is named so that no subtest's own filter matches it, and
// the events it produced are drained before the caller looks.
//
// A store whose watch is best-effort may still miss what follows; every
// assertion that depends on not missing it is already conditional on the
// declared tier.
// The prefix is the one the subscription filters on, and the probe's key
// carries it: a probe a filter rejects proves nothing, and the first version of
// this waited ten seconds for an event the subscription was never going to
// deliver.
func awaitSubscribed(ctx context.Context, t *testing.T, st iqkvs.Store, sub *subscription, prefix string) {
	t.Helper()
	sentinel := prefix + "kvtest-watch-subscription-probe"

	deadline := time.After(10 * time.Second)
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()

	probes := 0
	probe := func() []byte {
		probes++
		return fmt.Appendf(nil, "probe %d", probes)
	}
	if err := st.Set(ctx, sentinel, probe()); err != nil {
		t.Fatalf("writing the subscription probe: %v", err)
	}
	for {
		select {
		case e, ok := <-sub.events:
			if !ok {
				sub.ended(t, "it delivered anything")
			}
			if e.Key == sentinel {
				// Live. What is left in the channel is this probe's own
				// repeats, and they are drained so that the caller's first
				// read is about the caller's own write.
				drainSentinel(ctx, st, sub.events, sentinel)
				return
			}
		case <-tick.C:
			// Written again rather than waited for. A subscription established
			// after the first probe never sees it, and a store that coalesces
			// writes of one key still reports the next one.
			if err := st.Set(ctx, sentinel, probe()); err != nil {
				t.Fatalf("writing the subscription probe: %v", err)
			}
		case <-deadline:
			t.Fatal("the subscription delivered nothing within ten seconds, so nothing below it decides anything")
		}
	}
}

// A reported delete orders all earlier probe events, so draining through it
// prevents a delayed probe from being mistaken for a write by the test case.
// Backends that omit deletes need a quiet interval instead of that sentinel.
func drainSentinel(ctx context.Context, st iqkvs.Store, events <-chan iqkvs.Event, sentinel string) {
	_ = st.Delete(ctx, sentinel)
	const quietFor = 500 * time.Millisecond
	quiet := time.NewTimer(quietFor)
	defer quiet.Stop()
	deadline := time.After(10 * time.Second)
	for {
		select {
		case e, ok := <-events:
			if !ok {
				return
			}
			if e.Key != sentinel {
				// Somebody else's event, which cannot happen while only this
				// function is writing: the subtests write after it returns.
				return
			}
			if e.Type == iqkvs.EventDelete {
				return
			}
			quiet.Reset(quietFor)
		case <-quiet.C:
			return
		case <-deadline:
			return
		}
	}
}
