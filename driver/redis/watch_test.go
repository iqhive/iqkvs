package redis

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2/server"

	"github.com/iqhive/iqkvs"
)

// What a test may publish, spelled once so that a test and the driver cannot
// disagree about what a server sends.
//
// miniredis has no keyspace notifications of its own: it is an in-process Redis
// that keeps a keyspace and publishes nothing when that keyspace changes. So
// the server's half of this feed is a double here, and what these tests decide
// is this driver's half of it, which is everything from the channel a
// subscription asks for to the event a caller receives. What they do not decide
// is whether a real Redis publishes these names for these commands; the pinned
// servers decide that, and the mapping document records it as owed.
const (
	watchEventSet     = "set"
	watchEventDel     = "del"
	watchEventExpired = "expired"
	watchEventEvicted = "evicted"
	watchEventExpire  = "expire"
)

// watchSettings are a server whose operator turned keyspace notifications on.
//
// KEA is what most deployments that turn them on write, and it is the answer
// the probe has to read as "the keyspace channel with every class this driver
// reads" rather than as a flag it does not recognise.
func watchSettings() settings {
	s := defaultSettings()
	s.notify = "KEA"
	return s
}

// openWatching opens a watching store against the harness, closed when the test
// ends.
func (h *harness) openWatching(tb testing.TB, opts ...Option) *WatchingStore {
	tb.Helper()
	store, err := OpenWatching(tb.Context(), h.config(), opts...)
	if err != nil {
		tb.Fatalf("opening a watching store: %v", err)
	}
	tb.Cleanup(func() {
		if err := store.Close(); err != nil {
			tb.Errorf("closing the watching store: %v", err)
		}
	})
	return store
}

// subscription is one watch running in the background, so that a test can
// publish into the server while the subscription is live.
type subscription struct {
	events chan iqkvs.Event
	errs   chan error
	cancel context.CancelFunc
	done   chan struct{}
}

// watchInBackground starts a subscription and returns what it delivers.
func watchInBackground(tb testing.TB, store *WatchingStore, o iqkvs.WatchOptions) *subscription {
	tb.Helper()
	ctx, cancel := context.WithCancel(tb.Context())
	sub := &subscription{
		events: make(chan iqkvs.Event),
		errs:   make(chan error, 1),
		cancel: cancel,
		done:   make(chan struct{}),
	}
	q := newEventQueue()
	pulled := make(chan struct{})
	go func() {
		defer close(pulled)
		for event, err := range store.Watch(ctx, o) {
			if err != nil {
				q.end(err)
				return
			}
			q.push(event)
		}
		q.end(nil)
	}()
	go func() {
		defer close(sub.done)
		defer func() { <-pulled }()
		defer close(sub.events)
		for {
			event, ok := q.next(ctx)
			if !ok {
				if err := q.failure(); err != nil {
					sub.errs <- err
				}
				return
			}
			select {
			case sub.events <- event:
			case <-ctx.Done():
				return
			}
		}
	}()
	tb.Cleanup(func() {
		cancel()
		<-sub.done
	})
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

// next waits for one event, failing the test rather than hanging.
func (s *subscription) next(tb testing.TB) iqkvs.Event {
	tb.Helper()
	select {
	case event, ok := <-s.events:
		if !ok {
			tb.Fatal("the subscription ended before the event arrived")
		}
		return event
	case err := <-s.errs:
		tb.Fatalf("the subscription failed: %v", err)
	case <-time.After(5 * time.Second):
		tb.Fatal("no event arrived within five seconds")
	}
	return iqkvs.Event{}
}

// await publishes until this subscription delivers something, which is how a
// test waits for a subscription it did not establish itself.
//
// A single publish reaches whoever is subscribed at that moment, and a
// subscription is established asynchronously, so a test with more than one
// subscription open cannot tell from the publish's own count whether its
// subscription was one of them. Publishing until this one delivers is the wait
// and the delivery together.
func (s *subscription) await(tb testing.TB, h *harness, key, event string) iqkvs.Event {
	tb.Helper()
	return s.awaitOn(tb, h, "__keyspace@0__:", key, event)
}

// awaitOn is [subscription.await] on the channels of another database.
func (s *subscription) awaitOn(tb testing.TB, h *harness, channelPrefix, key, event string) iqkvs.Event {
	tb.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		h.server.Publish(channelPrefix+key, event)
		select {
		case delivered, ok := <-s.events:
			if !ok {
				tb.Fatal("the subscription ended before the event arrived")
			}
			return delivered
		case err := <-s.errs:
			tb.Fatalf("the subscription failed: %v", err)
		case <-time.After(5 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			tb.Fatalf("no %s on %q reached the subscription within five seconds", event, key)
		}
	}
}

// silence asserts that nothing arrives for a short while, which is how a
// filtered-out event is told from one that is merely late.
func (s *subscription) silence(tb testing.TB) {
	tb.Helper()
	select {
	case event := <-s.events:
		tb.Fatalf("an event arrived that this subscription did not ask for: %+v", event)
	case err := <-s.errs:
		tb.Fatalf("the subscription failed: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
}

// publish sends one keyspace notification, waiting for the subscription to be
// established the first time.
//
// The wait is the publish itself: the server reports how many subscribers a
// message reached, so a message that reached none is one sent before the
// subscription arrived, and repeating it is both the wait and the delivery.
func (h *harness) publish(tb testing.TB, key, event string) {
	tb.Helper()
	channel := "__keyspace@0__:" + key
	deadline := time.Now().Add(5 * time.Second)
	for {
		if h.server.Publish(channel, event) > 0 {
			return
		}
		if time.Now().After(deadline) {
			tb.Fatalf("no subscriber received %s on %s within five seconds", event, channel)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestAWatchIsRefusedWhereTheServerPublishesNothing is the capability held to
// the configuration it depends on.
//
// A watch that cannot deliver is worse than no watch at all: the capability bit
// is what the layer above acts on, and a subscription that silently yields
// nothing looks exactly like a server where nothing is changing. So the store
// is refused at construction, with the setting named and the value to set it
// to, which is the difference between a caller who can fix it and one who files
// a bug about a feed that never fires.
func TestAWatchIsRefusedWhereTheServerPublishesNothing(t *testing.T) {
	for _, row := range []struct {
		name   string
		mode   configMode
		notify string
		opts   []Option
		// before runs against the harness before the store is opened, for the
		// answers the scripted modes do not have.
		before func(testing.TB, *harness)
		// says is a phrase the refusal must carry, which is the part a reader
		// acts on rather than the sentinel a program matches.
		says string
	}{
		{
			name: "NobodyAsked", mode: configAnswers, notify: "KEA",
			opts: []Option{WithProbe(false)},
			says: "redis.WithProbe(true)",
		},
		{
			name: "TheServerRefusedTheDiagnostic", mode: configDenied, notify: "KEA",
			says: "grant this connection permission to run CONFIG GET",
		},
		{
			name: "TheDiagnosticFailed", mode: configAnswers, notify: "KEA",
			before: func(tb testing.TB, h *harness) {
				h.recordAnswering(tb, func(peer *server.Peer, cmd string, _ []string) bool {
					if cmd != "CONFIG" {
						return false
					}
					// Not a refusal and not an answer: a proxy that could not
					// forward the command is a working connection to something
					// that did not say.
					peer.WriteError("ERR Protocol error: this connection cannot forward CONFIG")
					return true
				})
			},
			says: "Store.ProbeReport says what the failure was",
		},
		{
			name: "NotificationsAreOff", mode: configAnswers, notify: "",
			says: "set notify-keyspace-events to KEA",
		},
		{
			name: "NoKeyspaceChannel", mode: configAnswers, notify: "EA",
			says: "set notify-keyspace-events to KEA",
		},
		{
			name: "NeitherWritesNorRemovals", mode: configAnswers, notify: "Kxe",
			says: "set notify-keyspace-events to KEA",
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			s := defaultSettings()
			s.notify = row.notify
			h := newHarness(t, row.mode, s)
			if row.before != nil {
				row.before(t, h)
			}

			store, err := OpenWatching(t.Context(), h.config(), row.opts...)
			if store != nil {
				_ = store.Close()
				t.Fatal("a store was returned beside the error")
			}
			if err == nil {
				t.Fatal("a watching store opened against a server that publishes nothing this driver could deliver")
			}
			if !errors.Is(err, iqkvs.ErrUnsupported) {
				t.Errorf("the refusal is not an unsupported operation: %v", err)
			}
			var opErr *iqkvs.OpError
			if !errors.As(err, &opErr) || opErr.Operation != iqkvs.OpOpen {
				t.Errorf("the refusal is not an *OpError naming Open: %v", err)
			}
			if !containsNote([]string{err.Error()}, row.says) {
				t.Errorf("the refusal does not say what would fix it: %v", err)
			}
		})
	}
}

// TestAWatchOpensWhereTheServerPublishesEnough is the other half: a server that
// publishes the classes this driver reads produces a store with a watch on it.
func TestAWatchOpensWhereTheServerPublishesEnough(t *testing.T) {
	for _, notify := range []string{"KEA", "Kg$xe", "K$", "Kg"} {
		t.Run(notify, func(t *testing.T) {
			s := defaultSettings()
			s.notify = notify
			h := newHarness(t, configAnswers, s)
			store := h.openWatching(t)

			desc := store.Descriptor()
			if !desc.Capabilities.Has(iqkvs.CapWatch) {
				t.Error("a store with a Watch method does not advertise the capability")
			}
			if desc.Watch.Tier != iqkvs.WatchBestEffort {
				t.Errorf("the watch tier is %v, and publish and subscribe is best-effort", desc.Watch.Tier)
			}
			if _, ok := iqkvs.FeaturesOf(store).Watcher(); !ok {
				t.Error("the feature set does not find the watcher")
			}
		})
	}
}

// TestTheStoreOpenReturnsHasNoWatchAtAll holds the explicit-capability rule for this
// capability.
//
// The capability depends on somebody else's configuration, so it cannot be a
// method that is present and sometimes works: a caller who asserts the
// interface against the store Open returns must fail the assertion, and the
// descriptor must agree with the method set, whatever the server publishes.
func TestTheStoreOpenReturnsHasNoWatchAtAll(t *testing.T) {
	h := newHarness(t, configAnswers, watchSettings())
	store := h.open(t)

	if _, ok := any(store).(iqkvs.Watcher); ok {
		t.Error("the store Open returns implements Watcher, so a caller cannot tell the two stores apart")
	}
	if store.Descriptor().Capabilities.Has(iqkvs.CapWatch) {
		t.Error("the store Open returns advertises a watch it does not have")
	}
	if store.Descriptor().Watch.Tier != iqkvs.WatchUnsupported {
		t.Error("the store Open returns states a watch tier")
	}
}

// TestTheWatchDeliversWhatTheServerPublishes is the decoding held to the
// events Redis names.
//
// The names are the commands rather than the outcomes, which is the whole
// difficulty: a value is replaced by five different commands and each publishes
// its own name, and a caller wants one answer for all of them. The two that are
// deliberately not delivered are here too, because an expiry being set on a key
// is not a change to its value and delivering one as a put would say it was.
func TestTheWatchDeliversWhatTheServerPublishes(t *testing.T) {
	h := newHarness(t, configAnswers, watchSettings())
	store := h.openWatching(t)
	sub := watchInBackground(t, store, iqkvs.WatchOptions{})

	for _, row := range []struct {
		event string
		want  iqkvs.EventType
	}{
		{watchEventSet, iqkvs.EventPut},
		{"append", iqkvs.EventPut},
		{"getset", iqkvs.EventPut},
		{"rename_to", iqkvs.EventPut},
		{watchEventDel, iqkvs.EventDelete},
		{"unlink", iqkvs.EventDelete},
		{"getdel", iqkvs.EventDelete},
		{watchEventExpired, iqkvs.EventExpire},
		{watchEventEvicted, iqkvs.EventEvict},
	} {
		h.publish(t, "k", row.event)
		event := sub.next(t)
		if event.Type != row.want {
			t.Errorf("%s arrived as %v, want %v", row.event, event.Type, row.want)
		}
		if event.Key != "k" {
			t.Errorf("%s arrived for key %q", row.event, event.Key)
		}
		if event.Time.IsZero() {
			t.Errorf("%s arrived with no time on it", row.event)
		}
	}

	for _, ignored := range []string{watchEventExpire, "persist", "lpush", "sadd"} {
		h.publish(t, "k", ignored)
	}
	sub.silence(t)
}

// TestTheWatchFiltersWhereTheServerCannot decides the two filters and which of
// them the server applies.
//
// A prefix is a pattern the server matches, so the keys a subscriber did not
// ask for are never sent; named keys are channels, which is narrower still. The
// two together are the case the server cannot do in one subscription, because
// subscribing to both a pattern and a channel would deliver a key matching both
// of them twice, and that is the half this driver filters itself.
func TestTheWatchFiltersWhereTheServerCannot(t *testing.T) {
	h := newHarness(t, configAnswers, watchSettings())
	store := h.openWatching(t)
	recorder := h.record(t)

	t.Run("Prefix", func(t *testing.T) {
		sub := watchInBackground(t, store, iqkvs.WatchOptions{Prefix: "wanted:"})
		h.publish(t, "wanted:1", watchEventSet)
		if event := sub.next(t); event.Key != "wanted:1" {
			t.Errorf("the subscription delivered %q", event.Key)
		}
		sent := commandNames(recorder.take())
		if !slices.Contains(sent, "PSUBSCRIBE") {
			t.Errorf("a prefix subscription did not ask the server to match the pattern: %v", sent)
		}
	})

	t.Run("PrefixIsMatchedByTheServer", func(t *testing.T) {
		sub := watchInBackground(t, store, iqkvs.WatchOptions{Prefix: "wanted:"})
		// Nothing is subscribed to this channel, so the publish reaches nobody
		// and the subscription has nothing to deliver. That is the server
		// applying the filter rather than this driver discarding what arrived.
		if reached := h.server.Publish("__keyspace@0__:ignored:1", watchEventSet); reached != 0 {
			t.Errorf("a key outside the prefix reached %d subscribers", reached)
		}
		sub.silence(t)
	})

	t.Run("NamedKeys", func(t *testing.T) {
		recorder.take()
		sub := watchInBackground(t, store, iqkvs.WatchOptions{Keys: []string{"one", "two"}})
		h.publish(t, "two", watchEventSet)
		if event := sub.next(t); event.Key != "two" {
			t.Errorf("the subscription delivered %q", event.Key)
		}
		sent := commandNames(recorder.take())
		if !slices.Contains(sent, "SUBSCRIBE") {
			t.Errorf("a subscription to named keys did not subscribe to their channels: %v", sent)
		}
		if slices.Contains(sent, "PSUBSCRIBE") {
			t.Errorf("a subscription to named keys asked for a pattern as well: %v", sent)
		}
	})

	t.Run("PrefixAndKeysTogether", func(t *testing.T) {
		sub := watchInBackground(t, store, iqkvs.WatchOptions{Prefix: "wanted:", Keys: []string{"wanted:1"}})
		h.publish(t, "wanted:2", watchEventSet)
		// The pattern carried it to this client and the subscription did not
		// ask for it, which is the filter this driver applies.
		sub.silence(t)
		h.publish(t, "wanted:1", watchEventSet)
		if event := sub.next(t); event.Key != "wanted:1" {
			t.Errorf("the subscription delivered %q", event.Key)
		}
	})
}

// TestAWatchWithValuesReadsThemAfterTheEvent is the cost of a value stated as a
// test.
//
// A keyspace notification carries no value at all, so a caller who asks for one
// is asking this driver to read the key, and the read happens after the event
// arrived. The two things that follow are both here: the read is a GET this
// driver sent, and what it returns is whatever the key holds now, which is not
// necessarily what it held at the event.
func TestAWatchWithValuesReadsThemAfterTheEvent(t *testing.T) {
	h := newHarness(t, configAnswers, watchSettings())
	store := h.openWatching(t)
	ctx := t.Context()
	if err := store.Set(ctx, "valued", []byte("first")); err != nil {
		t.Fatal(err)
	}

	sub := watchInBackground(t, store, iqkvs.WatchOptions{WithValues: true})
	recorder := h.record(t)
	h.publish(t, "valued", watchEventSet)
	event := sub.next(t)
	if string(event.Value) != "first" {
		t.Errorf("the event carried %q", event.Value)
	}
	if sent := commandNames(recorder.take()); !slices.Contains(sent, "GET") {
		t.Errorf("the value arrived without a read: %v", sent)
	}

	// The key is gone by the time the follow-up read runs, which is the race
	// the descriptor's note is about. The event still arrives, because a caller
	// who asked for values asked for the changes as well, and it carries no
	// value rather than an empty one, which a caller would act on.
	if err := store.Delete(ctx, "valued"); err != nil {
		t.Fatal(err)
	}
	h.publish(t, "valued", watchEventSet)
	event = sub.next(t)
	if event.Type != iqkvs.EventPut {
		t.Errorf("the event arrived as %v", event.Type)
	}
	if event.Value != nil {
		t.Errorf("a key that was gone by the time it was read carried %q", event.Value)
	}
	if metrics := store.WatchMetrics(); metrics.ValueMisses == 0 {
		t.Error("the store counted no missed value read")
	}
}

// TestASlowSubscriberLosesItsOldestEventsAndIsToldHowMany is the property the
// portable contract cares about most.
//
// The alternative to dropping is holding up whoever is publishing, which turns
// an observability feature into an outage on somebody else's write path. So the
// buffer is bounded, the oldest go first, and the subscriber is told how many
// it lost in one event rather than being left with a silence it cannot tell
// from a quiet server.
// watchCollectPatience is how long a test waits for a consumer to finish
// reading before it ends the subscription and takes what the consumer has.
//
// It is generous because it is not measuring anything: what it bounds is a wait
// for an event that may not be coming, and the cost of being wrong in the short
// direction is a test that decides less than it could rather than one that
// fails.
const watchCollectPatience = 5 * time.Second

func TestASlowSubscriberLosesItsOldestEventsAndIsToldHowMany(t *testing.T) {
	h := newHarness(t, configAnswers, watchSettings())
	store := h.openWatching(t)

	const buffer = 4
	const published = 64
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	// The consumer takes one event and then stops reading, which is what a slow
	// subscriber looks like from the inside.
	started := make(chan struct{})
	release := make(chan struct{})
	collected := make(chan []iqkvs.Event, 1)
	go func() {
		var seen []iqkvs.Event
		first := true
		for event, err := range store.Watch(ctx, iqkvs.WatchOptions{Buffer: buffer}) {
			if err != nil {
				break
			}
			if first {
				close(started)
				<-release
				first = false
			}
			seen = append(seen, event)
			if len(seen) > buffer+2 {
				break
			}
		}
		collected <- seen
	}()

	h.publish(t, "hot-0", watchEventSet)
	<-started
	for i := 1; i < published; i++ {
		// Every one of these is delivered to the connection and put in a buffer
		// the consumer is not reading. A publisher that was held up by that
		// would never finish this loop.
		h.publish(t, "hot-"+strconv.Itoa(i), watchEventSet)
	}
	close(release)

	// What the consumer is waiting for may never arrive, and that is a
	// legitimate outcome rather than a failure: it stops when it has more
	// events than the buffer holds, and a ring that dropped enough leaves fewer
	// than that to read. Waiting for it unconditionally is what this used to
	// do, and on a loaded machine the wait ran to the package's own timeout and
	// took the whole suite with it, while the same test alone finished in
	// hundredths of a second. Ending the iteration hands over what was seen,
	// which is what the assertions below are about.
	var seen []iqkvs.Event
	select {
	case seen = <-collected:
	case <-time.After(watchCollectPatience):
		cancel()
		seen = <-collected
	}
	lagged := false
	var dropped uint64
	for _, event := range seen {
		if event.Type == iqkvs.EventLagged {
			lagged = true
			dropped = event.Dropped
		}
	}
	if !lagged {
		t.Fatalf("a subscriber that stopped reading was never told it had lost anything: %+v", seen)
	}
	if dropped == 0 {
		t.Error("the lagged event says nothing was dropped")
	}
	if metrics := store.WatchMetrics(); metrics.Dropped == 0 {
		t.Error("the store counted no dropped event")
	}
	cancel()
}

// TestAWatchRefusesToResumeFromAVersion is the one option this feed cannot
// honour.
//
// There is no history anywhere: the server published each event once to
// whoever was listening and kept nothing. A subscription that quietly started
// from now would leave a caller who asked to resume believing they had seen
// everything in between, which is the silent gap the portable contract exists
// to prevent.
func TestAWatchRefusesToResumeFromAVersion(t *testing.T) {
	h := newHarness(t, configAnswers, watchSettings())
	store := h.openWatching(t)

	var refusal error
	for _, err := range store.Watch(t.Context(), iqkvs.WatchOptions{
		FromVersion: iqkvs.Version{Driver: driverName, Token: []byte("7")},
	}) {
		refusal = err
		break
	}
	if refusal == nil {
		t.Fatal("a subscription that cannot resume accepted a version to resume from")
	}
	if !errors.Is(refusal, iqkvs.ErrUnsupported) {
		t.Errorf("the refusal is not an unsupported operation: %v", refusal)
	}
}

// TestClosingAWatchingStoreEndsEverySubscription holds the store's own rule
// about what it owns.
//
// A subscription holds a connection from the client the store may own, so a
// Close that returned while one was still running would return while a
// goroutine of this driver's was still reading from a client that is about to
// go away. Every subscription is ended and waited for first.
func TestClosingAWatchingStoreEndsEverySubscription(t *testing.T) {
	h := newHarness(t, configAnswers, watchSettings())
	store, err := OpenWatching(t.Context(), h.config())
	if err != nil {
		t.Fatalf("opening: %v", err)
	}

	ended := make(chan struct{})
	go func() {
		defer close(ended)
		// The subscription deliberately outlives no context of this test's: it
		// is ended by Close and by nothing else, which is what this decides.
		for range store.Watch(context.Background(), iqkvs.WatchOptions{}) {
		}
	}()
	h.publish(t, "anything", watchEventSet)

	if err := store.Close(); err != nil {
		t.Fatalf("closing: %v", err)
	}
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Fatal("a subscription outlived the store it came from")
	}

	// A subscription started after the store closed is refused rather than
	// left running against a client that is gone.
	var after error
	for _, err := range store.Watch(t.Context(), iqkvs.WatchOptions{}) {
		after = err
		break
	}
	if !errors.Is(after, iqkvs.ErrClosed) {
		t.Errorf("a subscription on a closed store reports %v", after)
	}
}

// TestAWatchOnACancelledContextEndsWithoutSubscribing is the driver report item 2's
// last clause for this surface.
func TestAWatchOnACancelledContextEndsWithoutSubscribing(t *testing.T) {
	h := newHarness(t, configAnswers, watchSettings())
	store := h.openWatching(t)
	h.warm(t, store.Store)
	recorder := h.record(t)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var failure error
	for _, err := range store.Watch(ctx, iqkvs.WatchOptions{}) {
		failure = err
		break
	}
	if failure == nil {
		t.Fatal("a subscription on a cancelled context reported nothing")
	}
	if !errors.Is(failure, context.Canceled) {
		t.Errorf("the failure is not the cancellation: %v", failure)
	}
	if sent := commandNames(recorder.take()); len(sent) != 0 {
		t.Errorf("a subscription that was cancelled before it started sent %v", sent)
	}
}

// TestASubscriptionNamesTheDatabaseItWatches is the failure a watch cannot
// report, made into one it cannot have.
//
// The database is in the channel name. A store on database three that
// subscribed to database zero's channels would subscribe successfully, receive
// every acknowledgement it expected and then deliver nothing at all, which is
// indistinguishable from a server where nothing is changing. So the channel is
// built from the configuration, and this drives a store on another database and
// reads the pattern that arrived.
func TestASubscriptionNamesTheDatabaseItWatches(t *testing.T) {
	h := newHarness(t, configAnswers, watchSettings())
	cfg := h.config()
	cfg.DB = 3
	store, err := OpenWatching(t.Context(), cfg)
	if err != nil {
		t.Fatalf("opening on another database: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	recorder := h.record(t)
	sub := watchInBackground(t, store, iqkvs.WatchOptions{Prefix: "on-three:"})

	deadline := time.Now().Add(5 * time.Second)
	var pattern string
	for pattern == "" && time.Now().Before(deadline) {
		for _, cmd := range recorder.take() {
			if cmd[0] == "PSUBSCRIBE" && len(cmd) > 1 {
				pattern = cmd[1]
			}
		}
		time.Sleep(time.Millisecond)
	}
	if pattern == "" {
		t.Fatal("no subscription reached the server within five seconds")
	}
	if !strings.HasPrefix(pattern, "__keyspace@3__:") {
		t.Errorf("a store on database three subscribed to %q", pattern)
	}

	// And it delivers from that database rather than from another one.
	if reached := h.server.Publish("__keyspace@0__:on-three:key", watchEventSet); reached != 0 {
		t.Errorf("a notification for database zero reached %d subscribers of database three", reached)
	}
	// The channel prefix is written out here rather than taken from the driver,
	// so that the test and the code cannot be wrong in the same way.
	if event := sub.awaitOn(t, h, "__keyspace@3__:", "on-three:key", watchEventSet); event.Key != "on-three:key" {
		t.Errorf("the subscription delivered %+v", event)
	}
}

// TestASubscriptionThatIsLostIsReEstablishedAndSaysSo is the gap this feed
// cannot close, reported rather than hidden.
//
// Publish and subscribe keeps nothing, so a subscription that was down missed
// whatever happened while it was, and there is no way to ask for it afterwards.
// Re-establishing it quietly would leave a subscriber tracking state with a
// picture that is wrong and no way to know; what arrives instead is the event
// whose whole meaning is that the subscriber has to read the keys again.
func TestASubscriptionThatIsLostIsReEstablishedAndSaysSo(t *testing.T) {
	h := newHarness(t, configAnswers, watchSettings())
	store := h.openWatching(t)
	sub := watchInBackground(t, store, iqkvs.WatchOptions{})
	sub.await(t, h, "before", watchEventSet)

	// The server goes away and comes back on the same address, which is what a
	// restart and a failover both look like from a subscribed connection. The
	// scripted diagnostics do not come back with it, and do not need to: the
	// probe ran at Open and a descriptor is constant for the store's lifetime.
	h.server.Close()
	if err := h.server.Restart(); err != nil {
		t.Fatalf("restarting the server: %v", err)
	}

	resynced := false
	deadline := time.Now().Add(10 * time.Second)
	for !resynced && time.Now().Before(deadline) {
		h.server.Publish("__keyspace@0__:after", watchEventSet)
		select {
		case event, ok := <-sub.events:
			if !ok {
				t.Fatal("the subscription ended rather than being re-established")
			}
			if event.Type == iqkvs.EventResyncRequired {
				resynced = true
			}
		case err := <-sub.errs:
			t.Fatalf("the subscription failed rather than being re-established: %v", err)
		case <-time.After(10 * time.Millisecond):
		}
	}
	if !resynced {
		t.Fatal("a subscription that lost its connection never told its subscriber to resynchronise")
	}
	if metrics := store.WatchMetrics(); metrics.Resubscribes == 0 {
		t.Error("the store counted no re-establishment")
	}

	// And it is a subscription again rather than a loop reporting gaps: what
	// happens after the gap is delivered.
	if event := sub.await(t, h, "after", watchEventSet); event.Key != "after" {
		t.Errorf("the re-established subscription delivered %+v", event)
	}
}

// TestClosingDoesNotWaitForASubscriberThatIsBusy is the other half of what
// Close waits for.
//
// A subscription ends when its consumer stops reading it, and a consumer can be
// anywhere: in a handler, in a queue, waiting on something of their own. Close
// releases the client the subscriptions are holding connections from, so it
// waits for those goroutines; waiting for the consumer as well would mean a
// Close that blocks until somebody else's loop comes round, which is a deadlock
// wearing a tidy name.
func TestClosingDoesNotWaitForASubscriberThatIsBusy(t *testing.T) {
	h := newHarness(t, configAnswers, watchSettings())
	store, err := OpenWatching(t.Context(), h.config())
	if err != nil {
		t.Fatalf("opening: %v", err)
	}

	inside := make(chan struct{})
	release := make(chan struct{})
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		first := true
		for range store.Watch(t.Context(), iqkvs.WatchOptions{}) {
			if first {
				first = false
				close(inside)
				// The consumer is now in the middle of its own work, which is
				// where a real one spends most of its time.
				<-release
			}
		}
	}()
	h.publish(t, "anything", watchEventSet)
	select {
	case <-inside:
	case <-time.After(5 * time.Second):
		t.Fatal("the subscription delivered nothing to be busy with")
	}

	closed := make(chan error, 1)
	go func() { closed <- store.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("closing: %v", err)
		}
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("Close waited for a subscriber that was busy in its own loop")
	}

	close(release)
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Fatal("the subscription did not end after the store closed and the consumer came back")
	}
}
