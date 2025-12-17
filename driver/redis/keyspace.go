package redis

import (
	"context"
	"errors"
	"iter"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// watchResubscribeDelay is how long a subscription waits before trying again
// after the connection carrying it failed.
//
// It is a wait rather than an immediate retry because the usual reason is that
// the server is not there, and a subscription that reconnected as fast as it
// could would be a client that hammers a server which is already struggling.
const watchResubscribeDelay = 100 * time.Millisecond

// watchResubscribeAttempts is how many consecutive failures end a subscription.
//
// A subscription that has never delivered anything ends on the first failure,
// because its caller is owed the reason while they can still act on it. One
// that has been running ends after this many failures in a row, which is long
// enough to cross a failover and short enough that a subscription to a server
// that is never coming back does not run for ever.
const watchResubscribeAttempts = 8

// Watch yields the changes to this store's keys until ctx is cancelled.
//
// It is best-effort and the descriptor says so, which is the whole of what a
// caller has to plan for. Keyspace notifications arrive over publish and
// subscribe: the server sends each event once to whoever is subscribed at that
// moment and keeps nothing, so a subscription that is down misses everything
// that happened while it was, and a subscriber that has fallen behind this
// driver's own ring loses its oldest events and is told how many in one lagged
// event. Neither loss is a failure of the subscription, and a caller who needs
// every change reads the keys that matter after each event rather than treating
// the feed as a log.
//
// A notification carries the key and the name of the event and no value, so
// [iqkvs.WatchOptions.WithValues] is a GET per event made after the event
// arrived. That read can return a value written after the change the event
// described, and there is no way to ask the server for the value the key had at
// the event: the notification is not a record of a change, it is a message
// saying one happened.
//
// The filtering is the server's where it can be. A subscription with Keys named
// subscribes to those channels, and a prefix subscribes to a pattern over them,
// so a server with many keys changing does not send this client the ones it
// would throw away. Both together are the pattern with the keys filtered here,
// because a channel subscription and a pattern subscription are two
// subscriptions and a message matching both would arrive twice.
func (w *WatchingStore) Watch(ctx context.Context, o iqkvs.WatchOptions) iter.Seq2[iqkvs.Event, error] {
	if err := w.guard(ctx, iqkvs.OpWatch); err != nil {
		return watchFailure(err)
	}
	if !o.FromVersion.IsZero() {
		// Refusing rather than ignoring: a caller who asked to resume from a
		// version and was silently given a subscription that starts now would
		// believe they had seen everything in between.
		return watchFailure(driverutil.Wrap(iqkvs.OpWatch, driverName, errWatchResumeUnsupported,
			driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever}))
	}
	for _, key := range o.Keys {
		if err := w.validateKey(iqkvs.OpWatch, key); err != nil {
			return watchFailure(err)
		}
	}
	// The keys are copied because this subscription reads them for as long as it
	// runs, on a goroutine of its own, and the slice belongs to the caller: a
	// caller who reused theirs after subscribing would be writing to something
	// this driver is reading.
	o.Keys = slices.Clone(o.Keys)

	return func(yield func(iqkvs.Event, error) bool) {
		// The subscription's own context, so that a consumer who stops
		// iterating stops the goroutines behind it. Without it they would
		// outlive the loop, holding a connection nobody owns.
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()

		id, open := w.live.add(cancel)
		if !open {
			yield(iqkvs.Event{}, driverutil.Closed(iqkvs.OpWatch, driverName))
			return
		}
		defer w.live.remove(id)

		nodes, err := w.primaries(ctx, iqkvs.OpWatch)
		if err != nil {
			yield(iqkvs.Event{}, err)
			return
		}

		ring := newEventRing(o.Buffer, &w.stats)
		var running sync.WaitGroup
		for _, node := range nodes {
			if !w.live.start() {
				// The store is closing. Whatever was started already is being
				// cancelled, and the consumer's loop ends below.
				break
			}
			running.Go(func() {
				defer w.live.finish()
				w.subscribe(ctx, node, o, ring)
			})
		}
		// The goroutines are waited for before this returns, so that a caller
		// whose loop has ended has nothing of this driver's still running. Close
		// waits for the same goroutines through the registry, which is how it
		// returns without waiting for the caller's own loop as well.
		defer running.Wait()
		defer cancel()

		w.deliver(ctx, o, ring, yield)
	}
}

// watchFailure is the sequence a refused subscription yields: one error and
// nothing else.
//
// A sequence cannot report an error before iteration begins, so an option this
// store cannot honour is the first and only element, which is the same shape
// the enumerations use for the options they refuse.
func watchFailure(err error) iter.Seq2[iqkvs.Event, error] {
	return func(yield func(iqkvs.Event, error) bool) {
		yield(iqkvs.Event{}, err)
	}
}

// subscribe keeps one node's subscription up until the context ends.
//
// Re-establishing it is not recovery, and the event it pushes says so: the
// server kept nothing while the connection was down, so what a subscriber gets
// after a gap is an instruction to resynchronise rather than the changes they
// missed.
//
// A subscription that cannot be re-established ends the whole thing rather than
// the node it was on. In a cluster that means one unreachable primary ends a
// subscription that the other primaries could still feed, which is deliberate:
// a feed covering two primaries of three delivers everything about some keys and
// nothing about the rest, and says nothing about which is which.
func (w *WatchingStore) subscribe(ctx context.Context, node rueidis.Client, o iqkvs.WatchOptions, ring *eventRing) {
	command := w.subscribeCommand(node, o)
	prefix := w.notifyChannelPrefix()
	// The count is atomic because the handler runs on the connection's own
	// goroutine while this one waits inside Receive, so a plain field written
	// there and read here is a race rather than a tidier spelling.
	var arrived atomic.Uint64
	var delivered bool
	failures := 0

	for ctx.Err() == nil {
		before := arrived.Load()
		err := w.receive(ctx, node, command, func(msg rueidis.PubSubMessage) {
			arrived.Add(1)
			w.push(prefix, o, ring, msg)
		})
		if arrived.Load() > before {
			// Something arrived on this attempt, so whatever ended it ended a
			// subscription that was working rather than one that never was.
			delivered = true
			failures = 0
		}
		switch {
		case ctx.Err() != nil:
			// The caller stopped, which is how a subscription ends normally.
			return
		case err == nil:
			// The server unsubscribed this connection, which nothing here
			// asked for. It is the same gap as a dropped connection.
		case errors.Is(err, rueidis.ErrClosing):
			// The client is going away, which happens when the store is being
			// closed. Whoever is reading is about to stop too.
			ring.finish(nil)
			return
		}

		failures++
		if !delivered || failures >= watchResubscribeAttempts {
			ring.finish(driverutil.Wrap(iqkvs.OpWatch, driverName,
				errorsJoin(errWatchSubscriptionLost, w.cfg.scrub(err)),
				driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff}))
			return
		}

		w.stats.resubscribes.Add(1)
		// The gap is unknown and unrecoverable, which is exactly what this
		// event means: a subscriber tracking state has to read it again.
		ring.push(iqkvs.Event{Type: iqkvs.EventResyncRequired, Time: time.Now()})
		select {
		case <-ctx.Done():
			return
		case <-time.After(watchResubscribeDelay):
		}
	}
}

// receive holds one subscription open on a connection nobody else is using.
//
// A connection of its own rather than the pipelined one, which costs a
// connection per subscription and buys two things worth more than it. A server
// speaking RESP2, and several proxies and emulators whatever they speak, allow
// nothing but subscribe, unsubscribe and ping on a connection that has
// subscribed, so a driver that shared the command connection would work against
// some deployments and refuse ordinary reads against others. And a burst of
// notifications is then read by the connection that is also carrying command
// replies, so a subscription becomes something the rest of the store waits
// behind.
//
// The connection comes from the same pool the transaction takes one from, which
// Config.PoolSize sizes, and it is released when this returns, including on the
// path where the subscription is being re-established.
func (w *WatchingStore) receive(
	ctx context.Context, node rueidis.Client, command rueidis.Completed, fn func(rueidis.PubSubMessage),
) error {
	dedicated, release := node.Dedicate()
	defer release()
	return dedicated.Receive(ctx, command, fn)
}

// errorsJoin puts the reason beside the sentinel without losing either.
//
// The sentinel is what a caller matches on and the server's error is what an
// operator reads, and a subscription that failed for a reason nobody can see is
// a subscription nobody can fix.
func errorsJoin(sentinel, reason error) error {
	if reason == nil {
		return sentinel
	}
	return errors.Join(sentinel, reason)
}

// subscribeCommand is the subscription one node is asked for.
//
// Named keys become channel subscriptions, which is the narrowest thing the
// server can be asked for, and everything else becomes a pattern over the
// keyspace channel. The prefix is escaped, because a key may contain the
// characters a glob reads as syntax and a subscription to the wrong pattern is
// one that quietly delivers the wrong keys.
func (w *WatchingStore) subscribeCommand(node rueidis.Client, o iqkvs.WatchOptions) rueidis.Completed {
	prefix := w.notifyChannelPrefix()
	if len(o.Keys) > 0 && o.Prefix == "" {
		channels := make([]string, 0, len(o.Keys))
		for _, key := range o.Keys {
			channels = append(channels, prefix+key)
		}
		return node.B().Subscribe().Channel(channels...).Build()
	}
	return node.B().Psubscribe().Pattern(prefix + matchPattern(o.Prefix)).Build()
}

// push turns one message into an event and offers it to the subscriber.
//
// It runs on the connection's own goroutine, so it does not read, wait or
// allocate more than it has to: a handler that blocked here would stop the
// connection reading, which is how a watch comes to hold up everything else on
// the same client.
func (w *WatchingStore) push(prefix string, o iqkvs.WatchOptions, ring *eventRing, msg rueidis.PubSubMessage) {
	key, ok := keyFromChannel(prefix, msg.Channel)
	if !ok {
		// A message from another database or another mechanism. Reading its
		// payload as a key would yield a key nobody has.
		return
	}
	if !watchWants(o, key) {
		return
	}
	kind, ok := eventTypeOf(msg.Message)
	if !ok {
		// An event this driver has no portable type for, which is every event
		// about a data type it does not map and the two that describe a key's
		// expiry being set rather than its value changing. Delivering one as a
		// put would tell a caller the value changed when it did not.
		return
	}
	ring.push(iqkvs.Event{Type: kind, Key: key, Time: time.Now()})
}

// watchWants reports whether this subscription asked for this key.
//
// The server filters by pattern or by channel, and this is the half it cannot
// do: a subscription with both a prefix and named keys is a pattern
// subscription with the keys applied here, because subscribing to both would
// deliver a key matching both of them twice.
func watchWants(o iqkvs.WatchOptions, key string) bool {
	if o.Prefix != "" && !strings.HasPrefix(key, o.Prefix) {
		return false
	}
	if len(o.Keys) > 0 && !slices.Contains(o.Keys, key) {
		return false
	}
	return true
}

// eventTypeOf maps the name Redis publishes to the portable event type.
//
// The names are the commands rather than the outcomes, which is why this is a
// list rather than a switch on three things: a value is replaced by SET, by
// SETRANGE, by APPEND, by GETSET, by a restore and by the second half of a
// rename, and a caller who asked what happened to their key wants one answer
// for all of them.
//
// What is deliberately not here is as important. An expiry being set on a key
// publishes "expire", and a persist publishes "persist"; neither changes the
// value, and the portable model has no event for a change to a key's expiry, so
// delivering one as a put would say the value changed when it did not. A miss
// and a new-key event are not published unless an operator asked for classes
// this driver does not read, and nothing this store does with a value produces
// any other name.
func eventTypeOf(event string) (iqkvs.EventType, bool) {
	switch event {
	case "set", "setrange", "append", "getset", "incrby", "incrbyfloat", "decrby",
		"restore", "rename_to", "copy_to", "move_to":
		return iqkvs.EventPut, true
	case "del", "unlink", "getdel", "rename_from", "move_from":
		return iqkvs.EventDelete, true
	case "expired":
		return iqkvs.EventExpire, true
	case "evicted":
		return iqkvs.EventEvict, true
	default:
		return 0, false
	}
}

// deliver hands the subscriber what the subscriptions collected, until the
// caller stops or the subscription ends.
func (w *WatchingStore) deliver(
	ctx context.Context, o iqkvs.WatchOptions, ring *eventRing, yield func(iqkvs.Event, error) bool,
) {
	for {
		event, ok, err := ring.take(ctx)
		switch {
		case err != nil:
			yield(iqkvs.Event{}, err)
			return
		case !ok:
			return
		}
		if o.WithValues && event.Type == iqkvs.EventPut {
			event.Value = w.valueFor(ctx, event.Key)
		}
		w.stats.delivered.Add(1)
		if !yield(event, nil) {
			return
		}
	}
}

// valueFor reads the value an event's key holds now.
//
// Now rather than then, and the difference is the point: the notification says
// a key changed and carries nothing of what it changed to, so this is a read
// that races every other writer. A key already gone by the time this runs
// yields no value rather than an empty one, because an empty value is a value
// and a caller would act on it.
func (w *WatchingStore) valueFor(ctx context.Context, key string) []byte {
	w.stats.valueReads.Add(1)
	// The client's own GET rather than the store's, so that a store with
	// client-side caching on does not answer a watch with a value it cached
	// before the event arrived.
	value, err := w.client.Do(ctx, w.client.B().Get().Key(key).Build()).ToString()
	if err != nil {
		w.stats.valueMisses.Add(1)
		return nil
	}
	return []byte(value)
}

// eventRing is one subscriber's bounded buffer.
//
// Bounded, and dropping the oldest when it is full, because the alternatives
// are worse in ways this repository has already decided about: an unbounded
// buffer turns a slow consumer into unbounded memory, and blocking the producer
// turns an observability feature into an outage on somebody else's write path.
// What makes dropping acceptable is that the subscriber is told: a run of drops
// is reported as one lagged event carrying how many, so a consumer sees a gap
// rather than a silence.
type eventRing struct {
	mu sync.Mutex
	// events is the buffer, head is where the oldest of them is and held is how
	// many there are. It is a ring rather than a queue that shifts, because
	// both of the things this does are on a path that runs once per event: a
	// buffer that moved its contents along on every push and every take would
	// spend the run copying, and the subscriber it hurts most is the one that
	// is already behind.
	events   []iqkvs.Event
	head     int
	held     int
	wake     chan struct{}
	dropped  uint64
	err      error
	done     bool
	counters *watchCounters
}

// newEventRing builds a subscriber's buffer of the size the options asked for.
func newEventRing(buffer int, counters *watchCounters) *eventRing {
	if buffer <= 0 {
		buffer = iqkvs.DefaultWatchBuffer
	}
	return &eventRing{
		events:   make([]iqkvs.Event, buffer),
		wake:     make(chan struct{}, 1),
		counters: counters,
	}
}

// push adds an event, dropping the oldest when the buffer is full.
func (r *eventRing) push(event iqkvs.Event) {
	r.mu.Lock()
	if r.done {
		r.mu.Unlock()
		return
	}
	if r.held == len(r.events) {
		// The oldest goes, which is the choice the portable contract makes:
		// the newest events are the ones a subscriber can still act on.
		r.head = (r.head + 1) % len(r.events)
		r.held--
		r.dropped++
		if r.counters != nil {
			r.counters.dropped.Add(1)
		}
	}
	r.events[(r.head+r.held)%len(r.events)] = event
	r.held++
	r.mu.Unlock()
	r.signal()
}

// finish ends the subscription, with the error that ended it or without one.
func (r *eventRing) finish(err error) {
	r.mu.Lock()
	if !r.done {
		r.done = true
		r.err = err
	}
	r.mu.Unlock()
	r.signal()
}

// signal wakes the consumer without waiting for it, so that a producer is never
// held up by a subscriber that is not reading.
func (r *eventRing) signal() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// take returns the next event, the error that ended the subscription, or false
// when there is nothing more to come.
//
// A run of dropped events comes out first as one lagged event, because a
// consumer that is told about the loss after the events that followed it would
// have to work out where the gap was.
func (r *eventRing) take(ctx context.Context) (iqkvs.Event, bool, error) {
	for {
		r.mu.Lock()
		if r.dropped > 0 {
			lost := r.dropped
			r.dropped = 0
			r.mu.Unlock()
			return iqkvs.Event{Type: iqkvs.EventLagged, Dropped: lost, Time: time.Now()}, true, nil
		}
		if r.held > 0 {
			event := r.events[r.head]
			// The slot is cleared so that a value a subscriber has been given
			// is not held by this buffer as well until the ring comes round.
			r.events[r.head] = iqkvs.Event{}
			r.head = (r.head + 1) % len(r.events)
			r.held--
			r.mu.Unlock()
			return event, true, nil
		}
		done, err := r.done, r.err
		r.mu.Unlock()
		if done {
			if err != nil {
				return iqkvs.Event{}, false, err
			}
			return iqkvs.Event{}, false, nil
		}

		select {
		case <-ctx.Done():
			return iqkvs.Event{}, false, nil
		case <-r.wake:
		}
	}
}
