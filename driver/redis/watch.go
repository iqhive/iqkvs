package redis

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// notifyClasses is what a server's notify-keyspace-events setting publishes.
//
// The setting is a string of flags rather than a boolean, and which flags are
// in it decides what a subscriber can see: without K there is no per-key
// channel to subscribe to at all, without the class of a command nothing is
// published for it, and without x or e an expiry or an eviction happens in
// silence. A driver that read the setting as on or off would advertise a watch
// that never delivered a deletion.
type notifyClasses uint32

// The flags this driver reads. The rest of Redis's classes are about data types
// this driver does not map, so a server that publishes them publishes nothing
// this store would deliver.
const (
	// notifyKeyspace is K, the __keyspace@<db>__ channel, which names the key
	// in the channel and the event in the message. It is the one this driver
	// subscribes to, because a prefix watch is a pattern over key names.
	notifyKeyspace notifyClasses = 1 << iota
	// notifyKeyevent is E, the __keyevent@<db>__ channel, which is the other
	// way round: the event names the channel and the message is the key. This
	// driver does not subscribe to it, and reads it only to report what the
	// server publishes.
	notifyKeyevent
	// notifyGeneric is g, the class carrying DEL, UNLINK, EXPIRE, RENAME and
	// PERSIST, which is where a removal arrives from.
	notifyGeneric
	// notifyString is $, the class carrying SET, SETRANGE, APPEND, GETSET and
	// GETDEL, which is every write this driver makes to a value.
	notifyString
	// notifyExpired is x, the event a key's own expiry produces.
	notifyExpired
	// notifyEvicted is e, the event a key removed to stay within maxmemory
	// produces.
	notifyEvicted
)

// notifyWrites are the classes a watch cannot do without: the writes and the
// removals. A server publishing neither would deliver nothing a caller of this
// store would recognise as a change.
const notifyWrites = notifyGeneric | notifyString

// has reports whether every class in want is published.
func (c notifyClasses) has(want notifyClasses) bool { return c&want == want }

// parseNotifyClasses reads the server's notify-keyspace-events setting.
//
// A is the server's own alias for every class except the two about key misses
// and new keys, which is how most deployments that turn notifications on write
// it, and a driver that matched the flags one by one would read KEA as having
// no string events.
func parseNotifyClasses(setting string) notifyClasses {
	var out notifyClasses
	for _, flag := range setting {
		switch flag {
		case 'K':
			out |= notifyKeyspace
		case 'E':
			out |= notifyKeyevent
		case 'A':
			out |= notifyGeneric | notifyString | notifyExpired | notifyEvicted
		case 'g':
			out |= notifyGeneric
		case '$':
			out |= notifyString
		case 'x':
			out |= notifyExpired
		case 'e':
			out |= notifyEvicted
		}
	}
	return out
}

// notifyState is how much the probe learnt about the setting.
type notifyState uint32

const (
	// notifyUnasked means nothing asked, which is what a store that did not
	// probe reports. Section 4 makes an unprobed fact unknown, and a watch
	// built on an unknown would be a capability advertised on an assumption.
	notifyUnasked notifyState = iota
	// notifyAnswered means the server reported its setting.
	notifyAnswered
	// notifyRefused means the diagnostic was issued and the server would not
	// answer it, which is what an access control list that does not grant
	// CONFIG looks like.
	notifyRefused
	// notifyUnreadable means the diagnostic was issued and failed for some
	// other reason: a proxy that could not forward it, a connection that went
	// away, a bound that ran out. It is a fourth state rather than a second
	// spelling of the third because the advice differs: a refusal is fixed by
	// granting the command and this is fixed by finding out what went wrong,
	// which is what the probe's report is for.
	notifyUnreadable
)

// notifyReadiness is what the probe learnt about keyspace notifications.
//
// Both fields are atomic for the reason the compare-and-swap readiness beside
// it is: [Store.Reprobe] issues the same diagnostic again on a live store, so
// two callers of it write these while a third builds a watch from them.
type notifyReadiness struct {
	state   atomic.Uint32
	classes atomic.Uint32
}

// record stores what one probe learnt.
func (n *notifyReadiness) record(state notifyState, classes notifyClasses) {
	// The classes are written first so that a reader who sees the state has the
	// classes that go with it, rather than the state of this probe beside the
	// classes of the last one.
	n.classes.Store(uint32(classes))
	n.state.Store(uint32(state))
}

// answer is what the last probe learnt.
func (n *notifyReadiness) answer() (notifyState, notifyClasses) {
	state := notifyState(n.state.Load())
	return state, notifyClasses(n.classes.Load())
}

// The refusals a watch is built through, each naming what would fix it.
//
// A store that cannot deliver events is refused at construction rather than
// returned with a Watch that yields nothing, which is the explicit-capability rule: a caller
// whose type assertion succeeds has a subscription, and a caller who cannot
// have one is told why while they can still do something about it.
var (
	errWatchUnprobed = fmt.Errorf(
		"%w: redis: a watch needs the probe to read notify-keyspace-events, and this store did not probe; pass redis.WithProbe(true), or open the store without a watch",
		iqkvs.ErrUnsupported)
	errWatchDenied = fmt.Errorf(
		"%w: redis: a watch needs CONFIG GET notify-keyspace-events to know whether this server publishes keyspace notifications, the probe issued it and this server refused it, so whether a watch would deliver anything is unknown; grant this connection permission to run CONFIG GET, or open the store without a watch",
		iqkvs.ErrUnsupported)
	errWatchUnreadable = fmt.Errorf(
		"%w: redis: a watch needs CONFIG GET notify-keyspace-events, the probe issued it and it failed for a reason that is not a refusal, so whether this server publishes keyspace notifications is unknown; Store.ProbeReport says what the failure was, and a store opened after it is fixed can have a watch",
		iqkvs.ErrUnsupported)
	errWatchNotConfigured = fmt.Errorf(
		"%w: redis: this server's notify-keyspace-events does not publish the keyspace channel with the generic and string events, so nothing would be delivered; set notify-keyspace-events to KEA, or to Kg$xe for the events this driver reads, and open the store again",
		iqkvs.ErrUnsupported)
	errWatchDatabaseUnknown = fmt.Errorf(
		"%w: redis: a watch over a borrowed client needs CLIENT INFO to say which logical database the client is on, because keyspace notifications are published on a channel that names it, and this server did not say; grant this connection permission to run CLIENT INFO, or use redis.OpenWatching, which selects the database itself",
		iqkvs.ErrUnsupported)
	errWatchResumeUnsupported = fmt.Errorf(
		"%w: redis: this watch is best-effort and keeps no history, so there is no version to resume from; subscribe and then read the keys that matter, which is the resynchronisation a best-effort feed asks of a caller",
		iqkvs.ErrUnsupported)
	errWatchSubscriptionLost = fmt.Errorf(
		"%w: redis: the subscription could not be re-established, so no further change will be delivered",
		iqkvs.ErrUnavailable)
)

// WatchMetrics is what one watching store's subscriptions have done.
//
// They are counted at this driver's own seam rather than read from the server,
// because what B-RD-04 measures is the difference between what the backend
// published and what a caller received, and the two numbers have to come from
// the two sides of this driver to be worth comparing.
type WatchMetrics struct {
	// Delivered is how many events were handed to a caller.
	Delivered int64
	// Dropped is how many were discarded because a subscriber was not reading
	// fast enough. Each run of them is reported to that subscriber as one
	// lagged event carrying the count, so a caller sees the loss rather than a
	// gap.
	Dropped int64
	// Resubscribes is how many times a subscription was re-established after
	// the connection carrying it failed. Nothing is delivered while it is
	// down, so this is the number of gaps a subscriber was told to
	// resynchronise across.
	Resubscribes int64
	// ValueReads is how many follow-up reads were made for callers who asked
	// for values, and ValueMisses is how many of those found the key already
	// gone. A notification carries no value, so every value in an event cost
	// one of these, and each of them may have read a value later than the one
	// the event described.
	ValueReads  int64
	ValueMisses int64
}

// watchCounters is the live form of [WatchMetrics].
type watchCounters struct {
	delivered    atomic.Int64
	dropped      atomic.Int64
	resubscribes atomic.Int64
	valueReads   atomic.Int64
	valueMisses  atomic.Int64
}

// snapshot reads the counters. It is not a consistent cut across all of them
// and does not need to be: each is reported on its own.
func (c *watchCounters) snapshot() WatchMetrics {
	return WatchMetrics{
		Delivered:    c.delivered.Load(),
		Dropped:      c.dropped.Load(),
		Resubscribes: c.resubscribes.Load(),
		ValueReads:   c.valueReads.Load(),
		ValueMisses:  c.valueMisses.Load(),
	}
}

// WatchingStore is a [Store] whose backend publishes keyspace notifications.
//
// It is a different type from the store [Open] returns because the capability
// is the server's rather than this driver's: notifications need
// notify-keyspace-events, which an operator sets and the probe reads, so a
// store built against a server that publishes none has no Watch method at all
// rather than one that yields nothing. A caller's type assertion is then the
// truth, which is the explicit-capability rule, and the descriptor and the method set agree,
// which is what the conformance suite checks.
//
// Everything else about it is the store it embeds: the same commands, the same
// descriptor except for the watch, and the same escape hatch.
type WatchingStore struct {
	*Store

	// desc is this store's own descriptor, which is the embedded store's with
	// the watch added. It shadows the embedded field's method rather than
	// mutating it, because a descriptor is constant for a store's lifetime and
	// two stores that differ in a capability are two descriptors.
	desc iqkvs.Descriptor

	// classes is what the probe found the server publishes, which decides what
	// a subscription can ever deliver and is stated in the notes.
	classes notifyClasses

	stats watchCounters

	// live is every subscription this store has open, so that Close ends them.
	// A subscription outliving the store it came from would be a goroutine
	// holding a connection nobody owns.
	live watchRegistry
}

// watchRegistry holds the cancellation of every live subscription.
type watchRegistry struct {
	mu      sync.Mutex
	closed  bool
	next    uint64
	cancels map[uint64]context.CancelFunc
	wg      sync.WaitGroup
}

// add registers a subscription's cancellation and reports whether the store is
// still open. A subscription started against a closing store is refused here
// rather than started and then cancelled.
func (r *watchRegistry) add(cancel context.CancelFunc) (uint64, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return 0, false
	}
	if r.cancels == nil {
		r.cancels = map[uint64]context.CancelFunc{}
	}
	r.next++
	r.cancels[r.next] = cancel
	return r.next, true
}

// remove forgets a subscription that has ended.
func (r *watchRegistry) remove(id uint64) {
	r.mu.Lock()
	delete(r.cancels, id)
	r.mu.Unlock()
}

// start counts one of this driver's own goroutines, and reports whether the
// store is still open for it to run in.
//
// What is counted is deliberately not the caller's loop. A subscription ends
// when the consumer stops reading it, and a consumer can be anywhere: waiting on
// a channel of their own, in a handler, in a queue. Close waits for the
// goroutines this driver started, because those are the ones holding a
// connection to a client Close is about to release; waiting for the consumer as
// well would make Close block on somebody else's code.
func (r *watchRegistry) start() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return false
	}
	r.wg.Add(1)
	return true
}

// finish records one of those goroutines ending.
func (r *watchRegistry) finish() { r.wg.Done() }

// stop cancels every live subscription and waits for this driver's own
// goroutines to end.
func (r *watchRegistry) stop() {
	r.mu.Lock()
	r.closed = true
	cancels := slices.Collect(maps.Values(r.cancels))
	r.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	r.wg.Wait()
}

// OpenWatching opens a store whose changes can be watched.
//
// It owns the client it builds, exactly as [Open] does, and closing the store
// closes it and every subscription taken from it. It refuses rather than
// returning a store with a watch that delivers nothing: keyspace notifications
// need a server setting, the probe reads it, and a server that publishes none,
// or one that would not say, is an error here with the setting named in it.
func OpenWatching(ctx context.Context, cfg Config, opts ...Option) (*WatchingStore, error) {
	store, err := Open(ctx, cfg, opts...)
	if err != nil {
		return nil, err
	}
	watching, err := watchingStoreFor(store)
	if err != nil {
		// The client was built here, so it is released here. A caller who has
		// an error and a store to close has been handed a leak.
		_ = store.Close()
		return nil, err
	}
	return watching, nil
}

// NewWatching builds a watching store over a client the caller created and
// still owns.
//
// Probing is off by default over a borrowed client and a watch is refused
// without it, because whether the server publishes notifications is a claim
// about somebody else's configuration that this driver will not make from a
// default. [WithProbe] asks for the diagnostics anyway.
//
// It also asks the server which logical database the client is on, with CLIENT
// INFO, because a notification's channel names the database and only the server
// can say it. A server that refuses that command refuses the watch.
func NewWatching(ctx context.Context, client rueidis.Client, cfg Config, opts ...Option) (*WatchingStore, error) {
	store, err := New(ctx, client, cfg, opts...)
	if err != nil {
		return nil, err
	}
	watching, err := watchingStoreFor(store)
	if err != nil {
		// The client is the caller's, and Close releases only what was owned,
		// so this closes the store and leaves their client open.
		_ = store.Close()
		return nil, err
	}
	store.database, err = store.askDatabase(ctx)
	if err != nil {
		_ = store.Close()
		return nil, err
	}
	return watching, nil
}

// watchingStoreFor builds the watching shape, or refuses with what would fix
// it.
func watchingStoreFor(s *Store) (*WatchingStore, error) {
	state, classes := s.notify.answer()
	refuse := func(err error) (*WatchingStore, error) {
		return nil, watchRefused(err)
	}
	switch state {
	case notifyUnasked:
		return refuse(errWatchUnprobed)
	case notifyRefused:
		return refuse(errWatchDenied)
	case notifyUnreadable:
		return refuse(errWatchUnreadable)
	case notifyAnswered:
		// The server said what it publishes, and what it publishes is read
		// below: an answer is not yet a yes.
	}
	if !classes.has(notifyKeyspace) || classes&notifyWrites == 0 {
		return refuse(errWatchNotConfigured)
	}

	w := &WatchingStore{Store: s, classes: classes}
	w.desc = w.describe()
	return w, nil
}

// Descriptor returns this store's description of itself, which is the embedded
// store's with the watch in it.
//
// It performs no input or output and returns the same value for the store's
// lifetime. What the server publishes was settled by the probe before this
// store existed, and an operator who changes notify-keyspace-events under a
// running store changes what arrives rather than what this says, which is why
// the notes say what was read and when.
func (w *WatchingStore) Descriptor() iqkvs.Descriptor { return w.desc }

// WatchMetrics reports what this store's subscriptions have delivered and lost.
//
// It is what B-RD-04 records beside the latency, and it is how a caller finds
// out that their consumer is too slow for the rate of change: dropped events
// are reported to the subscriber that lost them as a lagged event, and this is
// the running total across every subscription.
func (w *WatchingStore) WatchMetrics() WatchMetrics { return w.stats.snapshot() }

// Close ends every live subscription and then releases the store.
//
// The order is the only one that works: a subscription holds a connection from
// the client this store may own, so the subscriptions are stopped and waited
// for before the client is closed, and a caller whose Close has returned has no
// goroutine of this driver's left running.
func (w *WatchingStore) Close() error {
	w.live.stop()
	return w.Store.Close()
}

// describe adds the watch to the embedded store's descriptor.
func (w *WatchingStore) describe() iqkvs.Descriptor {
	d := w.Store.Descriptor()
	d.Support = maps.Clone(d.Support)
	d.Notes = slices.Clone(d.Notes)
	if d.Support == nil {
		d.Support = map[iqkvs.Capability]iqkvs.SupportLevel{}
	}

	d.Capabilities |= iqkvs.CapWatch | iqkvs.CapWatchValues
	// The notifications are the server's own mechanism, which is what native
	// means here, and the tier below says what they are worth.
	d.Support[iqkvs.CapWatch] = iqkvs.Native
	// A value is not native: a notification carries none, so a caller who asks
	// for values is paying for a second read that can return a value later
	// than the one the event described.
	d.Support[iqkvs.CapWatchValues] = iqkvs.EmulatedWeak

	d.Watch = iqkvs.WatchDescriptor{
		// Nothing is delivered while the subscription is down, publish and
		// subscribe is fire and forget, and a server under pressure drops
		// messages to a slow subscriber rather than blocking the writer. Every
		// one of those is a change this feed can miss, so best-effort is what
		// it is rather than a caution.
		Tier: iqkvs.WatchBestEffort,
		// A caller can have values, at the cost of the follow-up read above.
		ValueBearing: true,
		// Redis keeps no previous value anywhere a subscriber could read it.
		PrevBearing: false,
		// There is no history at all, so none of it can be discarded: a
		// subscriber that was not listening did not miss events that are
		// somewhere else, it missed events that are nowhere.
		SubjectToCompaction: false,
	}
	d.Implementation += ", watching"
	d.Notes = append(d.Notes, w.watchNotes()...)
	return d
}

// watchNotes are the facts about this feed that no descriptor field carries.
func (w *WatchingStore) watchNotes() []string {
	notes := []string{
		"The watch is keyspace notifications over publish and subscribe, which is best-effort in three ways a caller has to plan for. Nothing is delivered while the subscription is down, and a subscription that is re-established reports a resynchronisation event rather than the changes it missed, because the server kept none of them. A notification carries no value, so WatchOptions.WithValues costs a GET per event that may read a value later than the event described. And a server publishes notifications only where an operator turned them on: this store opened because the probe read notify-keyspace-events and found the keyspace channel with the events this driver reads, and an operator can change that setting while this store runs.",
		"A subscriber that stops reading loses its oldest events rather than holding up a writer, and is told how many it lost in one lagged event. The bound is WatchOptions.Buffer, which is this driver's own ring rather than anything the server knows about, so a loss reported that way happened here and a loss reported nowhere happened at the backend.",
	}
	if !w.classes.has(notifyExpired) {
		notes = append(notes,
			"At Open this server's notify-keyspace-events did not include x, so a key that reaches its expiry is removed in silence: no expiry event is published and none is delivered here. A subscriber that must know when a key expires needs the flag added to the server's configuration.")
	}
	if !w.classes.has(notifyEvicted) {
		notes = append(notes,
			"At Open this server's notify-keyspace-events did not include e, so a key the server evicts to stay within maxmemory is removed in silence. Retention is backend-configured, so that is a key disappearing with nothing said about it in either place.")
	}
	if !w.classes.has(notifyGeneric) {
		notes = append(notes,
			"At Open this server's notify-keyspace-events did not include g, so a deletion publishes nothing and no delete event is delivered. Writes are still published, which makes this a feed that says when a key appears and never when it goes.")
	}
	if !w.classes.has(notifyString) {
		notes = append(notes,
			"At Open this server's notify-keyspace-events did not include the string class, so a write to a value publishes nothing and no put event is delivered. Removals are still published, which makes this a feed that says when a key goes and never when it arrives.")
	}
	if w.shape() == "cluster" {
		notes = append(notes,
			"In a cluster a node publishes only the events for the keys it holds, so a prefix subscription is one subscription per primary and the events from them arrive interleaved in no particular order. A slot that moves while a subscription is open takes its keys to a node this subscription was established against before the move, and the changes to them are delivered by whichever node this driver subscribed to at the time.")
	}
	return notes
}

// probeWatch records what one CONFIG GET said about notifications.
//
// It is separate from reading the setting so that the recording happens on
// every path, including the two that leave the capability unknown: a store
// whose probe was refused must not be able to build a watch, and the only way
// to be sure of that is for the refusal to be written down rather than for the
// absence of a record to be read as a no.
func (s *Store) recordNotifications(state notifyState, setting string) {
	s.notify.record(state, parseNotifyClasses(setting))
}

// notifyChannelPrefix is the channel every keyspace notification for this
// store's database arrives on.
//
// The database is in the channel name, which is why it is built from the
// client's rather than written down: a store on database 3 that
// subscribed to database 0's channels would subscribe successfully and receive
// nothing at all, which is the failure a watch cannot report.
func (s *Store) notifyChannelPrefix() string {
	return "__keyspace@" + itoa(s.databaseNumber()) + "__:"
}

// databaseNumber is the logical database this store's client is on.
//
// It is unsigned because it is a number in a channel name rather than an index:
// the configuration is validated to refuse a negative database before anything
// dials and a server has none, and a negative one here would build a channel
// nothing is published on.
func (s *Store) databaseNumber() uint64 {
	if s.database < 0 {
		return 0
	}
	return uint64(s.database)
}

// askDatabase asks the server which logical database a borrowed client is on.
//
// The client's owner chose it and the client library does not say what they
// chose. A guess of zero would subscribe to channels nothing is published on
// for this store, which looks exactly like a keyspace nobody is writing to, so
// a server that will not answer is a watch that is refused.
func (s *Store) askDatabase(ctx context.Context) (int, error) {
	timeout := s.cfg.HealthTimeout
	if timeout <= 0 {
		timeout = driverutil.DefaultHealthTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	info, err := s.client.Do(ctx, s.client.B().ClientInfo().Build()).ToString()
	if err != nil {
		if _, refused := rueidis.IsRedisErr(err); !refused {
			return 0, s.wrap(iqkvs.OpOpen, err, false, true)
		}
		return 0, watchRefused(fmt.Errorf("%w: %w", errWatchDatabaseUnknown, s.cfg.scrub(err)))
	}
	for field := range strings.FieldsSeq(info) {
		number, named := strings.CutPrefix(field, "db=")
		if !named {
			continue
		}
		if database, err := strconv.Atoi(number); err == nil && database >= 0 {
			return database, nil
		}
	}
	return 0, watchRefused(errWatchDatabaseUnknown)
}

// watchRefused is a watch this server cannot back.
func watchRefused(err error) error {
	return driverutil.Wrap(iqkvs.OpOpen, driverName, err,
		driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever})
}

// keyFromChannel reads the key out of a keyspace channel name, and reports
// whether the channel was one of this store's.
//
// A channel from another database, or a message that is not a keyspace
// notification at all, is not this subscription's: a shared connection or a
// server with both classes turned on can deliver one, and treating its payload
// as a key would yield a key nobody has.
func keyFromChannel(prefix, channel string) (string, bool) {
	key, ok := strings.CutPrefix(channel, prefix)
	return key, ok
}

// Ensure the watching store satisfies what it claims. The list is the shortest
// statement of what this shape adds: a subscription, on top of everything the
// embedded store already implements.
var (
	_ iqkvs.ManagedStore     = (*WatchingStore)(nil)
	_ iqkvs.Watcher          = (*WatchingStore)(nil)
	_ iqkvs.Inspector        = (*WatchingStore)(nil)
	_ driverutil.EscapeHatch = (*WatchingStore)(nil)
)
