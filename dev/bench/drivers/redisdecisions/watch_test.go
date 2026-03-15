package redisdecisions

import (
	"bytes"
	"context"
	"errors"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dev/bench/harness"
	"github.com/iqhive/iqkvs/driver/redis"
)

// Redis watch delivery, the suite criterion 39 is measured with.
//
// criterion 39 is which of two sources a watch is built on, and the two are not two
// implementations of one thing. Keyspace notifications are a feed: the server
// publishes a message for every change under a pattern, to whoever is
// subscribed, whether or not they have ever read the key. RESP3 client tracking
// is a cache invalidation: the server tells this connection that something it
// cached is no longer good, and says nothing at all about a key this connection
// never read. The first can answer a prefix subscription and the second cannot,
// which is why this driver's watch is the first and why its documentation says
// so; what this suite adds is the measurement beside the argument.
//
// Neither is presented as what a revisioned watch does. A notification carries
// no value and arrives over publish and subscribe, so nothing is delivered while
// the subscription is down and a caller who asked for values pays a follow-up
// read that may return a later value than the event described; an invalidation
// carries no type, so a caller cannot tell a write from a removal from an
// eviction. Both are best-effort, both are labelled so, and the cells report
// loss rather than assuming there is none.
//
// The ground truth is recorded in the key rather than in memory. Each published
// key carries the instant it was published, so the latency a consumer computes
// is the difference between what the server handed back and what this process
// wrote, and there is no slice for a publisher and a consumer to share. That is
// not only tidier: a shared record would need synchronisation that the
// measurement would then include.

// The two sources criterion 39 compares, named as the driver's documentation names
// them.
const (
	watchFeed     = "notifications"
	watchTracking = "tracking"
)

// The conditions each source is measured under.
//
// They are different words for the two sources because the two sources lose a
// change for different reasons, and one axis of words that fitted both would be
// a name that fitted neither. A feed loses a change when the subscriber is
// slower than the rate of change and its buffer overruns. An invalidation is
// never sent at all for a key this connection has not read, which is not a
// consumer falling behind but a source with nothing to say.
const (
	watchKeepsUp     = "consumer-keeps-up"
	watchFallsBehind = "consumer-falls-behind"
	watchCached      = "key-is-cached"
	watchUncached    = "key-is-not-cached"
)

// The buffers the two feed cells subscribe with.
//
// One is large enough that a consumer keeping up never loses anything, and one
// is small enough that the same rate overruns it. A run of only the first would
// report a latency and say nothing about loss, and a run of only the second
// would report loss and no latency worth having.
const (
	watchAmpleBuffer = 4096
	watchTightBuffer = 8
)

// watchSlowFactor is how much slower the falling-behind consumer is than the
// publisher, and watchSlowFloor is the least it spends on an event.
//
// A multiple of the publisher's own pace rather than a constant, and the
// difference is what decides whether this cell measures what it is named for. A
// constant has to be larger than whatever a publish costs on the machine the
// cell is running on, and under the race detector with eight packages running
// at once a publish costs more than the two hundred microseconds a constant
// chosen on an idle machine allowed: the consumer kept up, the ring dropped
// nothing, and the cell published the other condition's row wearing this one's
// name. The publish instants are carried in the keys, so the consumer reads the
// publisher's pace out of the events it is handed and is slower than it by
// construction.
//
// Slower than the publisher is not yet slower than the changes reach it, and it
// is the second that overruns a buffer. Whatever stands between the two, here
// the server's publishing and this driver's reading, can hand the changes over
// more slowly than the publisher made them, and on a busy runner it did: the
// consumer slept less between changes than they took to arrive, the ring never
// held more than it could, and the cell was the other condition's row again.
// So the pace is where the consumer starts, and [watchAwaitOverrun] is what
// makes it fall behind when the pace alone did not.
//
// The floor is for the first event, which has no predecessor to be paced
// against, and for a publisher fast enough that two publishes share a clock
// tick.
const (
	watchSlowFactor = 4
	watchSlowFloor  = 200 * time.Microsecond
)

// watchSlowEvents is how many events the falling-behind consumer is slow for.
//
// One more than the buffer it subscribed with, which is what it takes to
// overrun it, and no more than that, so the cell's own cost stays proportional
// to the publisher's rather than growing with however slow the machine is. The
// consumer that has fallen behind has fallen behind; what it does afterwards
// changes the latency it reports and not the loss it is named for. One that has
// not fallen behind by then stops reading until it has; see
// [watchAwaitOverrun].
const watchSlowEvents = watchTightBuffer + 1

// watchDrain is how long a feed cell waits after its last publish for the events
// still in flight.
//
// A subscription is asynchronous, so the last few events are somewhere between
// the server and this process when the loop ends, and counting them as lost
// would report a loss this driver did not cause. It is bounded because the whole
// point of the count is that some events really are lost, and a wait for all of
// them would never end.
//
// That is true of the pinned server and not of the in-process one, which
// publishes every write it is sent, so a run that holds no budget waits for
// every change instead; see [budgets.drain].
const watchDrain = 250 * time.Millisecond

// watchValueLen is the size of the values the cells write.
//
// It is small on purpose. A notification carries no value, so the size of the
// value changes what the publish costs and nothing about what the event costs,
// and a large one would put the publisher's own transfer inside a figure about
// delivery.
const watchValueLen = 64

// The bounds of the tracking cell.
//
// The cache is given a lifetime far longer than one iteration, so that a value
// that stops being stale stopped because the server said so and not because the
// entry expired; and the wait for that is bounded well inside the cell budget,
// so that a server which is not telling this connection anything fails the cell
// rather than hanging it.
const (
	watchCacheTTL   = 30 * time.Second
	watchStaleBound = 500 * time.Millisecond
)

// watchBestEffortNote is what every cell of this suite logs about its own
// figure.
const watchBestEffortNote = "both sources are best-effort and neither is presented as a revisioned watch: a notification is lost while the " +
	"subscription is down and carries no value, and an invalidation carries no type and is never sent for a key this connection has not read"

// watchParams is one cell of Redis watch delivery.
type watchParams struct {
	// Source is which of criterion 39's two the cell measures.
	Source string
	// Condition is what the cell puts that source under.
	Condition string
}

// Name is the cell's name as go test prints it.
func (p watchParams) Name() string { return "source=" + p.Source + "/condition=" + p.Condition }

// Buffer is what a feed cell subscribes with.
func (p watchParams) Buffer() int {
	if p.Condition == watchFallsBehind {
		return watchTightBuffer
	}
	return watchAmpleBuffer
}

// watchCells returns every cell of Redis watch delivery, in the order the benchmark runs
// them.
func watchCells() []watchParams {
	return []watchParams{
		{Source: watchFeed, Condition: watchKeepsUp},
		{Source: watchFeed, Condition: watchFallsBehind},
		{Source: watchTracking, Condition: watchCached},
		{Source: watchTracking, Condition: watchUncached},
	}
}

// BenchmarkRedisWatchSource is Redis watch delivery.
func BenchmarkRedisWatchSource(b *testing.B) {
	for _, p := range watchCells() {
		b.Run(p.Name(), func(b *testing.B) {
			b.Log(watchBestEffortNote)
			if p.Source == watchTracking {
				benchmarkWatchTracking(b, benchAddress(b), p)
				return
			}
			benchmarkWatchFeed(b, benchAddress(b), p, campaignBudgets)
		})
	}
}

// watchCounts is what one feed cell's consumer saw, read after it has stopped.
//
// The fields below the first three are written by the consumer goroutine alone
// and read once it has finished, so nothing else here is shared while anything
// is running.
type watchCounts struct {
	// accounted is how many events the consumer has been handed or been told
	// were dropped, which the drain reads while it runs: a run that holds no
	// budget drains until it covers what was published.
	accounted atomic.Int64
	// published is how many changes the publisher made, and finished says it
	// has made all it will; the consumer reads them while it waits for its
	// buffer to overrun, because once too few changes are left to overrun it
	// the wait can end no other way. See [watchAwaitOverrun].
	published atomic.Int64
	finished  atomic.Bool
	// delivered is how many of this cell's own events reached the caller.
	delivered int
	// dropped is how many this driver's ring discarded, which is the sum of
	// the counts on the lagged events a subscriber was told about.
	dropped uint64
	// latency is the sum of the delays of the delivered events.
	latency time.Duration
	// failed is why the subscription ended, when it ended by itself.
	failed error
}

// benchmarkWatchFeed runs one of the keyspace-notification cells, holding it to
// the wall clock the budgets given say; see [budgets].
//
// The subscription is established inside the setup rather than beside the loop,
// and the setup does not return until the server has delivered a change through
// it. A subscription is asynchronous in both directions: a consumer that had
// merely been started would miss whatever was published before the server saw
// its subscribe, and every one of those would be counted as a loss at the
// backend. That would be a figure about this cell's own start-up wearing the
// name of the thing the suite exists to measure.
func benchmarkWatchFeed(b *testing.B, addr string, p watchParams, h budgets) {
	var (
		store  *redis.WatchingStore
		prefix string
	)
	ctx, cancel := context.WithCancel(context.WithoutCancel(b.Context()))
	defer cancel()

	var counts watchCounts
	ready := make(chan struct{})
	consuming := make(chan struct{})
	h.setupOnce(b, p.Name(), func() {
		store = watchOpen(b, addr)
		prefix = benchPrefix("watch", p.Name())
		go func() {
			defer close(consuming)
			watchConsume(ctx, store, p, prefix, ready, &counts)
		}()
		watchAwaitSubscription(ctx, b, store, prefix, ready, h.handshake())
	})
	b.Cleanup(func() { benchSweep(b, store.Store, prefix) })

	value := bytes.Repeat([]byte("v"), watchValueLen)
	published := 0
	b.ReportAllocs()
	for b.Loop() {
		key := watchKey(prefix, published)
		published++
		if err := store.Set(ctx, key, value); err != nil {
			b.Fatalf("publishing a change: %v", err)
		}
	}
	b.StopTimer()
	counts.published.Store(int64(published))
	counts.finished.Store(true)

	// The events still between the server and this process when the loop ended
	// are not lost, so the subscription is given a bounded moment to hand them
	// over before it is cancelled. What has not arrived by then is counted as
	// lost, which is the one figure below that the length of this wait decides,
	// in a campaign; a run against the in-process server waits for all of them.
	h.drain(b, &counts, published, consuming)
	cancel()
	<-consuming

	if counts.failed != nil {
		b.Fatalf("the subscription ended before the cell did: %v", counts.failed)
	}
	watchReportFeed(b, store, &counts, published)
}

// handshake is how long a feed cell waits for its subscription to deliver
// anything: the bound a campaign holds the pinned server to, and otherwise the
// patience a run that holds no budget has with an emulator it knows publishes.
func (h budgets) handshake() time.Duration {
	if h == campaignBudgets {
		return watchReadyBound
	}
	return wiringPatience
}

// drain waits for the events still in flight when a feed cell's loop ended.
//
// A campaign waits the drain its registration declares and counts what has not
// arrived by then as lost, because a real server can lose a change and the cell
// is there to say how often. The in-process server loses none: it publishes a
// notification for every write it is sent. So a run that holds no budget waits
// until every change it published has been handed over or reported dropped, and
// a run that reaches [wiringPatience] first fails, because on that server a
// change that never arrived is a broken wiring rather than a loss. Waiting the
// campaign's drain there made the count depend on how busy the runner was. It
// stops waiting as well when the consumer has stopped by itself, because what
// ended the subscription is then the failure the cell reports.
func (h budgets) drain(b *testing.B, counts *watchCounts, published int, stopped <-chan struct{}) {
	b.Helper()
	if h == campaignBudgets {
		time.Sleep(watchDrain)
		return
	}
	deadline := time.Now().Add(wiringPatience)
	for counts.accounted.Load() < int64(published) {
		select {
		case <-stopped:
			return
		case <-time.After(watchReadyPoll):
		}
		if time.Now().After(deadline) {
			b.Errorf("the subscription accounted for %d of the %d changes this cell published within %v, and the in-process "+
				"server publishes a notification for every write", counts.accounted.Load(), published, wiringPatience)
			return
		}
	}
}

// watchConsume reads the subscription until it is cancelled, recording what
// arrived and what it was told was lost.
//
// It closes ready on the first change it sees for the key the setup publishes,
// which is how the setup knows the server has the subscription. That key is not
// one of the cell's own, so it is not counted: [watchPublishedAt] cannot read a
// publish instant out of it and refuses it, which is the same refusal any key
// under this prefix that this cell did not write would get.
func watchConsume(
	ctx context.Context, store *redis.WatchingStore, p watchParams, prefix string,
	ready chan<- struct{}, counts *watchCounts,
) {
	signalled := false
	var previous time.Time
	slowed := 0
	for event, err := range store.Watch(ctx, iqkvs.WatchOptions{Prefix: prefix, Buffer: p.Buffer()}) {
		at := time.Now()
		if err != nil {
			if !errors.Is(err, context.Canceled) {
				counts.failed = err
			}
			return
		}
		if !signalled && event.Key == watchReadyKey(prefix) {
			signalled = true
			close(ready)
			continue
		}
		switch event.Type {
		case iqkvs.EventLagged:
			// A drop this driver made is one the subscriber was told about,
			// which is the half of the loss that belongs to this library.
			counts.dropped += event.Dropped
			counts.accounted.Add(int64(event.Dropped))
			continue
		case iqkvs.EventPut:
		default:
			continue
		}
		sent, ok := watchPublishedAt(prefix, event.Key)
		if !ok {
			continue
		}
		counts.latency += at.Sub(sent)
		counts.delivered++
		counts.accounted.Add(1)
		if p.Condition == watchFallsBehind && slowed < watchSlowEvents {
			slowed++
			time.Sleep(watchSlowerThan(previous, sent))
			if slowed == watchSlowEvents {
				watchAwaitOverrun(ctx, store, counts, p.Buffer())
			}
		}
		previous = sent
	}
}

// watchSlowerThan returns a step that makes this consumer slower than the
// publisher was between these two events.
//
// Measured on the machine the cell is running on rather than assumed, which is
// the whole point: what has to overrun is a buffer of eight, and whether a
// constant overruns it depends on what a publish costs here and now.
func watchSlowerThan(previous, sent time.Time) time.Duration {
	if previous.IsZero() {
		return watchSlowFloor
	}
	pace := sent.Sub(previous)
	if pace <= 0 {
		return watchSlowFloor
	}
	return max(watchSlowFloor, watchSlowFactor*pace)
}

// watchAwaitOverrun stops a falling-behind consumer that has been slow for every
// event of its slow phase and has still not overrun its buffer, until it has.
//
// The slow phase is paced against the publisher, and what overruns a buffer is
// the rate the changes arrive, which is the publisher's only when nothing
// between them is slower than both. When something is, the consumer kept up,
// this driver's ring dropped nothing, and the row a cell named for a consumer
// that falls behind would publish is the row of one that kept up. A consumer
// that has stopped reading falls behind by construction: once the ring holds
// what it was given room for, the next change to arrive drops the oldest. The
// ring is read for that through the store's own count of what it dropped, and a
// cell opens a store of its own, so the count is this consumer's.
//
// Where the pace did overrun the ring, as it does on most runs, the count is
// already above nought and this returns at once, so the cell is the one it was.
// It also returns when the publisher has finished and no more changes are still
// to come than the buffer holds, because then nothing can overrun it: that is a
// consumer that subscribed with a buffer too large for the cell to fill, which
// is the wiring the in-process checks are there to fail, and it fails them at
// once as a consumer that lost nothing rather than after a wait that names
// nothing. And it returns when the subscription is cancelled, which is what
// ends a cell whose changes stopped arriving before the ring overran; that
// cell's row shows them as lost rather than dropped.
//
// It runs on the consumer goroutine, which is the one that counts what was
// delivered, so that count is read here without anything shared.
func watchAwaitOverrun(ctx context.Context, store *redis.WatchingStore, counts *watchCounts, buffer int) {
	for store.WatchMetrics().Dropped == 0 {
		if counts.finished.Load() && counts.published.Load()-int64(counts.delivered) <= int64(buffer) {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(watchReadyPoll):
		}
	}
}

// watchReportFeed states what the cell measured.
//
// The two kinds of loss are reported apart, because they are two different
// things and a single figure would hide the one this library is answerable for.
// A drop this driver made was reported to the subscriber in a lagged event
// carrying the count, and it means the consumer was slower than the rate of
// change. A loss at the backend is one nobody was told about: a server whose
// output buffer for a subscriber overflows disconnects it, and the events
// between that and the resubscription are gone with nothing said. The second is
// computed as what was published less what arrived and less what this driver
// admitted dropping, so the bounded drain above is inside it, and it is reported
// as a figure that cannot be negative because a drain that caught everything is
// not a negative loss.
func watchReportFeed(b *testing.B, store *redis.WatchingStore, counts *watchCounts, published int) {
	b.Helper()
	if published == 0 {
		return
	}
	if counts.delivered > 0 {
		b.ReportMetric(float64(counts.latency.Nanoseconds())/float64(counts.delivered), "event-ns")
	}
	lost := max(published-counts.delivered-int(counts.dropped), 0)
	b.ReportMetric(float64(counts.delivered)/float64(published), "delivered/pub")
	b.ReportMetric(float64(counts.dropped)/float64(published), "ring-dropped/pub")
	b.ReportMetric(float64(lost)/float64(published), "backend-lost/pub")
	b.ReportMetric(float64(store.WatchMetrics().Resubscribes), "resubscribes")
}

// watchReadyKey is the key the setup publishes until the subscription delivers
// it, which is how a cell knows the server has its subscription before the loop
// starts.
func watchReadyKey(prefix string) string { return prefix + "ready" }

// The bounds of that handshake: how often the setup publishes again, and how
// long a campaign waits altogether.
//
// The wait is well inside the budget the guard allows one setup of a cell that
// prepares once, because a subscription to the pinned server that has not
// delivered anything in this long is a server that is publishing nothing rather
// than one that is slow, and the cell says so rather than going on to report a
// total loss. The in-process server is known to publish, so a run against it
// that holds no budget waits [wiringPatience] instead; see [budgets.handshake].
const (
	watchReadyPoll  = 5 * time.Millisecond
	watchReadyBound = time.Second
)

// watchAwaitSubscription publishes a change until the consumer sees one, or
// until the bound given has passed.
//
// Publishing repeatedly rather than once, because the subscribe and the publish
// race: a single change written before the server registered the subscription
// would be delivered to nobody and this would wait for the whole bound on a
// subscription that was working.
func watchAwaitSubscription(
	ctx context.Context, b *testing.B, store *redis.WatchingStore, prefix string, ready <-chan struct{}, bound time.Duration,
) {
	b.Helper()
	deadline := time.Now().Add(bound)
	for {
		if err := store.Set(ctx, watchReadyKey(prefix), []byte("r")); err != nil {
			b.Fatalf("publishing the change that establishes the subscription: %v", err)
		}
		select {
		case <-ready:
			return
		case <-time.After(watchReadyPoll):
		}
		if time.Now().After(deadline) {
			b.Fatalf("the subscription delivered nothing within %v, so this server is publishing no keyspace notification for a write; "+
				"check notify-keyspace-events on the %s service", bound, benchBackend)
		}
	}
}

// watchKey names one published change and carries the instant it was published.
//
// The instant is in the key because the key is what the server hands back: a
// notification carries no value, so anything the consumer is to know about the
// publish has to be in the name or has to be shared memory, and shared memory
// between the publisher and the consumer would need synchronisation this cell
// would then be timing. The sequence number is there so that two changes in one
// nanosecond are two keys.
func watchKey(prefix string, seq int) string {
	return prefix + strconv.FormatInt(time.Now().UnixNano(), 10) + "-" + strconv.Itoa(seq)
}

// watchPublishedAt recovers the publish instant from a key, and reports whether
// the key is one of this cell's.
//
// A key that is not is ignored rather than counted, because the prefix belongs
// to this cell and anything else under it came from somewhere this cell cannot
// account for.
func watchPublishedAt(prefix, key string) (time.Time, bool) {
	rest, ok := strings.CutPrefix(key, prefix)
	if !ok {
		return time.Time{}, false
	}
	nanos, _, ok := strings.Cut(rest, "-")
	if !ok {
		return time.Time{}, false
	}
	at, err := strconv.ParseInt(nanos, 10, 64)
	if err != nil {
		return time.Time{}, false
	}
	return time.Unix(0, at), true
}

// watchOpen opens a watching store, or skips the cell when this server publishes
// no notifications.
//
// The capability is the server's rather than this driver's: it needs
// notify-keyspace-events set, the probe reads it, and a store built against a
// server that publishes none has no watch at all rather than one that yields
// nothing. A cell that failed on such a server would be failing a run over
// somebody else's configuration, so it records the source as unmeasured on this
// server and names the setting.
func watchOpen(b *testing.B, addr string) *redis.WatchingStore {
	b.Helper()
	store, err := redis.OpenWatching(context.WithoutCancel(b.Context()), benchConfig(addr))
	if err != nil {
		if errors.Is(err, iqkvs.ErrUnsupported) {
			b.Skipf("the %s service publishes no keyspace notifications this driver can subscribe to, so the feed is unmeasured here: %v",
				benchBackend, err)
		}
		b.Fatalf("opening a watching store against the %s service: %v", benchBackend, err)
	}
	b.Cleanup(func() {
		if err := store.Close(); err != nil {
			b.Errorf("closing the watching store: %v", err)
		}
	})
	return store
}

// benchmarkWatchTracking runs one of the client-tracking cells.
//
// What it measures is not an event latency and is not offered as one. Tracking
// tells this connection that something it cached is no longer good, so the
// observable is the staleness window: the time between another client's write
// and the moment a read here stops answering from the value this connection had.
// A caller cannot subscribe to that, which is the finding rather than a
// shortcoming of the measurement, and it is why the figure is reported under a
// name of its own.
func benchmarkWatchTracking(b *testing.B, addr string, p watchParams) {
	cached := p.Condition == watchCached

	var (
		reader *redis.Store
		writer *redis.Store
		prefix string
	)
	harness.SetupOnceNamed(b, p.Name(), func() {
		reader = benchOpen(b, addr, redis.WithClientSideCache(watchCacheTTL))
		// A second store, so that the write comes from a connection other than
		// the one holding the cache. A write through the reader's own client
		// would invalidate the entry locally and would time the client library
		// talking to itself.
		writer = benchOpen(b, addr)
		prefix = benchPrefix("tracking", p.Name())
	})
	b.Cleanup(func() { benchSweep(b, writer, prefix) })
	b.Log(watchTrackingNote(p))

	ctx := b.Context()
	before := []byte("before")
	after := []byte("after")
	window := time.Duration(0)
	seq, observed, fromTheCache := 0, 0, 0
	b.ReportAllocs()
	for b.Loop() {
		key := prefix + strconv.Itoa(seq)
		seq++
		if cached {
			if err := writer.Set(ctx, key, before); err != nil {
				b.Fatalf("seeding the key the reader caches: %v", err)
			}
			if _, _, err := reader.Get(ctx, key); err != nil {
				b.Fatalf("caching the key: %v", err)
			}
		}
		if err := writer.Set(ctx, key, after); err != nil {
			b.Fatalf("changing the key from another connection: %v", err)
		}
		// The window is timed from here rather than from before the write,
		// because the change is applied by the time the write has been
		// answered and what is being measured is how long after that this
		// connection was still answering with what it had.
		took, stale, err := watchUntilFresh(ctx, reader, key, after)
		if err != nil {
			b.Fatalf("waiting for %s to answer with the change: %v", key, err)
		}
		window += took
		fromTheCache += stale
		observed++
	}
	b.StopTimer()
	if err := watchTrackingEvidence(p, fromTheCache, observed); err != nil {
		b.Error(err)
	}
	if observed > 0 {
		b.ReportMetric(float64(window.Nanoseconds())/float64(observed), watchTrackingMetric(p))
		b.ReportMetric(float64(fromTheCache)/float64(observed), "cached-reads/op")
	}
}

// watchTrackingMetric names the figure each tracking cell reports for what it
// is, since the two conditions do not measure one quantity.
//
// The cached cell times a staleness window: another client has written, and the
// figure is how long this connection went on answering with what it had. The
// uncached cell times a discovery: nothing is delivered for a key this
// connection never read, so the figure is the read a caller has to make to
// learn of the change at all. One column carrying both would be two different
// things under one name, which is the mistake this suite is meant to be about.
func watchTrackingMetric(p watchParams) string {
	if p.Condition == watchCached {
		return "stale-ns"
	}
	return "discover-ns"
}

// watchTrackingNote is what a tracking cell logs about its own figure.
func watchTrackingNote(p watchParams) string {
	if p.Condition == watchCached {
		return "this cell reports a staleness window rather than an event latency: tracking invalidates what this connection cached " +
			"and delivers nothing a caller can subscribe to, and the window includes the read that finds the entry gone"
	}
	return "client tracking says nothing about a key this connection has never read, so there is no delivery to time in this cell " +
		"and none is reported: what it reports is the read a caller has to make instead, and that silence is the reason criterion 39 " +
		"falls the way it does, because a source with nothing to say about an unread key cannot serve a prefix subscription"
}

// watchTrackingEvidence reports whether a tracking cell measured the source it
// is named for, or why it did not.
//
// It is the floor this cell had no version of. A reader with no client-side
// cache, no tracking and no invalidation in its path runs this loop to the end
// and reports a figure that a reader of the row cannot tell from the one the
// cell is named for: [watchUntilFresh] spins until the answer is the new one,
// and with nothing cached the first read is the new one, so what would be
// published is a read of a server rather than an invalidation of a cache.
//
// What separates the two is whether a read was ever answered with the value the
// connection had before the write. In the cached cell at least one must have
// been, or the entry was never held here; in the uncached cell none can have
// been, or the key this cell is named for was cached after all. The cached side
// is a floor of one rather than a share of the reads, because the invalidation
// and the first read after it race and an iteration in which the invalidation
// wins is a fast one rather than a wrong one.
func watchTrackingEvidence(p watchParams, fromTheCache, observed int) error {
	if observed == 0 {
		return nil
	}
	if p.Condition == watchCached {
		if fromTheCache == 0 {
			return errors.New("no read in this cell was answered with the value this connection held before the write, so nothing " +
				"here shows a cache, a tracking registration or an invalidation was in the path; a reader with none of them " +
				"publishes this row unchanged")
		}
		return nil
	}
	if fromTheCache > 0 {
		return errors.New("a read of a key this connection had never read was answered with the value it held before the write, " +
			"which is the condition this cell is named for not holding: the key was cached, so the figure is an invalidation " +
			"window rather than the silence criterion 39 turns on")
	}
	return nil
}

// watchUntilFresh reads until the answer is the new one, and returns how long
// that took and how many reads were answered with the value this connection
// held before it.
//
// It spins rather than sleeping, because every read before the invalidation
// arrives is answered inside this process and costs nothing to make, and a sleep
// would put its own resolution into the figure. It is bounded so that a server
// which is not tracking this connection fails the cell instead of hanging it,
// and the refusal names the thing an operator would check.
func watchUntilFresh(ctx context.Context, reader *redis.Store, key string, want []byte) (time.Duration, int, error) {
	at := time.Now()
	stale := 0
	for {
		got, found, err := reader.Get(ctx, key)
		if err != nil {
			return 0, stale, err
		}
		if found && bytes.Equal(got, want) {
			return time.Since(at), stale, nil
		}
		// A read that did not answer with the change is a read this connection
		// answered from what it held, and counting them is what says the cache
		// was in the path at all. It is returned rather than kept here, because
		// the cell is the thing that knows which of its two conditions was
		// supposed to produce them.
		stale++
		if window := time.Since(at); window > watchStaleBound {
			return 0, stale, errors.New("redisdecisions: this connection was still answering with the value it had cached after " +
				window.Round(time.Millisecond).String() + ", so the server is not invalidating what it tracks; " +
				"check that it speaks RESP3 and permits CLIENT TRACKING")
		}
	}
}
