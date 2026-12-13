package memory

import (
	"context"
	"hash/maphash"
	"iter"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/testhook"
)

// watchHub delivers change notifications.
//
// # What a subscriber may rely on
//
// Two properties, and they are the ones a subscriber rebuilding state from the
// stream cannot do without.
//
// The first is per key ordering. Every event about one key arrives in the order
// the changes were applied to that key. A write that overwrote another is never
// delivered before the one it overwrote, and a removal of a key, whether a
// delete, an expiry or an eviction, is never delivered before the write that
// put the entry there. This holds because the events are published from inside
// the section the table serialises that key's changes in, which is the only
// place the order is still known; see [engine.ChangeHook].
//
// The second is that a loss is announced. A subscriber that falls behind its
// ring is given [iqkvs.EventLagged] with the number of events discarded, before
// any event that followed the gap, so it knows its view has a hole before it
// acts on what came after.
//
// # What it does not promise, and why
//
// There is no order between keys, and no order between shards. Two writers of
// two different keys are genuinely concurrent, so any order over them would be
// invented rather than observed, and enforcing one would mean a lock every
// writer in the store shares. That is not a theoretical objection: this hub had
// exactly that lock, and [watchHub.publish] says what it cost.
//
// A subscription describes the store from the moment it exists. Keys the store
// already held are not announced, so a removal can be the first and only thing
// a subscriber ever hears about such a key. This is not the defect the per key
// ordering fixes: it is what subscribing to changes means. A subscriber that
// needs the starting state takes it before subscribing and treats an unknown
// key in a removal as a key it did not carry.
//
// [iqkvs.EventReset] stands in for a wholesale replacement, and the per key
// events of the replacement itself are suspended while it happens; see
// [watchHub.silenceChanges]. It voids what came before it in the stream as well
// as in the store: a subscriber that has not caught up when one is published is
// handed the reset and nothing that was waiting behind it, because those events
// describe a store that has been replaced. See [subscriber.reset].
//
// # What it costs a writer
//
// Nothing when nobody is watching, which is the case the write path is tuned
// for: one relaxed atomic load and no event built. When somebody is watching, a
// write builds one event and appends it to one of a subscriber's queues while
// it still holds the key, and which queue is decided by the key, so two writers
// of two different keys queue behind each other no more often than the hashing
// puts them in the same stripe; see [subscriber]. The hub never blocks a
// writer: a subscriber whose queues are full loses its oldest events and is
// told how many rather than holding the writer up. Blocking instead, which is
// the only other option, turns subscribing to changes into a way of stalling
// the write path.
//
// # The shape of what a subscriber costs
//
// A subscriber costs every write, on every engine. The event is built and
// queued while the shard lock is held, so it is work inside the section that
// serialises the key, and a store doing nothing but writes is therefore where
// the cost is largest: there is nothing else going on for it to hide behind. A
// second subscriber adds another queue append per write and no second event.
// The expiry sweeper pays it too, one event for every entry it reclaims; see
// [store.publishExpiry].
//
// It costs a read only where a read takes the lock a write takes, and that is a
// property of the engine rather than of the hub. On [EngineMutexMap] a read
// takes the writers' own lock, so a read waits behind whatever the publication
// added to the section; on [EngineStriped] a read takes the shard's read lock,
// and on [EngineCOW] it takes no lock at all, so on those the publication is
// not on the reader's path. Where reads do pay, they are not paying for
// anything that happened to the read path: they are queued behind a section the
// publication lengthened.
//
// The size of both moves with how much of the machine the writers already have
// and with how many readers are competing for it, because a subscriber is
// another runnable goroutine: on a machine with a spare core it drains
// alongside the writers, and on a full one it takes a core from them. That is
// why no figure is written here. Figures were, and each was an artefact of the
// one parameter its campaign held still, a shard count or a writer count or a
// reader count or the load average of a machine this package shares with other
// work.
//
// # Where the quantity is settled
//
// BenchmarkSetWithNobodyWatching and BenchmarkSetWithOneSubscriber compare
// the writer path with and without a subscriber.
// A caller who needs a number for their own load takes it on
// their own machine, alternating the arms so that whatever else is running
// falls on both, and writes down the throughput of each arm rather than the
// ratio between them.
type watchHub struct {
	// snap is the subscriber set as a publisher reads it, and it is checked on
	// every write, so it is an atomic rather than a lock: a store with no
	// subscribers pays one relaxed load per write and finds nothing, and that
	// is the common case by a wide margin. The map below remains the authority,
	// because unsubscribing has to find one subscriber by identity and a slice
	// would make that a scan.
	snap atomic.Pointer[watchSnapshot]

	// quiet counts the wholesale replacements in progress, which suspend per
	// key events; see [watchHub.silenceChanges]. It is a count rather than a
	// flag so that two overlapping replacements cannot have the first to finish
	// speak for the second.
	quiet atomic.Int64

	// seed decides which of a subscriber's queues a key's events go to. It is
	// per hub and random for the reason the table's hashing is: a caller who
	// could predict the stripe could drive every key into one of them and get
	// the single queue this design exists to avoid.
	seed maphash.Seed

	mu      sync.Mutex
	next    int
	subs    map[int]*subscriber
	buffer  int
	stopped bool

	delivered atomic.Uint64
	dropped   atomic.Uint64
}

// watchSnapshot is one version of the subscriber set, and what that set asked
// for, in one object a publisher reads with one load.
//
// The two flags were two atomics beside the list, and a publication site read
// them to decide whether to copy the new and the previous value before it read
// the list to deliver to. That is two reads of one thing: a subscriber that
// asked for values and joined between them was delivered to by a publisher
// which had already decided, on an older membership, that nobody wanted a
// value, and the put it received carried none. A subscriber rebuilding state
// from the stream then recorded the key as holding nothing. Storing the flags
// before the list did not help and could not, because the publisher's flag read
// can precede both stores. Reading one pointer answers both questions about the
// same membership, so what a publisher copies is what the subscribers it is
// about to deliver to asked for. All three publication sites read it this way
// now: see TestASubscriberJoiningIsNeverHandedAPutWithNoValue for the new value
// on a put, TestAJoiningSubscriberIsNeverHandedARemovalWithNoPreviousValue for
// the previous value on an eviction, and
// TestASubscriberJoiningDuringASweepIsToldAboutTheExpiriesAfterIt for the
// sweeper, which was the last site still deciding for itself.
type watchSnapshot struct {
	// subs is every subscriber live at the moment this snapshot was built. It
	// is replaced rather than edited, so that publishing takes no lock and
	// allocates nothing.
	subs []*subscriber

	// values and prev say whether any subscriber in subs asked for the new
	// value or the old one, so that a store watched by subscribers that asked
	// for neither does not copy two values per write and throw both away in
	// [subscriber.requested]. The default [iqkvs.WatchOptions] asks for
	// neither, so this is the common subscription rather than an unusual one.
	values bool
	prev   bool
}

// watchStripes is how many independent queues one subscriber holds.
//
// It is the number of writers that can publish to one subscriber without
// meeting, and it is a power of two so that choosing one is a mask rather than
// a division. Sixty-four because that is the default shard count, so a store
// running the default has about as many queues as it has independently written
// partitions, and the hashing rather than the arithmetic is then what decides
// how often two writers collide.
//
// It is not read from [Config.Shards]. The hub is built before the table's
// geometry is settled, and a subscriber's queue is not a shard: a store
// configured with four shards and eight busy keys still wants more than four
// queues, because what serialises here is the key rather than the partition.
const watchStripes = 64

// watchStripeMask turns a hash into a stripe index.
const watchStripeMask = watchStripes - 1

// minRingSize is the smallest backing array a queue keeps.
//
// Small enough that a subscriber with sixty-four idle queues costs a few
// kilobytes rather than a few megabytes, large enough that an ordinary burst
// does not spend its first events doubling.
const minRingSize = 16

// subscriber is one subscription: the filter it asked for, and the events
// waiting for it.
//
// # Why the events are in more than one queue
//
// They were in one, behind one mutex, and that mutex was taken from inside the
// shard lock the write was still holding. One subscriber therefore put every
// writer in the store behind a single lock, and behind it from a position where
// other operations were waiting on them, which cost most of the throughput of
// both the read and the write path and cost more of it the more writers there
// were. What the single queue cost against the unwatched store was measured on
// the design this one replaces, and nothing in this tree can be built to take
// it again, so no figure for it is kept here. What one subscriber costs the
// store as it stands is a shape rather than a figure, and [watchHub] states it
// and names where the quantity is settled.
//
// The queues are chosen by key, which is what makes them safe. Every event
// about one key lands in the same queue and comes out of it in the order it
// went in, so the per key order the publication site exists to preserve
// survives the split. Order between keys was never promised, and this is the
// second reason it is not: two keys in two stripes have no order to observe.
//
// # What Buffer means once the queue is split
//
// [iqkvs.WatchOptions.Buffer] is the number of events this subscriber holds
// before the oldest are dropped, and it stays a property of the subscriber
// rather than becoming one of each queue: held counts what every queue is
// holding, and a queue that is asked to take an event when the subscriber is
// already at its depth drops its own oldest first. A subscriber whose traffic
// is all one key therefore gets the whole depth it asked for in one queue,
// which is what TestASubscriberGetsTheBufferItAskedFor requires.
//
// The count is read rather than written once the depth is reached, so the busy
// case, which is the one that hurt, touches no shared line at all. It is
// therefore a bound that can be overshot, by at most one event per queue: a
// queue with nothing in it has no oldest event to drop and takes the event
// instead, and two queues reading the count in the same instant can both find
// room and both take one. Sixty-four events beyond a bound whose point is to be
// finite is not worth a store wide lock to prevent. Overshooting the array a
// queue holds them in is a different matter, and [ringStripe.push] does not
// leave that to this count.
type subscriber struct {
	opts iqkvs.WatchOptions

	// buffer is how many events this subscriber holds before the oldest are
	// dropped. It is per subscriber because [iqkvs.WatchOptions] says it is:
	// one subscriber asking for a deeper ring than the store's default is
	// asking because its own consumer is slower, and the store's default is
	// nothing to do with that. It used to be read from the hub at the moment of
	// the drop, so the option sized the first allocation and then decided
	// nothing, and a subscriber that asked for four times the default was cut
	// back to the default without being told.
	buffer int

	// held is how many events the queues are holding between them, which is
	// what [iqkvs.WatchOptions.Buffer] bounds.
	held atomic.Int64

	// woken says a wakeup has been sent and not yet consumed.
	//
	// Without it every publication did a channel send, and a send to a channel
	// a reader is parked on is not cheap: it hands the value over and makes the
	// reader runnable, from inside the shard lock the writer is holding. One
	// wakeup per drain is all a reader needs, because it drains everything it
	// finds before it waits again.
	woken atomic.Bool

	notify  chan struct{}
	closeCh chan struct{}

	// mu guards the shutdown flag alone. The events are not under it; see
	// [ringStripe].
	mu     sync.Mutex
	closed bool

	stripes [watchStripes]ringStripe
}

// ringStripe is one subscriber's queue for the keys that hash to it.
//
// A circular buffer rather than a slice the oldest is sliced off the front of.
// The slice version reallocated and copied the whole ring every time the front
// caught up with the back, which is a copy of the entire buffer on the write
// path of a saturated subscriber, and a saturated subscriber is the normal
// state of anything watching a store being written to hard.
//
// The padding keeps two stripes off one cache line. Without it, two writers
// publishing to two different queues would still be fighting over the line the
// two mutexes share, which is most of the contention the split exists to
// remove. Sixty-four bytes rather than a computed remainder because the size of
// a mutex is not something this package may ask about outside a layout test,
// and a pad that is too large costs a few kilobytes per subscriber while one
// that is too small costs the thing being paid for.
type ringStripe struct {
	mu sync.Mutex

	buf   []iqkvs.Event
	head  int
	count int

	// lost is how many events this queue dropped since it was last drained.
	lost uint64

	_ [64]byte
}

func newWatchHub(buffer int) *watchHub {
	if buffer <= 0 {
		buffer = iqkvs.DefaultWatchBuffer
	}
	return &watchHub{subs: map[int]*subscriber{}, buffer: buffer, seed: maphash.MakeSeed()}
}

// changeSnapshot returns the subscriber set a per key event should be built and
// delivered for, and nil when there is no such event worth building.
//
// The subscriber test comes first because it is the one that is false almost
// always, so an unwatched store never loads the second word at all. The set is
// returned rather than reported so that the site which builds the event and the
// delivery that follows it are looking at one membership; see [watchSnapshot].
//
// It is how every per key event is published, and there are three sites:
// [store.publishChange] for a put or a delete, [cache.publishRemoval] for an
// eviction, and [store.publishExpiry] for an entry the sweeper reclaimed. There
// is deliberately no accessor beside it that answers half the question. One did
// exist, and both of the other things it is now impossible to write are what it
// cost: a site that asked whether anybody was listening and then asked
// separately what they wanted handed a joining subscriber a removal with no
// previous value, and a site that asked once and published many times, which is
// what the sweeper did for a whole pass, told a subscriber that joined during
// that pass about none of it.
func (h *watchHub) changeSnapshot() *watchSnapshot {
	snap := h.snap.Load()
	if snap == nil || h.quiet.Load() != 0 {
		return nil
	}
	return snap
}

// silenceChanges suspends per key events until the returned function is called,
// and is what an operation that replaces the whole store holds while it works.
//
// Loading an image is such an operation. It removes what the store held and
// writes what the image holds, and every one of those is a real change to a
// real key, so without this a subscriber would be handed the old contents
// disappearing and the new ones arriving as ordinary edits. That story is
// wrong in the way that matters: it reads as a store being edited when it is a
// store being replaced, and a subscriber following it would rebuild a state the
// machine never had. [iqkvs.EventReset] is the event for that, and the caller
// publishes it once the replacement is done and the silence has lifted.
//
// It is deliberately store wide rather than confined to the replacing
// goroutine. An ordinary write racing a replacement is a write whose key is
// about to be replaced anyway, and the reset that follows tells the subscriber
// to rebuild, so an event for it would be an event about a state that no longer
// exists by the time it is read. That argument only holds while the reset does
// follow: a write silenced after the reset was published would be a write no
// reset covers, and the caller is responsible for publishing outside the
// silence rather than inside it. See [store.replaceWithImage].
func (h *watchHub) silenceChanges() func() {
	h.quiet.Add(1)
	return func() { h.quiet.Add(-1) }
}

// publish delivers an event to every matching subscriber. It never blocks.
//
// It reads the subscriber set from an atomic snapshot and takes no lock of its
// own. It used to take the hub's mutex and allocate a slice of subscribers per
// event, both of them on the write path and both inside whichever shard lock
// the publication site was holding, which made the hub's own lock a second
// store wide bottleneck behind the one [subscriber] describes.
//
// Nothing per key publishes through it, and nothing per key should. A per key
// event is built from a snapshot the site took before it built the event and
// delivered with [watchHub.publishTo], which is what keeps the copy and the
// delivery on one membership and what makes [watchHub.silenceChanges] reach it;
// see [watchHub.changeSnapshot]. This is for [iqkvs.EventReset], which is one
// event for the whole store, is published once a replacement is over, and is
// the event the silence exists to make room for.
func (h *watchHub) publish(e iqkvs.Event) {
	h.publishTo(h.snap.Load(), e)
}

// publishTo delivers an event to the subscribers in one snapshot of the set.
//
// It is what a site which built the event from a snapshot calls, so that the
// membership it copied values for is the membership it delivers to. A nil
// snapshot is nobody watching and is not an error: the site loaded it before it
// built the event, and a subscription that has ended in between has no claim on
// this event.
func (h *watchHub) publishTo(snap *watchSnapshot, e iqkvs.Event) {
	if snap == nil {
		return
	}

	// Hashed once here rather than once per subscriber, because the stripe is a
	// property of the key and of this hub's seed and not of who is listening.
	stripe := int(maphash.String(h.seed, e.Key) & watchStripeMask)

	// The buffers in an event belong to whoever receives it, so no two
	// subscribers may be handed the same ones. The last of them can have the
	// event's own, which is what keeps a store with one subscriber at the one
	// copy its publication site made, and it has to be the last: a subscriber
	// may write to its event the moment it is queued, so a copy taken from
	// buffers already handed over could carry that write.
	var last *subscriber
	for _, s := range snap.subs {
		if !s.matches(e) {
			h.delivered.Add(1)
			continue
		}
		if last != nil {
			h.deliver(last, cloneBuffers(last.requested(e)), stripe)
		}
		last = s
	}
	if last != nil {
		h.deliver(last, last.requested(e), stripe)
	}
}

// deliver offers an event to one subscriber and counts what became of it.
func (h *watchHub) deliver(s *subscriber, e iqkvs.Event, stripe int) {
	if s.offer(e, stripe) {
		h.delivered.Add(1)
		return
	}
	h.dropped.Add(1)
}

// cloneBuffers returns e over buffers of its own. [slices.Clone] keeps nil and
// empty apart, which is how an event says whether it has a value.
func cloneBuffers(e iqkvs.Event) iqkvs.Event {
	e.Value = slices.Clone(e.Value)
	e.Prev = slices.Clone(e.Prev)
	e.Version.Token = slices.Clone(e.Version.Token)
	return e
}

// requested strips what the subscription did not ask for. It comes before
// [cloneBuffers] so that nothing is copied only to be thrown away.
func (s *subscriber) requested(e iqkvs.Event) iqkvs.Event {
	if !s.opts.WithValues {
		e.Value = nil
	}
	if !s.opts.PrevValue {
		e.Prev = nil
	}
	return e
}

// offer queues an event in the stripe the key belongs to, dropping that
// stripe's oldest when the subscriber is already holding all it asked for. It
// reports whether the event was queued without loss. The subscriber keeps the
// event's buffers, so the caller gives them up.
func (s *subscriber) offer(e iqkvs.Event, stripe int) bool {
	if e.Type == iqkvs.EventReset {
		return s.reset(e)
	}

	kept := s.stripes[stripe].push(e, &s.held, s.buffer)
	s.signal()
	return kept
}

// reset queues a wholesale replacement and throws away everything queued before
// it.
//
// Every queue is locked at once, which is what places one event after every
// event already offered now that the queues are no longer one queue. Offers to
// different stripes have no order between them, so a reset appended to one of
// them could otherwise be drained ahead of an event offered before it, and a
// subscriber that had just re-read the store on the strength of the reset would
// then apply an older value over what it had read. With one ring that could not
// happen, and losing it silently to the striping would have been a worse defect
// than the contention the striping removed.
//
// Throwing the backlog away is not a loss and is not reported as one. A reset
// means the subscriber's whole view is void and it must read the store again,
// so every event queued before it describes a store that no longer exists. A
// pending lag report goes with them for the same reason: a hole in a view that
// is being rebuilt from scratch is not news.
//
// Sixty-four mutexes is a great deal to take, and it is affordable because a
// reset is published by a load or a Clear and by nothing else, so this runs
// once per wholesale replacement rather than once per write. The locks are
// taken in index order and an offer only ever takes one, so nothing here can
// deadlock against a writer.
func (s *subscriber) reset(e iqkvs.Event) bool {
	for i := range s.stripes {
		s.stripes[i].mu.Lock()
	}

	var cleared int64
	for i := range s.stripes {
		cleared += int64(s.stripes[i].discard())
	}
	// Into the first queue, because that is the first one drained, so nothing
	// offered after this can come out before it either.
	first := &s.stripes[0]
	if len(first.buf) == 0 {
		first.grow(s.buffer)
	}
	first.store(e)
	// Counted while every queue is still held, for the reason
	// [ringStripe.push] counts an admission before it releases one: a publisher
	// that read this count between the queues being emptied and the count being
	// corrected would be told the subscriber is holding events it no longer has.
	s.held.Add(1 - cleared)

	for i := len(s.stripes) - 1; i >= 0; i-- {
		s.stripes[i].mu.Unlock()
	}

	s.signal()
	return true
}

// push appends e, and reports whether nothing was lost making room for it.
//
// held and limit are the subscriber's, not this queue's: the depth a subscriber
// asked for is shared out between its queues by use rather than divided between
// them in advance, so that a subscriber whose traffic is all one key still gets
// the buffer it asked for. See [subscriber].
//
// # Why the admission is decided twice
//
// The shared count decides the policy and this queue's own count decides what
// is safe, and the second test is not a restatement of the first. The shared
// count is read by every queue and written by all of them, so a queue can only
// ever act on a value that was true at some point rather than one that is true
// now, and a queue that admitted an event on the strength of a stale value
// would be writing into an array it has already filled. This queue's own count
// is exact under this queue's own lock, so a queue that is already holding the
// whole depth displaces whatever the shared count says, and [ringStripe.grow]
// is then only ever asked to grow an array it can still grow.
//
// It had the first test alone, and the increment below was outside the lock.
// Two publishers on one queue could therefore both admit into a full one: the
// first stored its event, released the queue and was preempted before counting
// it, and the second read a count one short of the limit and admitted as well.
// The array does not grow past the limit, so the second event landed on top of
// the oldest and left the queue claiming one more event than it holds, which is
// a drained event nobody wrote, a real event lost with no lag reported, and an
// index past the end of the array on the push after that, raised from inside
// the shard lock the writer still held. See
// TestTwoPublishersOnOneQueueCannotOverfillIt.
func (r *ringStripe) push(e iqkvs.Event, held *atomic.Int64, limit int) bool {
	// The three sites are what lets a test put two publishers on one queue in a
	// chosen order rather than run a million writes and hope: reached is a
	// publisher that has not taken the queue, taken is one that holds it, and
	// stored is one that has written its event and not yet counted it, which is
	// the state the lost update lived in. They compile to nothing without the
	// build tag; see [testhook].
	testhook.At("watch.reached")
	r.mu.Lock()
	testhook.At("watch.taken")
	// Released by a defer rather than at each way out, because the ways out are
	// several and this runs inside the shard lock a writer is holding: a queue
	// left locked by a panic here would stop every other publisher of every key
	// that hashes to it, which is a far worse thing to leave behind than the
	// panic itself.
	defer r.mu.Unlock()

	// A load and not a compare-and-swap. The subscriber is either below its
	// depth, in which case one more event is admitted and counted, or at it, in
	// which case this queue displaces its own oldest and the count does not
	// move. The second is the busy case and it writes no shared word. This
	// queue's own count is tested first because it is a field this goroutine
	// already holds the line for, and because a queue holding the whole depth
	// on its own needs no shared answer.
	if r.count > 0 && (r.count >= limit || held.Load() >= int64(limit)) {
		r.head = r.step(r.head)
		r.count--
		r.lost++
		r.store(e)
		return false
	}

	if r.count == len(r.buf) {
		r.grow(limit)
	}
	r.store(e)
	testhook.At("watch.stored")
	// Counted before the queue is released, so that the next publisher of a key
	// in this queue cannot read a count that leaves out an event this queue is
	// already holding.
	held.Add(1)
	return true
}

// step advances an index around the buffer.
func (r *ringStripe) step(i int) int {
	if i++; i == len(r.buf) {
		return 0
	}
	return i
}

// store writes e at the tail. The caller has already made room.
//
// The wrap is one subtraction and not a remainder, which is only right while
// the head is inside the array and the count is short of its length: the tail
// is then below twice the length and one subtraction brings it back. Both are
// [ringStripe.push]'s to guarantee, and the reason it decides admission on this
// queue's own count as well as the subscriber's. A count that has run past the
// length reaches this with an index the subtraction does not bring back, which
// is the panic that took a write down with it.
func (r *ringStripe) store(e iqkvs.Event) {
	i := r.head + r.count
	if i >= len(r.buf) {
		i -= len(r.buf)
	}
	r.buf[i] = e
	r.count++
}

// grow doubles the backing array, never past the subscriber's whole depth,
// which is the most one queue can ever be holding.
//
// It is called only for a queue that is full and below that depth, so it always
// returns a larger array than the one it was given. Called for a queue already
// at the depth it would return the same size and make no room at all, which is
// why [ringStripe.push] displaces rather than grows there.
func (r *ringStripe) grow(limit int) {
	buf := make([]iqkvs.Event, min(max(len(r.buf)*2, minRingSize), limit))
	for i := range r.count {
		j := r.head + i
		if j >= len(r.buf) {
			j -= len(r.buf)
		}
		buf[i] = r.buf[j]
	}
	r.buf, r.head = buf, 0
}

// drainInto appends everything queued to dst and empties the queue.
//
// The subscriber's shared count is not touched here. It is settled once for the
// whole pass, by [subscriber.drain], and the difference is worth stating,
// because it was tried the other way. Settling it here, under this queue's own
// lock, is one atomic read-modify-write per queue on the one word every
// publisher of this subscriber reads, so a drain of an idle subscriber writes
// that word once for every stripe it has rather than once, and every publisher
// of every key then takes the line back. Which way that goes is not in doubt
// and the size of it is not written down here; the arms are the two benchmarks
// [watchHub] names, alternated on a machine nobody else is using.
//
// What that would have bought is accuracy the subscriber does not need. While a
// pass is running the count still includes events the reader has already taken,
// so a publisher can displace an event into a subscriber that has just been
// given room. That subscriber was at its depth when the pass began, the event
// it loses is counted and reported to it, and none of this is what the count
// exists to prevent: [ringStripe.push] does not decide what is safe from this
// count.
func (r *ringStripe) drainInto(dst []iqkvs.Event) ([]iqkvs.Event, uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.count == 0 && r.lost == 0 {
		return dst, 0
	}

	n, lost := r.count, r.lost
	for i := range n {
		j := r.head + i
		if j >= len(r.buf) {
			j -= len(r.buf)
		}
		dst = append(dst, r.buf[j])
		// Cleared rather than left behind. An event carries the value and the
		// previous value, so a queue that took one burst and then went quiet
		// would otherwise keep those buffers alive for as long as the
		// subscription lasts.
		r.buf[j] = iqkvs.Event{}
	}
	r.head, r.count, r.lost = 0, 0, 0

	// The array a burst grew is given back when the burst is over. Without
	// this, a subscriber whose hot keys move around would end up holding one
	// full sized array per stripe, which is the whole buffer times the number
	// of stripes, for a depth it is only ever allowed to use once. Halving on a
	// drain that used less than half converges downwards without releasing an
	// array a steady load is still filling.
	if keep := ringSizeFor(n); keep < len(r.buf) {
		r.buf = make([]iqkvs.Event, keep)
	}
	return dst, lost
}

// discard empties the queue without reporting the events as lost, and returns
// how many there were. The lock is held.
func (r *ringStripe) discard() int {
	n := r.count
	for i := range n {
		j := r.head + i
		if j >= len(r.buf) {
			j -= len(r.buf)
		}
		r.buf[j] = iqkvs.Event{}
	}
	r.head, r.count, r.lost = 0, 0, 0
	return n
}

// ringSizeFor is the array a queue that just drained n events keeps.
func ringSizeFor(n int) int {
	size := minRingSize
	for size < n*2 {
		size *= 2
	}
	return size
}

// signal wakes the reader, at most once per drain.
//
// The load comes before the swap because on a busy store the answer is almost
// always that a wakeup is already pending, and a load of a line nobody is
// writing costs nothing, where a swap would be a store every other writer then
// has to take the line back for.
func (s *subscriber) signal() {
	if s.woken.Load() || s.woken.Swap(true) {
		return
	}
	select {
	case s.notify <- struct{}{}:
	default:
	}
}

func (s *subscriber) matches(e iqkvs.Event) bool {
	switch e.Type {
	case iqkvs.EventLagged, iqkvs.EventReset, iqkvs.EventResyncRequired:
		// Events about the subscription itself always reach the subscriber: one
		// filtering on a prefix still needs to know it fell behind or that the
		// store was replaced.
		return true
	case iqkvs.EventPut, iqkvs.EventDelete, iqkvs.EventExpire, iqkvs.EventEvict:
	}

	if s.opts.Prefix != "" && !hasPrefix(e.Key, s.opts.Prefix) {
		return false
	}
	if len(s.opts.Keys) > 0 && !slices.Contains(s.opts.Keys, e.Key) {
		return false
	}
	return true
}

func hasPrefix(s, prefix string) bool {
	return len(s) >= len(prefix) && s[:len(prefix)] == prefix
}

// watch returns a sequence of events for one subscriber.
//
// What subscribing costs the store is on [watchHub], and [store.Watch] is where
// a caller who cannot read this file is told the same thing. The short of it:
// the cost is a share of the write path, so it grows with how much of the
// store's work is writes and with how much of the write path its reads share,
// and no figure for either belongs in a comment.
//
// owner is the store the hub belongs to. The sequence captures it, so it keeps
// the store reachable for as long as the sequence itself is reachable, and it
// keeps it alive to the end of a run, since a sequence being ranged over need
// not otherwise be referred to by anything. The hub does not refer to its
// store, so without this a subscriber whose store's last handle had been
// dropped would be reading a hub whose store had been collected, whose sweeper
// had therefore stopped, and which would never publish another expiry to it. It costs nothing: the
// sequence is a closure already, and this is one more word in it.
func (h *watchHub) watch(ctx context.Context, o iqkvs.WatchOptions, owner *store) iter.Seq2[iqkvs.Event, error] {
	buffer := o.Buffer
	if buffer <= 0 {
		buffer = h.buffer
	}

	s := &subscriber{
		opts:    o,
		buffer:  buffer,
		notify:  make(chan struct{}, 1),
		closeCh: make(chan struct{}),
	}

	h.mu.Lock()
	if h.stopped {
		h.mu.Unlock()
		return func(yield func(iqkvs.Event, error) bool) {
			yield(iqkvs.Event{}, &iqkvs.OpError{
				Operation: iqkvs.OpWatch, Driver: "memory",
				Kind: iqkvs.KindClosed, Retry: iqkvs.RetryNever, Err: iqkvs.ErrClosed,
			})
		}
	}
	id := h.next
	h.next++
	h.subs[id] = s
	h.refresh()
	h.mu.Unlock()

	return func(yield func(iqkvs.Event, error) bool) {
		defer h.unsubscribe(id, s)
		defer runtime.KeepAlive(owner)

		// Reused across passes. A drain of a saturated subscriber is a thousand
		// events, and allocating that slice again on every pass is the reader
		// paying for the writers being fast.
		var batch []iqkvs.Event

		for {
			var lost uint64
			batch, lost = s.drain(batch[:0])

			if lost > 0 {
				// The loss is reported before the events that followed it, so
				// a subscriber tracking state knows its view has a gap before
				// it acts on what came after.
				if !yield(iqkvs.Event{Type: iqkvs.EventLagged, Dropped: lost}, nil) {
					return
				}
			}
			for _, e := range batch {
				if !yield(e, nil) {
					return
				}
			}
			if len(batch) > 0 {
				continue
			}

			// Cleared before the queues are asked again, and not after. A
			// publication that lands between the drain above and this store
			// would otherwise see a wakeup already pending, send nothing, and
			// leave its event sitting in a queue nobody is going to look at
			// until the next write.
			s.woken.Store(false)
			if s.held.Load() > 0 {
				continue
			}

			select {
			case <-s.notify:
			case <-ctx.Done():
				return
			case <-s.closeCh:
				return
			}
		}
	}
}

// drain empties every queue into dst, in stripe order.
//
// Stripe order is not event order and does not claim to be: what a subscriber
// is promised is the order of one key's events, and one key is in one stripe.
//
// The subscriber's shared count is settled here, once, for everything the pass
// took; [ringStripe.drainInto] says why it is not settled queue by queue.
func (s *subscriber) drain(dst []iqkvs.Event) ([]iqkvs.Event, uint64) {
	var lost uint64
	for i := range s.stripes {
		var n uint64
		dst, n = s.stripes[i].drainInto(dst)
		lost += n
	}
	if n := len(dst); n > 0 {
		s.held.Add(-int64(n))
	}
	return dst, lost
}

// refresh rebuilds the snapshot publishers read. The hub's lock is held.
//
// One store and not three. The set and what the set asked for change together,
// so publishing them together is what lets a publisher read them together; see
// [watchSnapshot].
func (h *watchHub) refresh() {
	if len(h.subs) == 0 {
		h.snap.Store(nil)
		return
	}
	snap := &watchSnapshot{subs: make([]*subscriber, 0, len(h.subs))}
	for _, s := range h.subs {
		snap.subs = append(snap.subs, s)
		snap.values = snap.values || s.opts.WithValues
		snap.prev = snap.prev || s.opts.PrevValue
	}
	h.snap.Store(snap)
}

func (h *watchHub) unsubscribe(id int, s *subscriber) {
	h.mu.Lock()
	delete(h.subs, id)
	h.refresh()
	h.mu.Unlock()

	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.closeCh)
	}
	s.mu.Unlock()
}

// close ends every subscription.
func (h *watchHub) close() {
	h.mu.Lock()
	h.stopped = true
	subs := make([]*subscriber, 0, len(h.subs))
	for _, s := range h.subs {
		subs = append(subs, s)
	}
	h.subs = map[int]*subscriber{}
	h.refresh()
	h.mu.Unlock()

	for _, s := range subs {
		s.mu.Lock()
		if !s.closed {
			s.closed = true
			close(s.closeCh)
		}
		s.mu.Unlock()
	}
}

// counts returns the delivery statistics.
func (h *watchHub) counts() (subscribers int64, delivered, dropped uint64) {
	h.mu.Lock()
	subscribers = int64(len(h.subs))
	h.mu.Unlock()
	return subscribers, h.delivered.Load(), h.dropped.Load()
}
