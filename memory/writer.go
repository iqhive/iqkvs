package memory

import (
	"context"
	"runtime"
	"slices"
	"sync"

	"github.com/iqhive/iqkvs"
)

// Target is the store a [Writer] applies its queue to.
//
// It is the two portable write interfaces rather than a *ReadMostly or a
// *Balanced, because a queue does not care which table is behind it, and
// because a test needs a target whose writes take exactly as long as the test
// says they do. A target that also implements [iqkvs.StringWriter], which both
// engines here do, is written to through that instead, so a value the queue
// already holds as a string is not copied a second time on its way out.
type Target interface {
	iqkvs.Writer
	iqkvs.Deleter
}

// Writer is a bounded queue in front of a store, drained by one goroutine.
//
// What it gives up is the durability of the acknowledgement. A write that
// returned nil has been accepted into the queue, not applied to the store: it
// is invisible to every read until the drain goroutine reaches it, its error,
// if it turns out to have one, arrives at [Writer.Flush] or [Writer.Close]
// rather than at the call that made it, and it is lost outright if the process
// stops first. A caller who needs a write to have happened before the call
// returns must write to the store directly, because no setting of this type
// gives that back. [Writer.Flush] is how a caller who mostly does not need it
// finds out at the moments when they do.
//
// What it buys is that a caller writing faster than one engine can absorb is
// decoupled from it: the burst goes into the queue, the queue is applied at the
// store's own pace, and the caller waits only when the queue is full. What
// happens then is [QueueFullPolicy], which is a choice between back pressure
// and a fast failure rather than a tuning constant.
//
// Coalescing is a choice, and it is off unless [WriterConfig.Coalescing] asks
// for it. A default queue applies every write it accepted, in the order it
// accepted them, so what the store performs and publishes is what the caller
// wrote and the queue changes when a write lands rather than whether it does.
//
// A coalescing queue is what makes the queue worth having for a workload that
// rewrites the same keys. While two writes to one key are both waiting, the
// later one replaces the earlier one in place and only the later one is ever
// applied: the key keeps its position in the queue, so a key written in a loop
// cannot starve the keys behind it, and the store never sees the value that was
// superseded. A queued delete and a queued set coalesce the same way, because
// they are both simply the last thing the caller said about that key. This is a
// change of meaning, not only of timing: a reader watching the store sees one
// write where a synchronous caller would have seen two, and a subscriber to a
// store's events sees one event. That is why it is asked for rather than
// assumed.
//
// Three things mean the same in both modes, and they are the three a caller can
// hold on to. Once the queue has drained, the store holds the last write to a
// key that the queue accepted. A set and a delete of one key never reach the
// store in the other order, whether both are applied or the earlier one is
// dropped. A flush waits for everything accepted before it, which is what is
// waiting in the queue and also the write that has left it and is inside the
// store. In-flight work must therefore be covered by the flush barrier.
//
// Two things do not, beyond the values nobody sees, and a caller feels both.
//
// The first is the order in which the writes that survive reach the store. A
// default queue applies them in the order it accepted them, so two keys reach
// the store in the order the caller wrote them.
//
// That is an order in the store and not an order in its event stream. A
// subscriber is told about two different keys in whichever order the hub
// reaches them, in both modes and however the writes got there, because this
// store fixes no order between keys for a subscriber and a queue in front of it
// cannot add one; see [ReadMostly.Watch], which is where a subscriber reads it.
// TestADefaultQueueOrdersTheStoreAndNotTheSubscriber holds both halves.
//
// A coalescing queue does not offer that order in the store, and the reason is
// worth writing down rather than leaving to be inferred from the merge. A key
// claims a place when a write to it arrives and nothing for that key is waiting;
// a write to a key that is already waiting merges into the place that key holds,
// which is what stops a key written in a loop starving the keys behind it; and a
// write to a key whose earlier write the drain goroutine has already taken out
// of the queue finds nothing to merge onto and claims a fresh place at the back.
// So the surviving write to a key reaches the store before a write to a
// different key made between the two in the first of those cases and after it in
// the second, and which of them happens is decided by how far a goroutine the
// caller cannot see had got.
//
// The order in which writes to two different keys reach the store is therefore
// not specified when writes coalesce. The order a subscriber hears two keys in
// is not specified in either mode, which the paragraph on the event stream above
// says and which coalescing neither adds to nor takes away. What is specified is
// the order within one key, which is the paragraph directly above, and what the
// store holds once the queue has drained. A caller who needs two keys written in
// a fixed order must flush between them or leave coalescing off.
// TestACoalescingQueueFixesNoOrderBetweenTwoDifferentKeys drives one sequence of
// writes to both of those orders in the coalescing mode and to one order in the
// default mode, and
// TestACoalescedWriteKeepsThePlaceTheFirstWriteToItsKeyClaimed holds the merge
// itself, in both modes.
//
// The second is what a place in the queue is spent on, which is the part a
// caller feels before they feel anything else. A place is claimed per waiting
// key when writes coalesce and per accepted write when they do not, so a burst
// that rewrites one key fills a default queue and cannot fill a coalescing one;
// TestAPlaceInTheQueueIsClaimedPerWriteUnlessWritesCoalesce holds both halves of
// that. What a full queue does is [QueueFullPolicy] in both, and under
// [QueueReject] that is what decides whether the last write of such a burst is
// accepted at all. The default queue refuses it as [iqkvs.ErrCapacity] and the
// store keeps the value that write meant to replace; a coalescing queue merges
// it onto the place its key already holds and takes it. That is why the last
// write a caller made and the last write the queue accepted are two different
// things, and why the promise about what the store holds once the queue has
// drained names the second of them.
//
// Only unconditional writes and deletes go through the queue. Reads are not
// intercepted, so a read of the store behind a writer does not see writes that
// are still waiting, and the operations whose answer is the point, Create,
// Swap, Increment and the compare-and-swap family, are not offered here at all,
// because a queued call could only return a guess. Those go to the store
// directly, and a caller who mixes them with queued writes to the same key
// should Flush in between.
//
// So does everything else the store can do and this queue cannot: a write with
// a TTL, a batch, a prefix delete, a clear, an image load. Each of them is
// applied the moment it is called, so one of them and a queued write to the
// same key are in the order the store saw them rather than the order the caller
// wrote them, and the queued write is the later of the two. Flush is the fence
// between the two ways in.
//
// A Writer is safe for concurrent use. It does not own the store it writes to,
// so closing the writer does not close the store.
type Writer struct {
	target Target

	// setString is the target's own string write, when it has one. It saves
	// the copy that Set([]byte) would otherwise make on the way out of the
	// queue, having already made one on the way in.
	setString func(ctx context.Context, key, value string) error

	whenFull QueueFullPolicy

	// checkCtx mirrors [Config.CheckContext], so that a store which was
	// configured not to pay for the check does not start paying for it because
	// its writes now arrive through a queue.
	checkCtx bool

	// slots is a counting semaphore holding one token per key waiting to be
	// applied, which is what bounds the queue. It is nil when the queue depth
	// is zero, and that nil is the whole of the difference between a managed
	// writer and a pass-through: no semaphore, no drain goroutine, nothing in
	// the background at all.
	slots *semaphore

	// wake carries a single pending nudge to the drain goroutine. One slot is
	// enough because it means "there is work", not "there is one piece of
	// work", and the drainer re-reads the queue under the mutex either way.
	//
	// The nudge is the writer itself, because the drain goroutine holds nothing
	// else of it. Between wakes the goroutine holds this channel, gone and done
	// and no pointer to the writer, so a writer whose caller dropped it without
	// closing it can be collected, and collecting it closes gone, which ends the
	// goroutine; see [Writer.releaseOnCollection]. A write that is waiting is
	// never lost to that. Whoever queued it put the writer in here before
	// letting go of it, or found it here already, and the goroutine keeps what
	// it took out until it has seen the queue empty; so a writer with anything
	// still to apply is reachable from its own drain goroutine.
	wake chan *Writer

	// gone is closed by the backstop and by nothing else, once the writer has
	// been found unreachable; see [Writer.releaseOnCollection]. It is a channel
	// of its own rather than wake because it is the cleanup's argument, and
	// wake cannot be: wake holds the writer while a nudge is pending, and a
	// cleanup's argument must not reach the object it is attached to.
	gone chan struct{}

	// stop is closed by Close. It tells a write that the writer is shut, which
	// is what a write waiting for room in a full queue needs to know without
	// taking the mutex to ask. done is closed by the drain goroutine as it
	// exits, and is what Close waits for.
	stop chan struct{}
	done chan struct{}

	// backstop closes gone if the writer becomes unreachable without being
	// closed; see [Writer.releaseOnCollection]. Close takes it down. A
	// pass-through, which starts nothing, keeps the zero value.
	backstop runtime.Cleanup

	// coalescing is [WriterConfig.Coalescing], settled at construction because
	// a queue that changed its mind half way would have to say what the writes
	// already waiting had meant when they were accepted.
	coalescing bool

	mu sync.Mutex

	// The queue, in one of two shapes, because the two modes want different
	// things of it and neither should carry the other's cost. When writes
	// coalesce, keys holds the arrival order and items holds one entry per
	// waiting key, which is what makes a merge a map assignment rather than a
	// search of the queue. When they do not, there is nothing to merge onto, so
	// writes holds the queue itself and there is no map at all: two writes to
	// one key are then two entries, which a map keyed by the key could not
	// hold. Exactly one of the two is ever used, and items is nil unless writes
	// coalesce, so a merge is something this type cannot do rather than
	// something it has to remember not to do.
	keys   ring[string]
	items  map[string]queued
	writes ring[queued]

	// working is true while an item is out of the queue and being applied. A
	// flush that ignored it would return while the last write was still in
	// flight, which is the one thing a flush must not do.
	working bool

	// idle holds one channel per waiting flush, each closed when the queue next
	// empties. Channels rather than a condition variable, so that a flush can
	// honour its context while it waits.
	idle []chan struct{}

	// err is the first error the queue produced and has not yet handed to a
	// flush or to Close, which is the only route a deferred failure has back to
	// the caller who caused it.
	err    error
	closed bool
}

// queued is one waiting write. A delete is a write like any other here, which
// is what lets a delete coalesce with a set on the same key when writes
// coalesce and what keeps it in its place behind one when they do not.
type queued struct {
	key    string
	value  string
	remove bool
}

// NewWriter returns a managed writer in front of target.
//
// Its writes are acknowledged before they happen, which [Writer] states in full
// and which is not something the target's own writes do, so this constructor is
// the moment to be sure that is what the caller wants.
//
// The queue is [WriterConfig.QueueDepth] writes deep and behaves as
// [WriterConfig.WhenFull] says when it is full. A depth of zero means the
// configuration did not ask for a writer, and the result is then a pass-through
// that applies every write on the calling goroutine and starts nothing in the
// background, so that a caller assembling a store from a configuration need not
// branch on whether they got one. The drain goroutine exists from here until
// [Writer.Close], and only from here: a store nobody wrapped runs nothing. A
// writer that is never closed does not keep it for ever: once nothing can reach
// the writer the collector ends it, after it has applied everything the writer
// accepted; see [Writer.releaseOnCollection]. That is a backstop and not a
// substitute for Close, which says when.
//
// A store built by [NewReadMostly] or [NewBalanced] from a configuration with a
// queue depth already has one of these, reached through [ReadMostly.Writer] or
// [Balanced.Writer], drained by the store's own Flush and drained again when
// the store is closed. That is what [Config.Writer] asks for, and it is the
// shorter road. Call this constructor for a queue in front of something that is
// not one of those stores, which includes the two cache constructors, since
// [Config.Validate] refuses a queue depth alongside an eviction policy; or for
// a queue whose lifetime is not the store's, which is then yours to end.
//
// [WriterConfig.Coalescing] decides whether two writes to one key that are
// waiting together are merged into the later of them. It is off by default, so
// a queue nobody configured applies every write it accepted; see [Writer]. It
// is honoured here on every target, because the merge happens in this queue and
// not in the store behind it, which is why [Config.Validate] asks nothing about
// the engine before allowing it.
//
// It panics on a configuration that cannot work, as the store constructors do
// and for the same reason. [Config.Validate] rejects every one of these before
// a store is built, so a writer taking the configuration its store took cannot
// reach any of the panics.
//
// Coalescing asked for with a queue depth of zero is one of them. Nothing ever
// waits in a pass-through, so no two writes to one key are ever held together
// and there is nothing for the merge to do: the field would be set and never
// read. It is refused at both doors rather than accepted at this one, so that a
// caller who wanted the merge and forgot the queue hears about it wherever they
// asked, rather than getting a store that saved them nothing in silence.
func NewWriter(target Target, cfg Config) *Writer {
	switch {
	case target == nil:
		panic("memory: NewWriter needs a store to write to")
	case cfg.Writer.QueueDepth < 0:
		panic("memory: Writer.QueueDepth must not be negative")
	case cfg.Writer.WhenFull > QueueReject:
		panic("memory: Writer.WhenFull must be QueueBlock or QueueReject")
	case cfg.Writer.Coalescing && cfg.Writer.QueueDepth == 0:
		panic("memory: Writer.Coalescing needs a Writer.QueueDepth to merge in")
	}

	w := &Writer{
		target:     target,
		whenFull:   cfg.Writer.WhenFull,
		checkCtx:   cfg.checkContext(),
		coalescing: cfg.Writer.Coalescing,
	}
	if sw, ok := target.(iqkvs.StringWriter); ok {
		w.setString = sw.SetString
	}
	if cfg.Writer.QueueDepth == 0 {
		return w
	}

	w.slots = newSemaphore(cfg.Writer.QueueDepth)
	w.wake = make(chan *Writer, 1)
	w.gone = make(chan struct{})
	w.stop = make(chan struct{})
	w.done = make(chan struct{})
	if w.coalescing {
		// Only the mode that merges has anything to look a key up in, and the
		// depth is the most keys that can ever be waiting at once.
		w.items = make(map[string]queued, cfg.Writer.QueueDepth)
	}
	w.releaseOnCollection()
	go drain(w.wake, w.gone, w.done)
	return w
}

// releaseOnCollection arranges for the drain goroutine to end if the writer
// becomes unreachable without having been closed.
//
// Close is how a writer is released, and it is the only way that drains the
// queue at a moment the caller chooses. This is the backstop for a program that
// never calls it. Before it, a writer nobody closed kept its drain goroutine for
// the life of the process, and the goroutine kept the writer, so the writer and
// the store behind it were never freed either; a store built with
// [Config.Writer] and dropped without Close was one of those.
//
// The goroutine holds the writer only while it has work (see [Writer.wake]), so
// once the caller's last reference goes and the queue is empty nothing reaches
// the writer. Collecting it runs this cleanup, which closes gone; the goroutine
// is waiting on wake and gone, finds gone closed and returns.
//
// The argument is gone, a channel that carries nothing, and not wake, which is
// what it was first. A cleanup's argument must not reach the object the cleanup
// is attached to, since an object reachable from its own cleanup is never
// collected, and wake reaches the writer whenever a nudge is pending, because
// the nudge is the writer. The runtime's checker, GODEBUG=checkfinalizers=1,
// found exactly that. With gone as the argument the pending nudge still keeps
// the writer reachable, from the drain goroutine that holds wake, which is what
// a pending nudge ought to do: the writer has work, so it must not be collected,
// and gone cannot close until the nudge has been taken and the queue it pointed
// at applied. TestTheBackstopsPassTheRuntimesCleanupChecker holds this.
//
// A cleanup runs outside any synctest bubble, and closing a channel made inside
// a bubble from outside it is a fatal error, so a writer started inside a bubble
// has to be closed inside it. The bubble demands that anyway, since it waits
// for the drain goroutine to end.
func (w *Writer) releaseOnCollection() {
	w.backstop = runtime.AddCleanup(w, closeGone, w.gone)
}

// closeGone is the cleanup [Writer.releaseOnCollection] registers.
func closeGone(gone chan struct{}) { close(gone) }

// Set queues a write of value under key.
//
// The value is copied before this returns, so the caller may reuse the buffer
// immediately, which is the one promise of [iqkvs.Writer] that a queue can keep
// unchanged. The write itself has not happened yet: see [Writer].
func (w *Writer) Set(ctx context.Context, key string, value []byte) error {
	return w.enqueue(ctx, iqkvs.OpSet, key, string(value), false)
}

// SetString queues a write of a value the caller already holds as a string,
// which the queue can take as it is, since a string cannot be modified
// underneath it.
func (w *Writer) SetString(ctx context.Context, key, value string) error {
	return w.enqueue(ctx, iqkvs.OpSet, key, value, false)
}

// Delete queues the removal of key.
//
// Deleting a key that is not there is not an error. A delete and a set of one
// key are applied in the order the caller made them, so a delete made after a
// set never leaves the store holding the value it removed. What differs is
// whether the store performs the set at all: with [WriterConfig.Coalescing] on
// the delete replaces a set that is still waiting and the store never sees that
// value, and with it off, or with the set already taken out of the queue and
// being applied, the store holds that value for as long as it takes the queue to
// reach the delete. The key is gone once the queue has drained in every one of
// those, which is what [Writer.Flush] waits for.
func (w *Writer) Delete(ctx context.Context, key string) error {
	return w.enqueue(ctx, iqkvs.OpDelete, key, "", true)
}

// enqueue is the one path into the queue, so that coalescing, the queue's bound
// and the closed check are decided once rather than once per operation.
func (w *Writer) enqueue(ctx context.Context, op iqkvs.Operation, key, value string, remove bool) error {
	if ctx == nil {
		return writerErr(op, iqkvs.KindInvalid, iqkvs.ErrInvalidArgument)
	}
	if w.checkCtx {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	it := queued{key: key, value: value, remove: remove}

	if w.slots == nil {
		if w.isClosed() {
			return writerErr(op, iqkvs.KindClosed, iqkvs.ErrClosed)
		}
		return w.apply(ctx, it)
	}

	if w.coalescing {
		// Coalescing first, because a key that is already waiting needs no
		// place in the queue and so can never be made to block behind a full
		// one. A queue that does not coalesce skips this and goes straight for
		// its place, which is one turn of the mutex per write rather than two.
		w.mu.Lock()
		if w.closed {
			w.mu.Unlock()
			return writerErr(op, iqkvs.KindClosed, iqkvs.ErrClosed)
		}
		if _, waiting := w.items[key]; waiting {
			w.items[key] = it
			w.mu.Unlock()
			w.signal()
			return nil
		}
		w.mu.Unlock()
	}

	// A place in the queue is claimed before the mutex is taken again, because
	// this is the step that may wait and no other writer may be held up by it.
	if err := w.claim(ctx, op); err != nil {
		return err
	}

	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		w.yield()
		return writerErr(op, iqkvs.KindClosed, iqkvs.ErrClosed)
	}
	// merged is the race the claim above opened: a queue that coalesces may
	// have taken this key from somebody else while this write was waiting for a
	// place, and the place it then waited for is not needed after all.
	merged := false
	switch {
	case w.coalescing:
		_, merged = w.items[key]
		w.items[key] = it
		if !merged {
			w.keys.push(key)
		}
	default:
		// Nothing here may merge onto anything, so there is no key to look up
		// and no map to look it up in. The lookup used to happen on this path
		// too, against the nil map a queue that does not coalesce keeps.
		w.writes.push(it)
	}
	w.mu.Unlock()

	if merged {
		w.yield()
	}
	w.signal()
	return nil
}

// claim takes a place in the queue, waiting or failing as the policy says.
//
// A queue with room is the case that happens on almost every write, and it is
// one non-blocking send here. The waiting case needs a choice between three
// channels, and a select over three channels locks all three whether or not the
// queue was ever full, so asking that question on every write charged a queue
// that never filled the whole price of one that did. That is the shape; the
// figures are B-MEM-07's.
//
// Only a queue with no room has to say which refusal this is, and it is the
// same question under either policy: a writer that has been closed will never
// have room again, so [iqkvs.ErrCapacity], whose advice is to wait and try
// again, would be advice to wait for ever. [Writer.Close] closes the stop
// channel under the mutex that records the closure, so a writer this finds open
// was open at that instant, and a capacity error is then the truth about a
// moment during the call rather than a guess about the whole of it.
//
// The context ends a wait rather than refusing a write, so a write that found
// room and never waited is not refused for a context that was already
// cancelled. [Config.CheckContext] is what refuses those, and it does it before
// the queue is reached at all.
func (w *Writer) claim(ctx context.Context, op iqkvs.Operation) error {
	if w.slots.tryAcquire() {
		return nil
	}

	select {
	case <-w.stop:
		return writerErr(op, iqkvs.KindClosed, iqkvs.ErrClosed)
	default:
	}
	if w.whenFull == QueueReject {
		return writerErr(op, iqkvs.KindCapacity, iqkvs.ErrCapacity)
	}

	if w.slots.acquire(ctx, w.stop) {
		return nil
	}
	// Waiting for room in a queue nobody will drain again is waiting for
	// ever, so a close ends the wait rather than outlasting it.
	if err := ctx.Err(); err != nil {
		return err
	}
	return writerErr(op, iqkvs.KindClosed, iqkvs.ErrClosed)
}

// yield returns a claimed place that turned out not to be needed. The token it
// takes back is the one this goroutine put in, so it cannot block.
func (w *Writer) yield() { w.slots.release() }

// signal nudges the drain goroutine without waiting for it.
//
// What it sends is the writer, which is what the goroutine drains with; see
// [Writer.wake] for why the goroutine is handed it here rather than holding it.
// A nudge already pending holds the writer just as well, so a full channel
// loses nothing.
func (w *Writer) signal() {
	select {
	case w.wake <- w:
	default:
	}
}

// ring is the arrival order, as a slice consumed from the front and compacted
// back to the front once the consumed prefix is as long as what remains, so
// that a long-running writer neither copies on every take nor grows without
// bound.
//
// It is a type rather than a pair of fields on [Writer] because the queue holds
// keys in one mode and whole writes in the other, and the two must be the same
// queue in every respect but what they hold. Every method is called with the
// writer's mutex held; the type has no lock of its own.
type ring[T any] struct {
	items []T
	head  int
}

// len reports how many entries are waiting.
func (r *ring[T]) len() int { return len(r.items) - r.head }

// push adds an entry to the back.
func (r *ring[T]) push(v T) { r.items = append(r.items, v) }

// pop removes the oldest entry.
//
// The consumed prefix is folded away once it is as long as what is left, which
// is what keeps the slice proportional to the queue depth rather than to the
// number of writes the queue has ever carried. Folding only when the queue
// empties would be enough for a writer that goes idle and would grow without
// limit on one that never does, because a queue with one entry permanently in
// it never reaches the empty case at all.
//
// The cost is amortised: a fold moves at most as many entries as have been
// popped since the previous fold, so it is a constant per write however long
// the writer runs.
func (r *ring[T]) pop() T {
	v := r.items[r.head]
	// Cleared rather than left behind, so an emptied queue holds nothing alive.
	var zero T
	r.items[r.head] = zero
	r.head++
	switch {
	case r.head == len(r.items):
		// Every place has already been cleared on its way out, so there is
		// nothing here to clear again.
		r.items, r.head = r.items[:0], 0
	case r.head >= len(r.items)-r.head:
		n := copy(r.items, r.items[r.head:])
		// The tail now holds a second reference to everything that moved, and a
		// queue must not keep a value alive twice.
		clear(r.items[n:])
		r.items, r.head = r.items[:n], 0
	}
	return v
}

// pending reports how many writes are waiting, which is the length of whichever
// queue this writer keeps. It is called with the mutex held.
func (w *Writer) pending() int {
	if w.coalescing {
		return w.keys.len()
	}
	return w.writes.len()
}

// drain is the goroutine. It applies the queue in arrival order and lives from
// [NewWriter] to [Writer.Close], or, for a writer nobody closed, until the
// writer is collected.
//
// There is one loop, and the exit Close causes comes out of [Writer.take].
// Stopping is not something the close signal does to this goroutine; it is a
// state the goroutine finds, which is what makes a close that discards an
// accepted write impossible rather than merely unlikely. The close signal only
// wakes it up.
//
// It is handed the writer by each wake rather than holding it, and it lets go
// of it again once it has seen the queue empty, which is what lets a writer
// nobody closed be collected at all; see [Writer.wake]. The other exit, gone
// closed, is that collection: [Writer.releaseOnCollection] closes it, and only
// once nothing can reach the writer, which a writer with a nudge pending in
// wake still can, so the queue it leaves behind is empty.
func drain(wake <-chan *Writer, gone <-chan struct{}, done chan<- struct{}) {
	defer close(done)

	for {
		select {
		case w := <-wake:
			if w.drainQueue() {
				return
			}
		case <-gone:
			return
		}
	}
}

// drainQueue applies waiting writes until the queue is empty, and reports
// whether the writer is finished, meaning closed with nothing left to apply.
func (w *Writer) drainQueue() (finished bool) {
	for {
		it, taken, finished := w.take()
		if !taken {
			return finished
		}
		w.record(w.apply(context.Background(), it))
	}
}

// take removes the oldest waiting write.
//
// When there is none it reports whether the writer is finished, meaning closed
// with an empty queue, and that decision is made here rather than on the close
// signal because this is the mutex that also admits writes and records the
// close. A write accepted before the close was therefore in the queue before
// this saw the queue empty, and a write attempted after it was refused.
//
// An empty queue is also the moment a flush has been waiting for.
func (w *Writer) take() (it queued, taken, finished bool) {
	w.mu.Lock()
	if w.pending() == 0 {
		w.working = false
		w.release()
		done := w.closed
		w.mu.Unlock()
		return queued{}, false, done
	}
	switch {
	case w.coalescing:
		key := w.keys.pop()
		it = w.items[key]
		delete(w.items, key)
	default:
		it = w.writes.pop()
	}
	w.working = true
	w.mu.Unlock()

	// The place is free from the moment the write leaves the queue, not from
	// the moment it lands in the store, so a slow store costs latency rather
	// than queue depth.
	w.slots.release()
	return it, true, false
}

// release wakes every waiting flush. It is called with the mutex held.
func (w *Writer) release() {
	for _, ch := range w.idle {
		close(ch)
	}
	w.idle = nil
}

// apply performs one queued write against the target.
//
// The context is the background one rather than the caller's, because the
// caller's call has already returned and cancelling it must not silently
// discard a write that was acknowledged. The context that governed this write
// was the one that governed the enqueue.
func (w *Writer) apply(ctx context.Context, it queued) error {
	if it.remove {
		return w.target.Delete(ctx, it.key)
	}
	if w.setString != nil {
		return w.setString(ctx, it.key, it.value)
	}
	return w.target.Set(ctx, it.key, []byte(it.value))
}

// record keeps the first error the queue produced.
//
// The first rather than the last, because a store that starts failing usually
// keeps failing and the first failure is the one that says why.
func (w *Writer) record(err error) {
	if err == nil {
		return
	}
	w.mu.Lock()
	if w.err == nil {
		w.err = err
	}
	w.mu.Unlock()
}

// Flush waits until everything queued has been applied, and returns the first
// error the queue produced since the last time it was reported.
//
// This is how a caller finds out that an acknowledged write actually happened,
// and the only way: a write that returned nil has told you nothing beyond that
// the queue accepted it. Flush waits for the queue to be empty rather than for
// one write in particular, so other goroutines writing continuously can keep it
// waiting, and a target that never returns keeps it waiting until the context
// is cancelled.
//
// A closed writer is not an error here, which is what sets this method apart
// from every write on this type. [Writer.Close] drains, so a closed writer has
// nothing outstanding, and nothing outstanding is exactly what a flush reports:
// answering [iqkvs.ErrClosed] instead would say that writes were unaccounted
// for at the moment they had all landed. A flush that arrives while a Close is
// still draining waits for that drain rather than being told the queue is shut,
// for the same reason. Writes, which are a promise to apply something rather
// than a question about what already happened, stay refused.
//
// It matters beyond this type because the front ends forward this answer:
// [ReadMostly.Flush] and [Balanced.Flush] ask the store first, so a closed store
// is still reported closed there, and a writer the caller closed on an open
// store is not.
//
// An error is reported once. Two concurrent flushes do not both receive it.
func (w *Writer) Flush(ctx context.Context) error {
	if ctx == nil {
		return writerErr(iqkvs.OpFlush, iqkvs.KindInvalid, iqkvs.ErrInvalidArgument)
	}
	if w.checkCtx {
		if err := ctx.Err(); err != nil {
			return err
		}
	}

	w.mu.Lock()
	if w.slots == nil || (w.pending() == 0 && !w.working) {
		// Nothing is waiting, either because there is no queue or because it is
		// empty and no write is in flight. A drained writer that has been closed
		// arrives here too, since Close leaves the queue empty and admits
		// nothing after it, so there is no third case for closure to be.
		err := w.reportLocked()
		w.mu.Unlock()
		return err
	}
	ch := make(chan struct{})
	w.idle = append(w.idle, ch)
	w.mu.Unlock()

	select {
	case <-ch:
	case <-ctx.Done():
		w.forget(ch)
		return ctx.Err()
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	return w.reportLocked()
}

// forget drops a flush's channel from the idle list.
//
// A flush that gave up on its context is no longer waiting for anything, and a
// channel left behind would be held until the queue next empties, which on a
// writer that is never idle is for ever. It is not an error for the channel to
// have gone already: the queue may have emptied while the context was being
// cancelled, and the flush reports the cancellation either way, which leaves
// the queue's own error pending for whoever asks next rather than losing it.
func (w *Writer) forget(ch chan struct{}) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if i := slices.Index(w.idle, ch); i >= 0 {
		w.idle = slices.Delete(w.idle, i, i+1)
	}
}

// reportLocked hands back the pending error and clears it. It is called with
// the mutex held.
func (w *Writer) reportLocked() error {
	err := w.err
	w.err = nil
	return err
}

// Pending reports how many writes are waiting to be applied.
//
// It is a sample rather than a promise, and what it counts follows the mode. A
// coalescing queue counts keys, so a key written five times while it waited is
// one pending write, which is the point of coalescing; a default queue counts
// the writes it accepted, so the same five are five. It is therefore also how
// far the queue is from full, since a place is claimed for each of the things
// counted here.
func (w *Writer) Pending() int {
	if w.slots == nil {
		return 0
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.pending()
}

// Close drains the queue, stops the goroutine and returns the first error the
// queue produced and has not already reported.
//
// It drains rather than discards, because discarding acknowledged writes at the
// moment a program shuts down cleanly is the worst possible time to lose them.
// It therefore takes as long as the writes still waiting take to apply. The
// drain goroutine stops only when it finds the queue empty and the writer
// closed, and it finds both in the same critical section that admits a write,
// so a write accepted before the close is applied whatever the two goroutines
// were doing at the time. Writes arriving during the drain are refused with
// [iqkvs.ErrClosed], and a caller already blocked on a full queue is released
// with the same error rather than waiting for a drain that will not reach
// them.
//
// It is idempotent, and every call keeps the same promise: a second Close, from
// this goroutine or another, returns when the queue has been drained rather
// than when it finds that somebody else is draining it. A caller who closes on
// a shutdown path and does not know whether they are first would otherwise be
// told the writes had landed at the moment they had not. The error goes to
// whichever call reaches it first, as it does for two concurrent flushes.
//
// It does not close the store behind it, which the writer borrowed rather than
// owns.
func (w *Writer) Close() error {
	w.mu.Lock()
	if !w.closed {
		w.closed = true
		if w.slots != nil {
			// Closed under the mutex that records the closure, rather than
			// after releasing it. [Writer.claim] asks this channel, without the
			// mutex, whether a queue it found full will ever have room again,
			// and between the two there was a window in which the writer was
			// shut and the channel still said otherwise, so a write arriving
			// then was told to wait and try again on a writer that would never
			// take it. The two facts are now one.
			close(w.stop)
			// The backstop is for a writer nobody closes, and this one is being
			// closed. It comes down while the writer is certainly reachable,
			// since this is running on it, which is when taking it down is
			// certain to work; left up, it would close gone under a writer
			// started in a synctest bubble from outside the bubble, which is a
			// fatal error, whenever the collector got round to it.
			w.backstop.Stop()
		}
	}
	w.mu.Unlock()

	if w.slots == nil {
		// There is no queue and no goroutine, so there is nothing to drain and
		// nothing to wait for.
		return nil
	}
	// The drain goroutine finds the writer closed the next time it sees the
	// queue empty. It may be waiting for a wake with the queue already empty,
	// so this is the wake; a pending one would do as well, which is why a full
	// channel is not a problem here either.
	w.signal()
	<-w.done

	w.mu.Lock()
	defer w.mu.Unlock()
	return w.reportLocked()
}

// isClosed reports whether Close has been called.
func (w *Writer) isClosed() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.closed
}

// writerErr builds the writer's errors.
//
// It mirrors the store's own error builder rather than sharing it, because a
// writer stands in front of a store it did not build and which need not be one
// of this package's at all.
func writerErr(op iqkvs.Operation, kind iqkvs.ErrorKind, err error) error {
	retry := iqkvs.RetryNever
	if kind == iqkvs.KindCapacity {
		// A full queue is emptying itself as we speak, so waiting is the one
		// thing that helps.
		retry = iqkvs.RetryBackoff
	}
	return &iqkvs.OpError{
		Operation: op, Driver: "memory", Kind: kind, Retry: retry, Err: err,
	}
}
