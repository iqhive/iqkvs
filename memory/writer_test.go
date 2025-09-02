package memory_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/goutil"
	"github.com/iqhive/iqkvs/memory"
)

// errTargetRefused is what the target returns for the key a test wants to fail,
// so that a test can watch an acknowledged write fail after the fact.
var errTargetRefused = errors.New("the target refused this write")

// gatedTarget is a real store whose writes take exactly as long as the test
// says they do.
//
// The gate is what makes every assertion here about the queue deterministic:
// while it is shut the drain goroutine is stopped inside one write, so a test
// knows precisely what is still waiting rather than racing the drainer. It
// deliberately does not implement iqkvs.StringWriter, so these tests exercise
// the []byte path into the target; TestWriterOverARealStore covers the other.
//
// The gate opens in two ways, because the queue's order depends on where the
// drain goroutine has got to and one of the two places is only reachable by
// letting it move on. [gatedTarget.open] releases every write from here on;
// [gatedTarget.step] releases exactly one, leaving the gate shut behind it.
type gatedTarget struct {
	store   *memory.ReadMostly
	hold    chan struct{}
	failKey string

	mu  sync.Mutex
	log []string
}

func newGatedTarget(t *testing.T, shut bool) *gatedTarget {
	t.Helper()
	g := &gatedTarget{
		store: memory.NewReadMostly(memory.Config{}),
		hold:  make(chan struct{}),
	}
	if !shut {
		close(g.hold)
	}
	t.Cleanup(func() { _ = g.store.Close() })
	return g
}

// open lets every waiting and future write through.
func (g *gatedTarget) open() { close(g.hold) }

// step lets exactly one waiting write through and leaves the gate shut.
//
// The channel is unbuffered, so this returns only once a write has taken the
// token, which is what makes the caller's next line true rather than merely
// likely. It therefore requires a write to be waiting inside the target: called
// with none, it is a test that hangs rather than a test that lies.
func (g *gatedTarget) step() { g.hold <- struct{}{} }

func (g *gatedTarget) Set(ctx context.Context, key string, value []byte) error {
	<-g.hold
	if key != "" && key == g.failKey {
		return errTargetRefused
	}
	g.append("set " + key + "=" + string(value))
	return g.store.Set(ctx, key, value)
}

func (g *gatedTarget) Delete(ctx context.Context, key string) error {
	<-g.hold
	g.append("del " + key)
	return g.store.Delete(ctx, key)
}

func (g *gatedTarget) append(entry string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.log = append(g.log, entry)
}

// applied returns what the target was actually asked to do, in order.
func (g *gatedTarget) applied() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.log)
}

func (g *gatedTarget) value(t *testing.T, key string) (string, bool) {
	t.Helper()
	v, ok, err := g.store.Get(t.Context(), key)
	if err != nil {
		t.Fatalf("reading %q back: %v", key, err)
	}
	return string(v), ok
}

func writerConfig(depth int, whenFull memory.QueueFullPolicy) memory.Config {
	return memory.Config{Writer: memory.WriterConfig{QueueDepth: depth, WhenFull: whenFull}}
}

// coalescingConfig is writerConfig with the option under test switched on, so
// that every test below says in its first two lines which of the two modes it
// is about and no test gets one of them by accident.
func coalescingConfig(depth int, whenFull memory.QueueFullPolicy) memory.Config {
	cfg := writerConfig(depth, whenFull)
	cfg.Writer.Coalescing = true
	return cfg
}

// What a caller buys by asking for coalescing, and the one thing about it they
// cannot see from outside: while two writes to one key are both waiting, the
// store is asked to perform one write, and it is the later one. The count of
// writes matters as much as the surviving value, because a queue that applied
// both in order would leave the same value behind and none of the saving, which
// is exactly what the default queue does and what the test below this one
// pins. The interleaved key proves the surviving write keeps its place in the
// queue rather than moving to the back, which is what stops a key written in a
// loop from starving the keys behind it.
func TestWriterCoalescesWritesToOneKeyAndTheLastOneWins(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newGatedTarget(t, true)
		w := memory.NewWriter(g, coalescingConfig(8, memory.QueueBlock))
		ctx := t.Context()

		// This one is taken out of the queue immediately and stops the drain
		// goroutine inside the target, so everything after it stays waiting.
		mustWrite(t, w.SetString(ctx, "stall", "s"))
		synctest.Wait()

		mustWrite(t, w.SetString(ctx, "k", "1"))
		mustWrite(t, w.SetString(ctx, "other", "o"))
		mustWrite(t, w.SetString(ctx, "k", "2"))
		mustWrite(t, w.SetString(ctx, "k", "3"))
		synctest.Wait()

		if pending := w.Pending(); pending != 2 {
			t.Errorf("Pending = %d after four writes to two keys; the queue did not coalesce", pending)
		}

		g.open()
		if err := w.Flush(ctx); err != nil {
			t.Fatalf("Flush: %v", err)
		}

		want := []string{"set stall=s", "set k=3", "set other=o"}
		if got := g.applied(); !slices.Equal(got, want) {
			t.Errorf("the target was asked to do %q, want %q", got, want)
		}
		if v, ok := g.value(t, "k"); !ok || v != "3" {
			t.Errorf("k = %q, %v; the last write did not win", v, ok)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})
}

// A delete is the last thing a caller said about a key just as a write is, so
// where writes coalesce it must coalesce with a write that is still waiting. If
// it did not, the store would be asked to store a value that the caller had
// already removed, and anything watching the store would see a value appear
// that never existed as far as the caller was concerned. What it must not do,
// in either mode, is overtake the set it arrived after, which is the ordering
// the test after next pins.
func TestWriterDeleteCoalescesOntoAWaitingWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newGatedTarget(t, true)
		w := memory.NewWriter(g, coalescingConfig(8, memory.QueueBlock))
		ctx := t.Context()

		mustWrite(t, w.SetString(ctx, "stall", "s"))
		synctest.Wait()

		mustWrite(t, w.SetString(ctx, "k", "doomed"))
		mustWrite(t, w.Delete(ctx, "k"))
		synctest.Wait()

		g.open()
		if err := w.Flush(ctx); err != nil {
			t.Fatalf("Flush: %v", err)
		}

		want := []string{"set stall=s", "del k"}
		if got := g.applied(); !slices.Equal(got, want) {
			t.Errorf("the target was asked to do %q, want %q", got, want)
		}
		if v, ok := g.value(t, "k"); ok {
			t.Errorf("k is present as %q after a queued delete", v)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})
}

// The default queue applies every write it accepted, in the order it accepted
// them. This is the mode a caller who never read [memory.WriterConfig] gets, so
// it is the one that has to hold no surprises: the queue changes when a write
// becomes visible and nothing else about it, which means the store is asked to
// perform both writes to a key that was written twice, in that order. The
// interleaved key is here for the same reason it is in the coalescing test, so
// that the two can be compared line by line.
func TestWriterAppliesEveryWriteInArrivalOrderUnlessAskedToCoalesce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newGatedTarget(t, true)
		w := memory.NewWriter(g, writerConfig(8, memory.QueueBlock))
		ctx := t.Context()

		// Taken out of the queue at once and stopped inside the target, so
		// everything after it stays waiting and the queue's own choices, rather
		// than the drainer's speed, decide what the target is asked to do.
		mustWrite(t, w.SetString(ctx, "stall", "s"))
		synctest.Wait()

		mustWrite(t, w.SetString(ctx, "k", "1"))
		mustWrite(t, w.SetString(ctx, "other", "o"))
		mustWrite(t, w.SetString(ctx, "k", "2"))
		mustWrite(t, w.SetString(ctx, "k", "3"))
		synctest.Wait()

		if pending := w.Pending(); pending != 4 {
			t.Errorf("Pending = %d after four writes to two keys; "+
				"a queue nobody asked to coalesce merged them", pending)
		}

		g.open()
		if err := w.Flush(ctx); err != nil {
			t.Fatalf("Flush: %v", err)
		}

		want := []string{"set stall=s", "set k=1", "set other=o", "set k=2", "set k=3"}
		if got := g.applied(); !slices.Equal(got, want) {
			t.Errorf("the target was asked to do %q, want %q", got, want)
		}
		if v, ok := g.value(t, "k"); !ok || v != "3" {
			t.Errorf("k = %q, %v; the last write did not win", v, ok)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})
}

// What a coalescing queue changes about the order writes reach the store, which
// the type documentation now states because a caller can see it and a
// subscriber is told about it. The surviving write to a key is applied at the
// place the first write to that key claimed, not at the place the write that
// survived would have taken, so a write to another key made between the two is
// applied after it. That is the same property as "the key keeps its position in
// the queue", said from the side a caller watches, and it is the reason a key
// written in a loop cannot starve the keys behind it.
//
// Both modes are asserted here rather than one, because the claim is a
// difference between them: the default queue is the one that does apply the
// surviving writes in the order the caller made them, and a reader who has only
// the coalescing half cannot tell whether the order they are looking at is the
// option's doing or the queue's.
func TestACoalescedWriteKeepsThePlaceTheFirstWriteToItsKeyClaimed(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  memory.Config
		// want is what the target is asked to do, after the write that holds
		// the drain goroutine still inside it.
		want []string
	}{
		{
			"default", writerConfig(8, memory.QueueBlock),
			[]string{"set stall=s", "set k=1", "set other=o", "set k=2"},
		},
		{
			"coalescing", coalescingConfig(8, memory.QueueBlock),
			[]string{"set stall=s", "set k=2", "set other=o"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := newGatedTarget(t, true)
				w := memory.NewWriter(g, tc.cfg)
				ctx := t.Context()

				// Taken out of the queue at once and stopped inside the target,
				// so the three writes below are all waiting together and the
				// queue's own choice of order is what the target sees.
				mustWrite(t, w.SetString(ctx, "stall", "s"))
				synctest.Wait()

				mustWrite(t, w.SetString(ctx, "k", "1"))
				mustWrite(t, w.SetString(ctx, "other", "o"))
				mustWrite(t, w.SetString(ctx, "k", "2"))
				synctest.Wait()

				g.open()
				if err := w.Flush(ctx); err != nil {
					t.Fatalf("Flush: %v", err)
				}
				if got := g.applied(); !slices.Equal(got, tc.want) {
					t.Errorf("the target was asked to do %q, want %q: the surviving write to k "+
						"did not keep the place the first write to k claimed", got, tc.want)
				}
				if v, ok := g.value(t, "k"); !ok || v != "2" {
					t.Errorf("k = %q, %v; the last write did not win", v, ok)
				}
				if err := w.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
			})
		})
	}
}

// The order a caller can rely on between two keys, and the order they cannot.
//
// The same three writes, a key, then a different key, then the first key again,
// are driven from the two places the drain goroutine can be in when the second
// write to k arrives. In one the first write to k is still in the queue, so the
// second merges into the place k already holds and reaches the store ahead of
// the write to the other key. In the other the first write to k has already been
// taken out of the queue and is inside the target, so there is nothing to merge
// onto, k claims a fresh place at the back, and the write to the other key
// reaches the store first. Nothing but timing chooses between them: every
// setting here is the default one bar the queue depth, without which there is no
// queue for anything to wait in, and the option the test is about, and the two
// positions are what a caller doing nothing unusual gets. They put the write to
// the other key on opposite sides of the surviving write to k. That is why [memory.Writer] says the order in
// which writes to two different keys reach the store is not specified when
// writes coalesce, rather than saying the merge keeps the first write's place
// and leaving a caller to infer an order between keys from it.
//
// A default queue is the control. It applies what it accepted in the order it
// accepted it, so the drain goroutine's position changes nothing there, and the
// four cases together are what makes this a difference between the modes rather
// than a fact about queues.
//
// Each case says how much is waiting when the gate opens, because that is what
// says which of the two positions the case actually reached: a coalescing queue
// holding two entries after three writes has merged, and one holding two after
// two writes has not.
func TestACoalescingQueueFixesNoOrderBetweenTwoDifferentKeys(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  memory.Config
		// taken releases the write to k into the target before the writes that
		// follow are made, which is the position in which k holds no place for
		// a later write to it to merge into.
		taken bool
		// pending is how much is waiting when the gate opens, and want is what
		// the target is asked to do once it has.
		pending int
		want    []string
	}{
		{
			"default with the first write to k still queued",
			writerConfig(8, memory.QueueBlock), false, 3,
			[]string{"set stall=s", "set k=1", "set other=o", "set k=2"},
		},
		{
			"default with the first write to k already taken",
			writerConfig(8, memory.QueueBlock), true, 2,
			[]string{"set stall=s", "set k=1", "set other=o", "set k=2"},
		},
		{
			"coalescing with the first write to k still queued",
			coalescingConfig(8, memory.QueueBlock), false, 2,
			[]string{"set stall=s", "set k=2", "set other=o"},
		},
		{
			"coalescing with the first write to k already taken",
			coalescingConfig(8, memory.QueueBlock), true, 2,
			[]string{"set stall=s", "set k=1", "set other=o", "set k=2"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := newGatedTarget(t, true)
				w := memory.NewWriter(g, tc.cfg)
				ctx := t.Context()

				// Taken out of the queue at once and stopped inside the target,
				// so what follows waits in the queue rather than racing the
				// drain goroutine.
				mustWrite(t, w.SetString(ctx, "stall", "s"))
				synctest.Wait()

				mustWrite(t, w.SetString(ctx, "k", "1"))
				if tc.taken {
					// One write through the gate, which is the stall. The drain
					// goroutine then takes k out of the queue and stops inside
					// it, so k holds no place in the queue at all.
					g.step()
					synctest.Wait()
					if pending := w.Pending(); pending != 0 {
						t.Fatalf("Pending = %d; the write to k has not left the queue, "+
							"so this case is the other one", pending)
					}
				}
				mustWrite(t, w.SetString(ctx, "other", "o"))
				mustWrite(t, w.SetString(ctx, "k", "2"))
				synctest.Wait()

				if pending := w.Pending(); pending != tc.pending {
					t.Fatalf("Pending = %d, want %d: the queue is not in the state this case is about",
						pending, tc.pending)
				}

				g.open()
				if err := w.Flush(ctx); err != nil {
					t.Fatalf("Flush: %v", err)
				}
				if got := g.applied(); !slices.Equal(got, tc.want) {
					t.Errorf("the target was asked to do %q, want %q", got, tc.want)
				}

				// What holds in all four, and what [memory.Writer] offers in
				// place of an order between two keys: the last write to a key
				// wins, and the writes to one key reach the store in the order
				// they were made.
				if v, ok := g.value(t, "k"); !ok || v != "2" {
					t.Errorf("k = %q, %v; the last write to k did not win", v, ok)
				}
				if v, ok := g.value(t, "other"); !ok || v != "o" {
					t.Errorf("other = %q, %v", v, ok)
				}
				if err := w.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
			})
		})
	}
}

// recordingStore is a real store that keeps the order it was asked to write in.
//
// It is a target rather than an assertion on the store's contents because the
// order two different keys reached the store cannot be read back out of it
// afterwards: both are there, and nothing says which arrived first.
type recordingStore struct {
	store *memory.Balanced

	mu   sync.Mutex
	keys []string
}

func newRecordingStore(t *testing.T) *recordingStore {
	t.Helper()
	r := &recordingStore{store: memory.NewBalanced(memory.Config{})}
	t.Cleanup(func() { _ = r.store.Close() })
	return r
}

func (r *recordingStore) Set(ctx context.Context, key string, value []byte) error {
	r.mu.Lock()
	r.keys = append(r.keys, key)
	r.mu.Unlock()
	return r.store.Set(ctx, key, value)
}

func (r *recordingStore) Delete(ctx context.Context, key string) error {
	r.mu.Lock()
	r.keys = append(r.keys, key)
	r.mu.Unlock()
	return r.store.Delete(ctx, key)
}

// asked returns the keys the queue asked this store to write, in order.
func (r *recordingStore) asked() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.keys)
}

// The order a default queue keeps is an order in the store, and it is not an
// order in the store's event stream.
//
// The two used to be documented as one thing, and only the first of them is
// true. A subscriber's queues are chosen by key, and it drains them by index, so
// which of two keys it hears about first is decided by where the hash put them
// and not by which was written first; see [memory.Balanced.Watch]. Nothing a
// queue in front of the store does can change that, because the queue is
// finished with a write before the store publishes it.
//
// One role and one engine, because the queues being drained belong to the store
// rather than to the table under it: every engine here publishes into the same
// hub, so a second role would run the same code with a different table beneath
// it and establish nothing this one does not.
//
// So both halves are checked in the same trial. The target records the order the
// queue asked for, which must be the order the caller wrote in every trial, and
// the subscriber records the order it was told about, which must break away from
// it in at least one. Eight keys make a single trial almost conclusive on its
// own, since a stripe order that happened to agree with the write order for all
// eight is one arrangement in forty thousand, and the trials are repeated
// because "almost" is not a word a test should rest on. A store that grew an
// order between keys, which is the mechanism the deleted claim would have
// needed, fails this.
//
// The queue is the default mode, which is what the claim was about, at a depth
// deep enough to hold the burst so that nothing here depends on how far the
// drain goroutine had got. Everything else is the default configuration.
func TestADefaultQueueOrdersTheStoreAndNotTheSubscriber(t *testing.T) {
	const (
		keys   = 8
		trials = 20
		// subscriberLimit is how long the subscriber half waits for the events
		// the writes have already published. Nothing but a broken stream waits
		// at all, so it is set to be unreachable on a machine under load rather
		// than tuned to anything.
		subscriberLimit = 30 * time.Second
	)
	written := make([]string, keys)
	for i := range written {
		written[i] = "key-" + strconv.Itoa(i)
	}

	broke := 0
	for trial := range trials {
		// A deadline rather than a plain cancellation, because the subscriber
		// half below ranges over the stream and a stream that stops has nothing
		// to end the range: the goroutine parks on the hub's channel and the
		// package timeout kills the whole run with a stack dump instead of this
		// test failing with a message about the events that never arrived. The
		// limit is generous and no run reaches it, since every write has been
		// applied and published before the range begins; what reaches it is a
		// defect in the stream, which is half of what this test is for.
		ctx, cancel := context.WithTimeout(t.Context(), subscriberLimit)

		target := newRecordingStore(t)
		// Subscribed before the first write, because a subscription describes
		// the store from the moment it is taken and these writes are what it is
		// for.
		events := target.store.Watch(ctx, iqkvs.WatchOptions{})

		w := memory.NewWriter(target, writerConfig(keys*2, memory.QueueBlock))
		for _, k := range written {
			mustWrite(t, w.SetString(ctx, k, "v"))
		}
		// Close drains, so every write has reached the store and been published
		// before either order below is read.
		if err := w.Close(); err != nil {
			t.Fatalf("trial %d: Close: %v", trial, err)
		}

		if asked := target.asked(); !slices.Equal(asked, written) {
			t.Fatalf("trial %d: the queue asked the store for %v, and the caller wrote %v",
				trial, asked, written)
		}

		var told []string
		for e, err := range events {
			if err != nil {
				t.Fatalf("trial %d: watching: %v", trial, err)
			}
			if e.Type != iqkvs.EventPut {
				t.Fatalf("trial %d: the stream carried a %v for %q, and these writes are puts",
					trial, e.Type, e.Key)
			}
			told = append(told, e.Key)
			if len(told) == keys {
				break
			}
		}
		cancel()

		if len(told) != keys {
			t.Fatalf("trial %d: the subscriber was told about %d of the %d keys and then the stream "+
				"stopped, so the order it was told them in says nothing: %v", trial, len(told), keys, told)
		}
		if !slices.Equal(told, written) {
			broke++
		}
	}

	if broke == 0 {
		t.Errorf("the subscriber was told about the eight keys in the order they were written in "+
			"all %d trials, so the store now fixes an order between keys that it documents "+
			"itself as not fixing", trials)
	}
	t.Logf("the subscriber's order differed from the write order in %d of %d trials", broke, trials)
}

// A queued delete is never applied before a set of the same key that arrived
// before it. Where writes coalesce the two become one delete, which the test
// above pins; where they do not, both are applied and the order is the only
// thing deciding whether the key ends up absent or holding the value the caller
// removed. A queue that reordered them would leave the store holding a value
// its caller had deleted, with nothing outstanding to say so.
func TestWriterAppliesAQueuedDeleteAfterTheSetItFollows(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newGatedTarget(t, true)
		w := memory.NewWriter(g, writerConfig(8, memory.QueueBlock))
		ctx := t.Context()

		mustWrite(t, w.SetString(ctx, "stall", "s"))
		synctest.Wait()

		mustWrite(t, w.SetString(ctx, "k", "doomed"))
		mustWrite(t, w.Delete(ctx, "k"))
		synctest.Wait()

		g.open()
		if err := w.Flush(ctx); err != nil {
			t.Fatalf("Flush: %v", err)
		}

		want := []string{"set stall=s", "set k=doomed", "del k"}
		if got := g.applied(); !slices.Equal(got, want) {
			t.Errorf("the target was asked to do %q, want %q", got, want)
		}
		if v, ok := g.value(t, "k"); ok {
			t.Errorf("k is present as %q after a queued delete", v)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})
}

// A flush means the same thing in both modes, which is the whole of what a
// caller has to be able to rely on when they switch the option on: everything
// that arrived before the flush has been applied, and the store holds the last
// thing the caller said about every key, including the key they deleted. The
// modes disagree about how many writes the store performs on the way there and
// about nothing else, so the resulting state is asserted once and the count of
// applications is asserted per mode. A mode whose count matched the other's
// would mean the option had done nothing.
func TestAFlushSeesEveryWriteThatArrivedBeforeItInEitherMode(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  memory.Config
		// applied is the writes the target performs: one per write accepted
		// when nothing merges, and one per key waiting plus the one already in
		// flight when things do.
		applied int
	}{
		{"default", writerConfig(16, memory.QueueBlock), 7},
		{"coalescing", coalescingConfig(16, memory.QueueBlock), 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := newGatedTarget(t, true)
				w := memory.NewWriter(g, tc.cfg)
				ctx := t.Context()

				mustWrite(t, w.SetString(ctx, "stall", "s"))
				synctest.Wait()

				mustWrite(t, w.SetString(ctx, "a", "1"))
				mustWrite(t, w.SetString(ctx, "b", "1"))
				mustWrite(t, w.SetString(ctx, "a", "2"))
				mustWrite(t, w.SetString(ctx, "c", "1"))
				mustWrite(t, w.Delete(ctx, "b"))
				mustWrite(t, w.SetString(ctx, "a", "3"))
				synctest.Wait()

				g.open()
				if err := w.Flush(ctx); err != nil {
					t.Fatalf("Flush: %v", err)
				}

				if pending := w.Pending(); pending != 0 {
					t.Errorf("Pending = %d after Flush returned; the flush did not wait", pending)
				}
				if v, ok := g.value(t, "a"); !ok || v != "3" {
					t.Errorf("a = %q, %v after Flush, want the last value written", v, ok)
				}
				if v, ok := g.value(t, "b"); ok {
					t.Errorf("b is present as %q after Flush; the queued delete was not applied", v)
				}
				if v, ok := g.value(t, "c"); !ok || v != "1" {
					t.Errorf("c = %q, %v after Flush, want the only value written to it", v, ok)
				}
				if got := len(g.applied()); got != tc.applied {
					t.Errorf("the target performed %d writes, want %d: %q", got, tc.applied, g.applied())
				}
				if err := w.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
			})
		})
	}
}

// A place in the queue is claimed per waiting key when writes coalesce and per
// accepted write when they do not, which is the part of the option a caller
// feels before they feel anything else: the burst that fits in a coalescing
// queue fills a default one. Both halves of that have to be true. A queue that
// claimed one place per key without merging would apply a write it had no room
// for or lose one it had accepted; a queue that claimed one per write while
// merging would refuse a write it had already made room for.
//
// The rejecting policy is what makes the difference a value the test can
// compare rather than a state it has to infer, and the queue is one deep so
// that the second write to the key is exactly the one that does not fit.
func TestAPlaceInTheQueueIsClaimedPerWriteUnlessWritesCoalesce(t *testing.T) {
	for _, tc := range []struct {
		name    string
		cfg     memory.Config
		refused bool
		want    string
	}{
		{"default", writerConfig(1, memory.QueueReject), true, "1"},
		{"coalescing", coalescingConfig(1, memory.QueueReject), false, "2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := newGatedTarget(t, true)
				w := memory.NewWriter(g, tc.cfg)
				ctx := t.Context()

				// This one leaves the queue as the drain goroutine takes it, so
				// the one place is free again before the writes under test.
				mustWrite(t, w.SetString(ctx, "stall", "s"))
				synctest.Wait()

				mustWrite(t, w.SetString(ctx, "k", "1"))
				err := w.SetString(ctx, "k", "2")
				switch {
				case tc.refused && !errors.Is(err, iqkvs.ErrCapacity):
					t.Errorf("the second write to a waiting key returned %v, "+
						"want ErrCapacity: it took a place the queue did not have", err)
				case !tc.refused && err != nil:
					t.Errorf("the second write to a waiting key returned %v, "+
						"want nil: it merges and needs no place of its own", err)
				}
				if pending := w.Pending(); pending != 1 {
					t.Errorf("Pending = %d, want 1", pending)
				}

				g.open()
				if err := w.Flush(ctx); err != nil {
					t.Fatalf("Flush: %v", err)
				}
				if v, ok := g.value(t, "k"); !ok || v != tc.want {
					t.Errorf("k = %q, %v, want %q: the store holds neither what was "+
						"accepted nor what was refused", v, ok, tc.want)
				}
				if err := w.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
			})
		})
	}
}

// A write to a closed writer is refused as closed and not as full, in both
// modes and under both policies. A caller told the queue is full is told to
// wait and try again, and a queue that was full when it was closed will never
// have room again.
//
// The rejecting policy is the one that has got this wrong, and a queue that
// does not coalesce is where it can: a write there claims its place without
// asking whether the writer is closed, because the only reason to ask under the
// mutex first is a merge that would make the claim unnecessary. The blocking
// policy learned the answer from the same select it waited in, so the two
// policies once got it from different places and only one of them was checked
// here. They are now one question, asked where it arises, which is a queue with
// no room; both are asked here so that neither can lose it again.
//
// The queue is one deep and holds a write throughout, so it is full at the
// moment of the close rather than merely closed.
func TestAWriteToAClosedWriterIsRefusedAsClosedAndNotAsFull(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  memory.Config
	}{
		{"default rejecting", writerConfig(1, memory.QueueReject)},
		{"coalescing rejecting", coalescingConfig(1, memory.QueueReject)},
		{"default blocking", writerConfig(1, memory.QueueBlock)},
		{"coalescing blocking", coalescingConfig(1, memory.QueueBlock)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := newGatedTarget(t, true)
				w := memory.NewWriter(g, tc.cfg)
				ctx := t.Context()

				mustWrite(t, w.SetString(ctx, "stall", "s"))
				synctest.Wait()
				// This one holds the queue's only place from here on, so the
				// close below happens with the queue full.
				mustWrite(t, w.SetString(ctx, "held", "v"))

				closed := make(chan error, 1)
				go func() { closed <- w.Close() }()
				// The close is now waiting for a drain that cannot proceed
				// until the target is let go, which is the whole of the window
				// this is about.
				synctest.Wait()

				err := w.SetString(ctx, "late", "v")
				if !errors.Is(err, iqkvs.ErrClosed) {
					t.Errorf("a write to a closed writer with a full queue returned %v, "+
						"want ErrClosed; a caller told to wait for room will never get it", err)
				}
				if errors.Is(err, iqkvs.ErrCapacity) {
					t.Error("the refusal was a capacity error, whose advice is to wait and try " +
						"again on a writer that will never take another write")
				}

				g.open()
				if err := <-closed; err != nil {
					t.Fatalf("Close: %v", err)
				}
				if v, ok := g.value(t, "held"); !ok || v != "v" {
					t.Errorf("held = %q, %v; the close discarded a write it had accepted", v, ok)
				}
				if _, ok := g.value(t, "late"); ok {
					t.Error("late is present; a write refused as closed was applied anyway")
				}
			})
		})
	}
}

// Coalescing asked for without a queue is refused, at this door as well as at
// [memory.Config.Validate]'s.
//
// A pass-through never holds two writes to one key at once, so there is nothing
// for the merge to do and the field would be set and never read. It was
// accepted here once, on the grounds that the option also governed batches and
// a store takes batches whether or not it has a queue. Nothing coalesces a
// batch, so that was a reason built on a thing that does not exist, and it left
// the one caller who most needed telling, the one who asked for the merge and
// forgot the queue, with a store that saved them nothing and never said so.
//
// Both doors are asked here, because a refusal that reaches the configuration
// and misses the constructor is how the option became unreachable in the first
// place, only pointing the other way.
func TestAskingToCoalesceWithoutAQueueIsRefusedAtBothDoors(t *testing.T) {
	cfg := coalescingConfig(0, memory.QueueBlock)

	err := cfg.Validate(memory.EngineStriped)
	if err == nil {
		t.Fatal("Validate accepted a coalescing writer with no queue to merge in")
	}
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("the refusal does not wrap ErrInvalidArgument: %v", err)
	}
	for _, want := range []string{"Writer.Coalescing", "Writer.QueueDepth"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal does not name %s, so a caller cannot tell what to change: %v",
				want, err)
		}
	}

	g := newGatedTarget(t, false)
	func() {
		defer func() {
			if recover() == nil {
				t.Error("NewWriter built a coalescing queue with no queue to merge in, " +
					"which Validate refuses")
			}
		}()
		_ = memory.NewWriter(g, cfg)
	}()
}

// The option is reachable from every public constructor that has a queue to put
// it in, and it merges when it gets there.
//
// This is the test the last round did not have. Coalescing was implemented in
// the managed writer, tested against it through [memory.NewWriter], documented
// as a store option, and refused by [memory.Config.Validate] for every engine
// at every queue depth, so the two store constructors panicked on the only
// configuration that would have used it. A working feature behind a message
// saying it does not exist is worse than either an unimplemented one or an
// unwired one, because the message is what a caller believes.
//
// The proof that it merges is that a burst to one key does not fill the queue.
// A place is claimed per waiting key when writes coalesce, so one key can never
// need more than one place however long the burst is, and a rejecting queue two
// deep therefore refuses none of it. The same burst through the same queue with
// the option off claims a place per write and is refused, which is the half
// that says this test is measuring the option rather than the drain goroutine
// keeping up, and it is asserted rather than assumed below.
//
// It runs at the default configuration except for the queue, which is the
// option under test, and the rejecting policy, which is what turns a queue that
// filled into an answer rather than a wait.
func TestEveryPublicConstructorReachesACoalescingWriter(t *testing.T) {
	const burst = 20_000

	// Two deep rather than one, so that the arrival of the drain goroutine
	// cannot be what makes room: a coalescing queue needs one place for the one
	// key and has a spare it never uses.
	cfg := coalescingConfig(2, memory.QueueReject)

	// A burst to one key through w, reporting how many writes were refused for
	// want of room.
	rejected := func(t *testing.T, w *memory.Writer) int {
		t.Helper()
		ctx := t.Context()
		full := 0
		for i := range burst {
			err := w.SetString(ctx, "hot", strconv.Itoa(i))
			switch {
			case err == nil:
			case errors.Is(err, iqkvs.ErrCapacity):
				full++
			default:
				t.Fatalf("write %d: %v", i, err)
			}
		}
		return full
	}

	for _, c := range []struct {
		name  string
		build func(t *testing.T) *memory.Writer
	}{
		{"NewReadMostly", func(t *testing.T) *memory.Writer {
			s := memory.NewReadMostly(cfg)
			t.Cleanup(func() { _ = s.Close() })
			return s.Writer()
		}},
		{"NewBalanced", func(t *testing.T) *memory.Writer {
			s := memory.NewBalanced(cfg)
			t.Cleanup(func() { _ = s.Close() })
			return s.Writer()
		}},
		{"NewWriter", func(t *testing.T) *memory.Writer {
			w := memory.NewWriter(newGatedTarget(t, false), cfg)
			t.Cleanup(func() { _ = w.Close() })
			return w
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			if full := rejected(t, c.build(t)); full != 0 {
				t.Errorf("a burst of %d writes to one key filled a coalescing queue %d times; "+
					"this writer is not merging", burst, full)
			}
		})
	}

	// The control. Without the option the same burst through the same queue
	// claims a place per write, so it is refused, which is what says the
	// assertion above is about coalescing and not about a fast target.
	t.Run("the same burst without the option", func(t *testing.T) {
		plain := writerConfig(2, memory.QueueReject)
		s := memory.NewBalanced(plain)
		t.Cleanup(func() { _ = s.Close() })
		if full := rejected(t, s.Writer()); full == 0 {
			t.Errorf("a burst of %d writes to one key never filled a queue two deep with "+
				"coalescing off, so the test above proves nothing", burst)
		}
	})
}

// Switching coalescing on does not change what the store's descriptor promises.
//
// [memory.WriterConfig.Coalescing] used to tell a future agent that a store
// turning this on has to change its watch descriptor in the same commit. It
// does not, and following that instruction would have meant weakening a promise
// the store still keeps. A write that was merged away is never performed, so it
// is not a change the store made, and the descriptor's subject is the changes
// the store made rather than the calls the caller wrote. This is the test that
// sentence now names, so the two cannot drift apart again.
//
// Every field, because the sentence it holds up says byte for byte. This used
// to compare two descriptors formatted with %+v, which is not the descriptor:
// [iqkvs.Descriptor] has a String method, so both verbs hand back its one-line
// summary and the comparison saw the driver, the implementation, the profile,
// the consistency, the durability and the probed flag. Everything else was
// invisible, and a store that dropped a capability the moment coalescing was
// switched on passed this test.
func TestSwitchingCoalescingOnDoesNotChangeTheDescriptor(t *testing.T) {
	for _, c := range []struct {
		name string
		on   func(cfg memory.Config) iqkvs.Descriptor
	}{
		{"read-mostly", func(cfg memory.Config) iqkvs.Descriptor {
			s := memory.NewReadMostly(cfg)
			defer func() { _ = s.Close() }()
			return s.Descriptor()
		}},
		{"balanced", func(cfg memory.Config) iqkvs.Descriptor {
			s := memory.NewBalanced(cfg)
			defer func() { _ = s.Close() }()
			return s.Descriptor()
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			off := c.on(writerConfig(8, memory.QueueBlock))
			on := c.on(coalescingConfig(8, memory.QueueBlock))
			if diff := describeDifference(off, on); diff != "" {
				t.Errorf("the descriptor changed when coalescing was switched on: %s", diff)
			}
			// Named on its own as well as covered above, because the watch
			// descriptor is the field the instruction this test replaced told a
			// future agent to change, and a failure in it should say so.
			if off.Watch != on.Watch {
				t.Errorf("the watch descriptor changed when coalescing was switched on: "+
					"%+v became %+v", off.Watch, on.Watch)
			}
			// The control: a comparison that cannot see a change would pass
			// whatever the store did, which is how this test passed before. The
			// field flipped is one of those the one-line summary leaves out and
			// is a promise about the enumeration, which is the kind of thing a
			// caller reads the descriptor for.
			weakened := off
			weakened.Scan.MayMiss = !off.Scan.MayMiss
			if describeDifference(off, weakened) == "" {
				t.Error("the comparison above does not notice a promise about the enumeration " +
					"changing, so it is not comparing the descriptor")
			}
		})
	}
}

// describeDifference names the first field in which two descriptors differ, or
// returns the empty string when they are identical.
//
// Field by field rather than as one value, so that a failure says which promise
// moved. Compared with [reflect.DeepEqual] because a descriptor holds a map and
// a slice and therefore cannot be compared with ==, and printed with %#v because
// several of these fields have a String method of their own and %v would hand
// back the summary rather than the value that changed.
func describeDifference(off, on iqkvs.Descriptor) string {
	a, b := reflect.ValueOf(off), reflect.ValueOf(on)
	for i := range a.NumField() {
		x, y := a.Field(i).Interface(), b.Field(i).Interface()
		if !reflect.DeepEqual(x, y) {
			return fmt.Sprintf("%s is %#v with coalescing off and %#v with it on",
				a.Type().Field(i).Name, x, y)
		}
	}
	return ""
}

// Close drains rather than discards. Shutdown is the worst moment to lose
// writes that were acknowledged, and a caller who closes cleanly has said
// nothing about wanting them dropped. The writes are queued while the drain
// goroutine is held inside the target, so they are unambiguously still waiting
// at the moment Close is called.
func TestWriterCloseDrainsTheQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newGatedTarget(t, true)
		w := memory.NewWriter(g, writerConfig(8, memory.QueueBlock))
		ctx := t.Context()

		mustWrite(t, w.SetString(ctx, "stall", "s"))
		synctest.Wait()
		for i := range 3 {
			mustWrite(t, w.SetString(ctx, "k"+strconv.Itoa(i), strconv.Itoa(i)))
		}
		synctest.Wait()

		closed := make(chan error, 1)
		go func() { closed <- w.Close() }()
		synctest.Wait()

		if pending := w.Pending(); pending != 3 {
			t.Fatalf("Pending = %d while Close waits; the test is not testing what it thinks", pending)
		}
		select {
		case err := <-closed:
			t.Fatalf("Close returned %v while a write was still in the target", err)
		default:
		}

		g.open()
		if err := <-closed; err != nil {
			t.Fatalf("Close: %v", err)
		}

		for i := range 3 {
			key := "k" + strconv.Itoa(i)
			if v, ok := g.value(t, key); !ok || v != strconv.Itoa(i) {
				t.Errorf("%s = %q, %v after Close; the queue was discarded, not drained", key, v, ok)
			}
		}
	})
}

// The other half of that promise, under concurrency: every write that was
// accepted before the close is in the store when Close returns, whichever
// goroutine got there first. That is the invariant a shutdown depends on, and
// no interleaving is allowed to break it, so this races writers against Close
// rather than arranging one tidy order.
func TestWriterCloseLosesNoAcceptedWrite(t *testing.T) {
	for round := range 64 {
		g := newGatedTarget(t, false)
		w := memory.NewWriter(g, writerConfig(4, memory.QueueBlock))
		ctx := t.Context()

		const writers = 4
		accepted := make([][]string, writers)
		var wg sync.WaitGroup
		for id := range writers {
			goutil.StartGroup(&wg, func() {
				for i := range 8 {
					key := "r" + strconv.Itoa(round) + "w" + strconv.Itoa(id) + "k" + strconv.Itoa(i)
					// A write refused because the close won the race is not a
					// lost write: it is a write that never happened.
					if err := w.SetString(ctx, key, "v"); err == nil {
						accepted[id] = append(accepted[id], key)
					}
				}
			})
		}
		if err := w.Close(); err != nil {
			t.Fatalf("round %d: Close: %v", round, err)
		}
		wg.Wait()

		if pending := w.Pending(); pending != 0 {
			t.Fatalf("round %d: Pending = %d after Close", round, pending)
		}
		for _, keys := range accepted {
			for _, key := range keys {
				if v, ok := g.value(t, key); !ok || v != "v" {
					t.Fatalf("round %d: %s = %q, %v; Close dropped a write it had accepted", round, key, v, ok)
				}
			}
		}
	}
}

// A full queue with the default policy applies back pressure: the caller waits
// for room rather than having their write dropped. That is what keeps the
// promise a write already makes, that a write which returned was accepted, and
// it is the only reason blocking is the default.
func TestWriterBlocksWhenTheQueueIsFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newGatedTarget(t, true)
		w := memory.NewWriter(g, writerConfig(1, memory.QueueBlock))
		ctx := t.Context()

		// The first write is taken out of the queue and stops in the target,
		// which leaves the single place free for the second.
		mustWrite(t, w.SetString(ctx, "inflight", "a"))
		synctest.Wait()
		mustWrite(t, w.SetString(ctx, "waiting", "b"))
		synctest.Wait()

		third := make(chan error, 1)
		go func() { third <- w.SetString(ctx, "blocked", "c") }()
		synctest.Wait()

		select {
		case err := <-third:
			t.Fatalf("the third write returned %v instead of waiting for room", err)
		default:
		}

		g.open()
		if err := <-third; err != nil {
			t.Fatalf("the third write failed once there was room: %v", err)
		}
		if err := w.Flush(ctx); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if v, ok := g.value(t, "blocked"); !ok || v != "c" {
			t.Errorf("blocked = %q, %v; the write that waited was lost", v, ok)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})
}

// The other policy fails fast instead, and it must fail in the way the error
// model requires: a capacity error a caller can recognise and retry, rather
// than a silent drop. A write that was rejected must not turn up later, which
// is the part a test that only looked at the error would miss.
func TestWriterRejectsWhenTheQueueIsFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newGatedTarget(t, true)
		w := memory.NewWriter(g, writerConfig(1, memory.QueueReject))
		ctx := t.Context()

		mustWrite(t, w.SetString(ctx, "inflight", "a"))
		synctest.Wait()
		mustWrite(t, w.SetString(ctx, "waiting", "b"))
		synctest.Wait()

		err := w.SetString(ctx, "rejected", "c")
		if !errors.Is(err, iqkvs.ErrCapacity) {
			t.Fatalf("a full queue returned %v, want ErrCapacity", err)
		}
		var opErr *iqkvs.OpError
		if !errors.As(err, &opErr) {
			t.Fatalf("a full queue returned %T, want an *iqkvs.OpError", err)
		}
		if opErr.Kind != iqkvs.KindCapacity {
			t.Errorf("Kind = %v, want KindCapacity", opErr.Kind)
		}
		if opErr.Retry != iqkvs.RetryBackoff {
			t.Errorf("Retry = %v; a queue that is emptying itself is worth retrying", opErr.Retry)
		}

		g.open()
		if err := w.Flush(ctx); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if v, ok := g.value(t, "rejected"); ok {
			t.Errorf("rejected = %q; a rejected write was applied anyway", v)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})
}

// The cost the documentation states, demonstrated: a write that returned has
// not necessarily happened, and Flush is how a caller finds out. A caller who
// reads this test and still wants the queue knows what they are buying.
func TestWriterAcknowledgesBeforeItWrites(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newGatedTarget(t, true)
		w := memory.NewWriter(g, writerConfig(4, memory.QueueBlock))
		ctx := t.Context()

		mustWrite(t, w.SetString(ctx, "stall", "s"))
		synctest.Wait()
		mustWrite(t, w.SetString(ctx, "k", "v"))
		synctest.Wait()

		if v, ok := g.value(t, "k"); ok {
			t.Fatalf("k = %q already; this test cannot show what it is for", v)
		}

		flushed := make(chan error, 1)
		go func() { flushed <- w.Flush(ctx) }()
		synctest.Wait()
		select {
		case err := <-flushed:
			t.Fatalf("Flush returned %v while a write was still in the target", err)
		default:
		}

		g.open()
		if err := <-flushed; err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if v, ok := g.value(t, "k"); !ok || v != "v" {
			t.Errorf("k = %q, %v after Flush; Flush did not wait for the write", v, ok)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})
}

// The subtle half of Flush: the queue being empty is not the same as the work
// being done, because the write the drain goroutine is holding has already left
// the queue. A flush that returned there would tell a caller their write had
// landed at the one moment it demonstrably had not.
//
// This is the test that holds that half, and the only one that can. A flush made
// while the queue still holds something waits for the queue whether or not it
// waits for the write in flight, so a flush watching the queue alone passes
// every test in which anything is pending; here nothing is, and the write in
// flight is the whole of what a flush has to find. Pending is asserted to be
// zero before the flush is made for exactly that reason.
//
// Both modes, because [memory.Writer] says a flush means the same thing in
// each, and because the two keep their queues in different places: the emptiness
// this flush must not mistake for completion is read from a different field in
// each of them.
func TestWriterFlushWaitsForTheWriteInFlight(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  memory.Config
	}{
		{"default", writerConfig(4, memory.QueueBlock)},
		{"coalescing", coalescingConfig(4, memory.QueueBlock)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := newGatedTarget(t, true)
				w := memory.NewWriter(g, tc.cfg)
				ctx := t.Context()

				mustWrite(t, w.SetString(ctx, "inflight", "v"))
				synctest.Wait()
				if pending := w.Pending(); pending != 0 {
					t.Fatalf("Pending = %d; the write has not left the queue and this test proves nothing", pending)
				}

				flushed := make(chan error, 1)
				go func() { flushed <- w.Flush(ctx) }()
				synctest.Wait()
				select {
				case err := <-flushed:
					t.Fatalf("Flush returned %v with an empty queue and a write still in the target", err)
				default:
				}

				g.open()
				if err := <-flushed; err != nil {
					t.Fatalf("Flush: %v", err)
				}
				if v, ok := g.value(t, "inflight"); !ok || v != "v" {
					t.Errorf("inflight = %q, %v after Flush", v, ok)
				}
				if err := w.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
			})
		})
	}
}

// An error that the caller was never given at the call site has to arrive
// somewhere, or a queue would turn a failing store into a silent one. It
// arrives at Flush, once, and the second Flush is clean because the failure has
// been handed over rather than remembered for ever.
func TestWriterReportsADeferredFailureAtFlush(t *testing.T) {
	g := newGatedTarget(t, false)
	g.failKey = "bad"
	w := memory.NewWriter(g, writerConfig(4, memory.QueueBlock))
	ctx := t.Context()

	// The write is accepted, because at this point nothing knows it will fail.
	mustWrite(t, w.SetString(ctx, "bad", "v"))

	if err := w.Flush(ctx); !errors.Is(err, errTargetRefused) {
		t.Fatalf("Flush returned %v, want the target's own error", err)
	}
	if err := w.Flush(ctx); err != nil {
		t.Errorf("the second Flush returned %v; the failure was reported twice", err)
	}
	if err := w.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
}

// The same failure reaches a caller who closes without flushing, because Close
// is the last chance anybody has to hear about it.
func TestWriterReportsADeferredFailureAtClose(t *testing.T) {
	g := newGatedTarget(t, false)
	g.failKey = "bad"
	w := memory.NewWriter(g, writerConfig(4, memory.QueueBlock))

	mustWrite(t, w.SetString(t.Context(), "bad", "v"))

	if err := w.Close(); !errors.Is(err, errTargetRefused) {
		t.Fatalf("Close returned %v, want the target's own error", err)
	}
	if err := w.Close(); err != nil {
		t.Errorf("the second Close returned %v; Close is meant to be idempotent", err)
	}
}

// A closed writer accepts nothing, because accepting a write it will never
// apply is exactly the lie the whole type is arranged to avoid.
//
// Only writes. Flush used to be in the list below and was wrong there: it asks
// what has already happened rather than promising to do anything, so a drained
// writer answers it rather than refusing it, which is what
// [TestWriterFlushAfterCloseReportsNothingOutstanding] holds.
func TestWriterRefusesWritesAfterClose(t *testing.T) {
	g := newGatedTarget(t, false)
	w := memory.NewWriter(g, writerConfig(4, memory.QueueBlock))
	ctx := t.Context()

	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	for name, err := range map[string]error{
		"Set":       w.Set(ctx, "k", []byte("v")),
		"SetString": w.SetString(ctx, "k", "v"),
		"Delete":    w.Delete(ctx, "k"),
	} {
		if !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("%s after Close returned %v, want ErrClosed", name, err)
		}
	}
	if v, ok := g.value(t, "k"); ok {
		t.Errorf("k = %q; a write after Close was applied", v)
	}
}

// The promise the rest of the library makes: nothing runs in the background
// unless it was asked for. A queue depth of zero is a configuration that did
// not ask for a writer, so the writer it produces starts no goroutine and
// applies every write on the calling goroutine, which is what lets a caller
// assemble a store from a configuration without branching on the answer.
func TestWriterWithoutAQueueStartsNothingAndWritesSynchronously(t *testing.T) {
	before := runtime.NumGoroutine()

	g := newGatedTarget(t, false)
	w := memory.NewWriter(g, memory.Config{})
	ctx := t.Context()

	for i := range 50 {
		mustWrite(t, w.SetString(ctx, "k"+strconv.Itoa(i), strconv.Itoa(i)))
		// Synchronous means visible now, with no flush in between.
		if v, ok := g.value(t, "k"+strconv.Itoa(i)); !ok || v != strconv.Itoa(i) {
			t.Fatalf("k%d = %q, %v immediately after the write returned", i, v, ok)
		}
	}
	if pending := w.Pending(); pending != 0 {
		t.Errorf("Pending = %d for a writer with no queue", pending)
	}
	if err := w.Flush(ctx); err != nil {
		t.Errorf("Flush on a writer with no queue: %v", err)
	}
	if after := runtime.NumGoroutine(); after > before {
		t.Errorf("a writer with no queue started %d goroutine(s)", after-before)
	}
	if err := w.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
}

// A managed writer starts exactly one goroutine and Close stops it. The leak
// check is the bubble itself: synctest fails the test if any goroutine started
// inside it is still alive when the body returns, so a Close that did not stop
// the drain goroutine fails here rather than leaking quietly into whatever runs
// next.
func TestWriterStartsOneGoroutineAndCloseStopsIt(t *testing.T) {
	// One goroutine, not one per shard and not one per write. The comparison
	// is one-sided because a goroutine another test left behind may exit while
	// this one counts, and a count that drifts downwards is noise rather than
	// the thing under test.
	before := runtime.NumGoroutine()
	g := newGatedTarget(t, false)
	w := memory.NewWriter(g, writerConfig(16, memory.QueueBlock))
	for i := range 20 {
		mustWrite(t, w.SetString(t.Context(), "k"+strconv.Itoa(i), "v"))
	}
	if after := runtime.NumGoroutine(); after > before+1 {
		t.Errorf("the goroutine count went from %d to %d; a writer is one goroutine", before, after)
	}

	synctest.Test(t, func(t *testing.T) {
		inner := memory.NewWriter(g, writerConfig(16, memory.QueueBlock))
		for i := range 20 {
			mustWrite(t, inner.SetString(t.Context(), "k"+strconv.Itoa(i), "v"))
		}
		if err := inner.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})

	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// The end-to-end shape a caller actually assembles: a queue in front of one of
// this package's own engines, which offers the string write the queue prefers,
// with concurrent writers filling it. What it protects is that the store ends
// up holding the last value written to every key, however much coalescing
// happened on the way, and that Flush is a sufficient synchronisation point for
// a reader to rely on.
func TestWriterOverARealStore(t *testing.T) {
	s := memory.NewReadMostly(memory.Config{})
	t.Cleanup(func() { _ = s.Close() })

	cfg := writerConfig(4, memory.QueueBlock)
	w := memory.NewWriter(s, cfg)
	ctx := t.Context()

	const keys, rounds = 8, 200
	var wg sync.WaitGroup
	for k := range keys {
		goutil.StartGroup(&wg, func() {
			for r := range rounds {
				if err := w.SetString(ctx, "k"+strconv.Itoa(k), strconv.Itoa(r)); err != nil {
					t.Errorf("write %d to k%d: %v", r, k, err)
					return
				}
			}
		})
	}
	wg.Wait()

	if err := w.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	for k := range keys {
		v, ok, err := s.Get(ctx, "k"+strconv.Itoa(k))
		if err != nil {
			t.Fatalf("reading k%d: %v", k, err)
		}
		if !ok || string(v) != strconv.Itoa(rounds-1) {
			t.Errorf("k%d = %q, %v after Flush, want the last value written", k, v, ok)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// A nil context is a programming error whatever the configuration says about
// checking contexts, because the check for it is a nil comparison rather than a
// load. The queue must not swallow one and apply the write anyway.
func TestWriterRejectsANilContext(t *testing.T) {
	g := newGatedTarget(t, false)
	w := memory.NewWriter(g, writerConfig(4, memory.QueueBlock))
	t.Cleanup(func() { _ = w.Close() })

	//nolint:staticcheck // passing nil is the mistake under test.
	if err := w.SetString(nil, "k", "v"); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("a nil context returned %v, want ErrInvalidArgument", err)
	}
	if pending := w.Pending(); pending != 0 {
		t.Errorf("Pending = %d; a write with a nil context was queued", pending)
	}
}

func mustWrite(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("write: %v", err)
	}
}

// steppedTarget applies exactly one write per token the test hands it.
//
// It is what lets a test hold the queue at a known depth for as long as it
// likes without ever letting it drain empty, which is the state the arrival
// order's growth depends on and which a gate that is either shut or open cannot
// produce.
type steppedTarget struct {
	step    chan struct{}
	applied atomic.Int64
}

func (s *steppedTarget) Set(_ context.Context, _ string, _ []byte) error {
	<-s.step
	s.applied.Add(1)
	return nil
}

func (s *steppedTarget) Delete(_ context.Context, _ string) error {
	<-s.step
	s.applied.Add(1)
	return nil
}

// liveBytes is the heap that is still reachable, which is the only thing that
// can tell a queue holding what it needs apart from a queue holding everything
// it has ever been given.
//
// Two collections rather than one, because the first leaves the sweep to finish
// lazily and the second reports what the first actually freed.
func liveBytes() uint64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

// The queue's arrival order must be proportional to how much is waiting, not to
// how much has ever been written. It was the second: the slice was returned to
// the front only when the queue became completely empty, so a writer with even
// one entry permanently in flight never reached that case and the slice kept an
// entry per write for the life of the process, with no upper bound at all. What
// it keeps per write is the shape that matters rather than its size, and the
// size is not the same in the two modes: a queue that coalesces keeps a key
// there and one that does not keeps the whole write, so the defect costs more
// in the default mode than it did when it was found.
//
// Both modes are exercised because they hold their queues in different places
// and only the folding is shared, so a fold that came back for one of them
// would be invisible to the other.
//
// The queue is deliberately never empty here: a token is handed over only after
// the next write has been accepted, so there is always at least one write
// waiting when the drain goroutine takes one.
func TestWriterArrivalOrderDoesNotGrowWithTheNumberOfWrites(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  memory.Config
	}{
		{"default", writerConfig(8, memory.QueueBlock)},
		{"coalescing", coalescingConfig(8, memory.QueueBlock)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			arrivalOrderDoesNotGrow(t, tc.cfg)
		})
	}
}

func arrivalOrderDoesNotGrow(t *testing.T, cfg memory.Config) {
	t.Helper()
	const writes = 200_000

	g := &steppedTarget{step: make(chan struct{})}
	w := memory.NewWriter(g, cfg)
	ctx := t.Context()

	// One write goes straight into the target and stops there; the other is
	// what keeps the queue occupied from here on. Every key is distinct, so
	// nothing merges and both modes carry the same queue.
	mustWrite(t, w.SetString(ctx, "k0", "v"))
	mustWrite(t, w.SetString(ctx, "k1", "v"))

	before := liveBytes()
	for i := 2; i < writes; i++ {
		mustWrite(t, w.SetString(ctx, "k"+strconv.Itoa(i), "v"))
		// Accepted first, released second, so the queue cannot empty.
		g.step <- struct{}{}
	}
	after := liveBytes()
	runtime.KeepAlive(w)

	grew := int64(after) - int64(before)
	t.Logf("the writer retained %d bytes over %d writes, %.2f bytes per write",
		grew, writes, float64(grew)/float64(writes))
	// The limit is a small fraction of one queue entry per write, which the
	// defect cannot be under and the fix is nowhere near.
	if limit := int64(writes) * 4; grew > limit {
		t.Errorf("the queue retained %d bytes over %d writes, want under %d; "+
			"the arrival order is growing with the number of writes rather than with the depth",
			grew, writes, limit)
	}

	// Nothing above is worth anything if the queue was not actually doing its
	// job, so the writes have to have arrived as well as not been remembered.
	close(g.step)
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if applied := g.applied.Load(); applied != writes {
		t.Errorf("the target applied %d of %d writes", applied, writes)
	}
}

// A flush that gives up on its context must take its channel out of the idle
// list. It did not: the channel stayed there until the queue next emptied, so a
// writer that is never idle accumulated one abandoned channel per abandoned
// flush for ever. Measured on the defect at the size below, that is about a
// hundred and ten bytes per flush, all of it reachable and none of it ever
// going to be used.
//
// The queue is held non-empty throughout by a target that never returns, which
// is the state in which the defect never cleans up after itself.
func TestWriterFlushThatGivesUpLeavesNoChannelBehind(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const flushes = 20_000

		g := newGatedTarget(t, true)
		w := memory.NewWriter(g, writerConfig(4, memory.QueueBlock))
		ctx := t.Context()

		mustWrite(t, w.SetString(ctx, "inflight", "v"))
		synctest.Wait()

		before := liveBytes()
		for range flushes {
			flushCtx, cancel := context.WithCancel(ctx)
			done := make(chan struct{})
			go func() {
				defer close(done)
				_ = w.Flush(flushCtx)
			}()
			// The flush is now durably blocked, which is to say it has already
			// registered and is waiting rather than about to.
			synctest.Wait()
			cancel()
			<-done
		}
		after := liveBytes()
		runtime.KeepAlive(w)

		grew := int64(after) - int64(before)
		t.Logf("the writer retained %d bytes over %d abandoned flushes, %.2f bytes per flush",
			grew, flushes, float64(grew)/float64(flushes))
		// The line sits between two measurements rather than at a round
		// number: the defect retained a hundred and twenty-three bytes per
		// flush, and the fix retains at most four, most of it the floating
		// garbage of twenty thousand contexts and goroutines.
		if limit := int64(flushes) * 32; grew > limit {
			t.Errorf("%d abandoned flushes retained %d bytes, want under %d; "+
				"a flush that gave up left its channel in the idle list",
				flushes, grew, limit)
		}

		// A flush that does complete still has to work afterwards, because a
		// list that was being pruned wrongly would show up here rather than in
		// the measurement.
		g.open()
		if err := w.Flush(ctx); err != nil {
			t.Errorf("Flush after the abandoned ones: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})
}

// Close promises the queue has been drained when it returns, and it promised
// that to the second caller as well while giving them nothing: a Close that
// found the writer already closing returned immediately, so a shutdown path
// that closed a writer another goroutine was already closing was told the
// writes had landed at the one moment they demonstrably had not.
//
// Idempotence is not the same as returning early. The first Close is held
// inside the target here, so the second one has something real to wait for.
func TestWriterASecondCloseWaitsForTheDrainAsWell(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newGatedTarget(t, true)
		w := memory.NewWriter(g, writerConfig(8, memory.QueueBlock))
		ctx := t.Context()

		mustWrite(t, w.SetString(ctx, "stall", "s"))
		synctest.Wait()
		for i := range 3 {
			mustWrite(t, w.SetString(ctx, "k"+strconv.Itoa(i), strconv.Itoa(i)))
		}
		synctest.Wait()

		first := make(chan error, 1)
		go func() { first <- w.Close() }()
		synctest.Wait()

		second := make(chan error, 1)
		go func() { second <- w.Close() }()
		synctest.Wait()

		var early bool
		select {
		case err := <-second:
			early = true
			t.Errorf("the second Close returned %v while three writes were still queued", err)
		default:
		}

		g.open()
		if !early {
			if err := <-second; err != nil {
				t.Errorf("the second Close: %v", err)
			}
			// Read before waiting for the first Close, because what is on trial
			// is what the second one was entitled to assume when it returned.
			for i := range 3 {
				key := "k" + strconv.Itoa(i)
				if v, ok := g.value(t, key); !ok || v != strconv.Itoa(i) {
					t.Errorf("%s = %q, %v when the second Close returned; it did not wait for the drain",
						key, v, ok)
				}
			}
		}
		if err := <-first; err != nil {
			t.Errorf("the first Close: %v", err)
		}
	})
}

// stallingHasher hashes as any hasher would, except on one key, where it stops
// dead until the test lets it go.
//
// It is how a test makes a real store's write path slow: the store hashes the
// key before it does anything else with it, so the drain goroutine stops inside
// that write and everything behind it stays observably in the queue. Nothing
// else here can stall a store that is only ever as slow as a map assignment.
type stallingHasher struct {
	hold  chan struct{}
	stall string
}

func (h stallingHasher) String(s string) uint64 {
	if s == h.stall {
		<-h.hold
	}
	// FNV-1a, because the test needs a hash that agrees with itself across the
	// two entry points and nothing else.
	sum := uint64(14695981039346656037)
	for i := range len(s) {
		sum = (sum ^ uint64(s[i])) * 1099511628211
	}
	return sum
}

func (h stallingHasher) Bytes(b []byte) uint64 { return h.String(string(b)) }

// queueFront is what both store front ends offer a caller who configured a
// managed writer, which is the whole of what this test needs from either of
// them.
type queueFront interface {
	Get(ctx context.Context, key string) ([]byte, bool, error)
	SetString(ctx context.Context, key, value string) error
	LoadString(key string) (string, bool)
	Writer() *memory.Writer
	Close() error
}

// The writer was unreachable. Config.Writer was documented, defaulted and
// validated, and no store constructor read it, so the only way to a queue was
// to call NewWriter yourself and the field that says it configures one
// configured nothing. This is the wiring: the store builds the writer, the
// writer applies to that store, the store's own writes stay synchronous, and
// closing the store drains the queue into a store that is still open.
//
// Both front ends, because a feature wired into one of two symmetric
// constructors is the defect that gets found later rather than a fix.
func TestStoreBuildsTheManagedWriterItsConfigurationAsksFor(t *testing.T) {
	fronts := map[string]func(memory.Config) queueFront{
		"ReadMostly": func(cfg memory.Config) queueFront { return memory.NewReadMostly(cfg) },
		"Balanced":   func(cfg memory.Config) queueFront { return memory.NewBalanced(cfg) },
	}
	for name, open := range fronts {
		t.Run(name, func(t *testing.T) {
			// The bubble is the check that the store stops what it started: a
			// drain goroutine the store's Close did not reach fails the test
			// here rather than leaking into whatever runs next.
			synctest.Test(t, func(t *testing.T) {
				hold := make(chan struct{})
				cfg := writerConfig(4, memory.QueueBlock)
				cfg.Hasher = stallingHasher{hold: hold, stall: "stall"}
				s := open(cfg)
				ctx := t.Context()

				w := s.Writer()
				if w == nil {
					t.Fatal("Writer() is nil for a configuration that asked for a queue")
				}

				// From another goroutine, because a pass-through would apply
				// this on the calling one and stop inside the hasher, and a
				// test that hung there would say nothing about why.
				accepted := make(chan error, 1)
				go func() { accepted <- w.SetString(ctx, "stall", "x") }()
				synctest.Wait()

				queued := true
				select {
				case err := <-accepted:
					mustWrite(t, err)
				default:
					queued = false
				}

				if queued {
					// The drain goroutine is now held inside the store, so
					// everything else is unambiguously still in the queue.
					mustWrite(t, w.SetString(ctx, "waiting", "v"))
					synctest.Wait()
					if pending := w.Pending(); pending != 1 {
						t.Errorf("Pending = %d with the drain goroutine held inside the store, want 1", pending)
					}
					if v, ok := s.LoadString("waiting"); ok {
						t.Errorf("waiting = %q before any flush; a queued write must not be visible yet", v)
					}
					// The store's own write is not routed through the queue and
					// is not delayed by it, which is why the queue is a second
					// way in rather than a mode of the store.
					mustWrite(t, s.SetString(ctx, "direct", "v"))
					if got, ok := s.LoadString("direct"); !ok || got != "v" {
						t.Errorf("direct = %q, %v with the queue stalled; the store's own write was queued", got, ok)
					}
				}

				close(hold)
				if !queued {
					if err := <-accepted; err != nil {
						t.Errorf("the write that was applied on the calling goroutine: %v", err)
					}
					t.Error("the write was applied on the calling goroutine; " +
						"the configured queue depth never reached the writer the store built")
				}

				if err := w.Flush(ctx); err != nil {
					t.Fatalf("Flush: %v", err)
				}
				v, ok, err := s.Get(ctx, "stall")
				if err != nil {
					t.Fatalf("reading the queued write back: %v", err)
				}
				if !ok || string(v) != "x" {
					t.Errorf("stall = %q, %v after Flush; the queue is not applied to this store", v, ok)
				}

				// Close drains rather than discards, and it drains into a store
				// that is still open: closing the store first would turn this
				// accepted write into ErrClosed.
				mustWrite(t, w.SetString(ctx, "late", "v"))
				if err := s.Close(); err != nil {
					t.Fatalf("Close: %v; the queue was drained into a closed store", err)
				}
			})

			// A configuration that asked for no queue starts nothing, which is
			// what lets every store build a writer without every store paying
			// for one.
			before := runtime.NumGoroutine()
			plain := open(memory.Config{})
			if plain.Writer() == nil {
				t.Fatal("Writer() is nil for a store with no queue; a caller would have to branch on it")
			}
			mustWrite(t, plain.SetString(t.Context(), "k", "v"))
			mustWrite(t, plain.Writer().SetString(t.Context(), "j", "v"))
			if got, ok := plain.LoadString("j"); !ok || got != "v" {
				t.Errorf("j = %q, %v; a writer with no queue is meant to apply the write there and then", got, ok)
			}
			if after := runtime.NumGoroutine(); after > before {
				t.Errorf("a store with no queue started %d goroutine(s)", after-before)
			}
			if err := plain.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		})
	}
}

// evictingQueueConfig is the configuration the reader used to find the defect
// below: a bound, a policy that keeps it, and a queue depth.
//
// Only one of the three values is load bearing. The queue depth has to be
// something other than zero, because zero is the documented way of saying there
// is no writer at all. The bound is the smallest round number that makes a
// policy legal, and the policy is the one the reader named: the test sweeps
// every policy the package offers against [memory.Config.Validate], and the
// cache constructors are asked again with no policy named at all, so nothing
// here rests on this one being "lru".
func evictingQueueConfig() memory.Config {
	return memory.Config{
		MaxEntries: 1024,
		Eviction:   "lru",
		Writer:     memory.WriterConfig{QueueDepth: 1024},
	}
}

// storeConstructors is every exported way this package builds a store from a
// Config.
//
// A test about a configuration field reaching a store has to enumerate them,
// because the previous round wired the field into two of these, and a reader
// checking all four is how the other two were found.
func storeConstructors() map[string]func(memory.Config) any {
	return map[string]func(memory.Config) any{
		"NewReadMostly":      func(cfg memory.Config) any { return memory.NewReadMostly(cfg) },
		"NewBalanced":        func(cfg memory.Config) any { return memory.NewBalanced(cfg) },
		"NewReadMostlyCache": func(cfg memory.Config) any { return memory.NewReadMostlyCache(cfg) },
		"NewBalancedCache":   func(cfg memory.Config) any { return memory.NewBalancedCache(cfg) },
	}
}

// buildStore runs a constructor and reports a refusal as an outcome rather than
// as a crash, because refusing a configuration it cannot honour is one of the
// two things a constructor is allowed to do with such a field.
func buildStore(open func(memory.Config) any, cfg memory.Config) (built any, refused string) {
	defer func() {
		if r := recover(); r != nil {
			refused = fmt.Sprint(r)
		}
	}()
	return open(cfg), ""
}

// closeStore closes whatever a constructor returned, since every front end here
// owns at least a sweeper goroutine.
func closeStore(t *testing.T, built any) {
	t.Helper()
	if c, ok := built.(interface{ Close() error }); ok {
		if err := c.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}
}

// Config.Writer was read by two of the four constructors and silently dropped
// by the other two. A configuration naming a bound, an eviction policy and a
// queue depth passed Validate, built a store through NewReadMostlyCache or
// NewBalancedCache, and the queue depth reached nothing: neither cache builds a
// writer, and neither said so. A field a caller set and the store never read is
// a belief about the store that nothing will correct, which is the standard
// memory/generic/config.go already holds itself to for this same field.
//
// The property is that no way in takes the field and drops it. Either the way
// in refuses the configuration or the store it returns owns the queue, and this
// test does not mind which, so it still protects the property if the caches
// later grow a writer of their own.
func TestNoConstructorSilentlyDropsTheConfiguredQueueDepth(t *testing.T) {
	// Validate is where a caller who would rather have the error than the panic
	// finds out, and it is the one thing all four constructors call. Every
	// policy rather than the one the reader used, because the table a policy
	// selects is what has no writer, and a rule that recognised one policy name
	// would leave the same door open behind every other name.
	for _, policy := range memory.EvictionPolicies() {
		cfg := evictingQueueConfig()
		cfg.Eviction = policy
		err := cfg.Validate(memory.EngineStriped)
		switch {
		case err == nil:
			t.Errorf("Validate accepted a queue depth alongside the %q policy, "+
				"and NewBalancedCache builds exactly that configuration with no writer to put the queue in",
				policy)
		case !errors.Is(err, iqkvs.ErrInvalidArgument):
			t.Errorf("the refusal for %q was %v, which does not unwrap to ErrInvalidArgument", policy, err)
		case !strings.Contains(err.Error(), "Writer.QueueDepth"):
			t.Errorf("the refusal for %q does not name the field it is about: %v", policy, err)
		}
	}

	for name, open := range storeConstructors() {
		t.Run(name, func(t *testing.T) {
			built, refused := buildStore(open, evictingQueueConfig())
			if refused != "" {
				return
			}
			defer closeStore(t, built)
			if _, ok := built.(interface{ Writer() *memory.Writer }); !ok {
				t.Fatalf("%s accepted a queue depth of %d and returned a store with no writer at all",
					name, evictingQueueConfig().Writer.QueueDepth)
			}
		})
	}

	// The cache constructors fill the policy in themselves, so a configuration
	// that never named one still reaches the evicting table and still has to
	// answer for the field. It is the same door with the sign taken down.
	t.Run("a cache that was given no policy of its own", func(t *testing.T) {
		cfg := writerConfig(8, memory.QueueBlock)
		for _, name := range []string{"NewReadMostlyCache", "NewBalancedCache"} {
			built, refused := buildStore(storeConstructors()[name], cfg)
			if refused != "" {
				continue
			}
			defer closeStore(t, built)
			if _, ok := built.(interface{ Writer() *memory.Writer }); !ok {
				t.Errorf("%s took the default policy and a queue depth of %d, and returned a store with no writer",
					name, cfg.Writer.QueueDepth)
			}
		}
	})
}

// A store that owns a writer must not report that its queue has been applied
// when it has not.
//
// store.Flush is a no-op on the true observation that an in-memory write is as
// durable as it will ever be by the time it returns, and the descriptor
// advertises CapFlush on the strength of it. Neither held for the writes the
// store's own queue had acknowledged and not yet applied: SetString returned
// nil, Flush returned nil, and the key was neither applied nor visible. The
// store is held here as the portable interfaces rather than as its concrete
// type, because a caller holding one of those is who cannot see the queue, and
// because iqkvs.Flusher says Flush blocks until writes issued before the call
// have become visible where durability does not apply.
func TestFlushWaitsForTheQueueTheStoreOwns(t *testing.T) {
	type portable interface {
		iqkvs.ManagedStore
		iqkvs.Flusher
	}
	fronts := map[string]func(memory.Config) (portable, *memory.Writer){
		"ReadMostly": func(cfg memory.Config) (portable, *memory.Writer) {
			s := memory.NewReadMostly(cfg)
			return s, s.Writer()
		},
		"Balanced": func(cfg memory.Config) (portable, *memory.Writer) {
			s := memory.NewBalanced(cfg)
			return s, s.Writer()
		},
	}
	for name, open := range fronts {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				hold := make(chan struct{})
				cfg := writerConfig(4, memory.QueueBlock)
				cfg.Hasher = stallingHasher{hold: hold, stall: "stall"}
				s, w := open(cfg)
				ctx := t.Context()

				// The gate is released and the store closed however this test
				// leaves, including on a failure, because a bubble whose
				// goroutines are still blocked when it ends reports a deadlock
				// instead of the assertion that failed.
				release := sync.OnceFunc(func() { close(hold) })
				defer func() {
					release()
					if err := s.Close(); err != nil {
						t.Errorf("Close: %v", err)
					}
				}()

				// From another goroutine, because this is the write that stops
				// the drain goroutine inside the store and a pass-through would
				// stop the test itself there instead.
				accepted := make(chan error, 1)
				go func() { accepted <- w.SetString(ctx, "stall", "x") }()
				synctest.Wait()
				select {
				case err := <-accepted:
					mustWrite(t, err)
				default:
					t.Fatal("the first write was applied on the calling goroutine; the store built no queue")
				}

				// The drain goroutine is now held inside the store, so this one
				// is unambiguously still waiting.
				mustWrite(t, w.SetString(ctx, "waiting", "v"))
				synctest.Wait()

				flushed := make(chan error, 1)
				go func() { flushed <- s.Flush(ctx) }()
				synctest.Wait()
				early := false
				select {
				case err := <-flushed:
					early = true
					t.Errorf("Flush returned %v while two writes it had already acknowledged "+
						"were neither applied nor visible", err)
				default:
				}

				release()
				synctest.Wait()
				if !early {
					if err := <-flushed; err != nil {
						t.Errorf("Flush: %v", err)
					}
				}
				for key, want := range map[string]string{"stall": "x", "waiting": "v"} {
					v, ok, err := s.Get(ctx, key)
					if err != nil {
						t.Errorf("reading %q back after Flush: %v", key, err)
						continue
					}
					if !ok || string(v) != want {
						t.Errorf("%s = %q, %v after Flush returned; the queue had not been applied", key, v, ok)
					}
				}
			})
		})
	}
}

// A store that is open and accepting writes must not report itself closed.
//
// [Writer.Close] does not close the store behind it, and its own documentation
// tells the caller so, which makes closing the queue and carrying on writing
// straight to the store a supported thing to do. The front end's Flush answers
// for [iqkvs.Flusher], which asks whether everything issued before the call has
// become visible: a drained, closed queue has nothing outstanding, so the
// answer is nil. This is the defect it protects against: the front end
// forwarded the queue's own "I am closed", and a store still serving writes
// reported "flush: closed: iqkvs: store is closed".
func TestFlushOfAnOpenStoreWhoseWriterIsClosedReportsNothingOutstanding(t *testing.T) {
	for _, c := range flushCases() {
		t.Run(c.name, func(t *testing.T) {
			s, w := c.open(c.cfg)
			defer func() {
				if err := s.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
			}()
			ctx := t.Context()

			for i := range writesBeforeTheWriterCloses {
				mustWrite(t, w.SetString(ctx, "queued"+strconv.Itoa(i), strconv.Itoa(i)))
			}
			if err := w.Close(); err != nil {
				t.Fatalf("closing the writer: %v", err)
			}

			// The store is open, and this is the proof rather than an
			// assumption: a write it refused would make the flush below right
			// to say so.
			if err := s.SetString(ctx, "direct", "v"); err != nil {
				t.Fatalf("the store refused a write after the writer was closed: %v", err)
			}
			if err := s.Flush(ctx); err != nil {
				t.Errorf("Flush = %v on an open store whose writer was closed; "+
					"a drained queue has nothing outstanding, so the answer is nil", err)
			}

			// Nothing outstanding is a claim about the writes and not only
			// about the error, so the writes Close drained are checked here.
			for i := range writesBeforeTheWriterCloses {
				key := "queued" + strconv.Itoa(i)
				v, ok, err := s.Get(ctx, key)
				if err != nil {
					t.Fatalf("reading %q back: %v", key, err)
				}
				if !ok || string(v) != strconv.Itoa(i) {
					t.Errorf("%s = %q, %v after Flush reported nothing outstanding", key, v, ok)
				}
			}
		})
	}
}

// The other half of the same contract, and the case the fix above must not take
// with it: a closed store is closed, and its flush says so however its queue is
// feeling. A flush that reported the queue's state rather than the store's
// would pass the test above and fail this one, which is why both are here.
func TestFlushOfAClosedStoreStillReportsClosed(t *testing.T) {
	for _, c := range flushCases() {
		t.Run(c.name, func(t *testing.T) {
			s, _ := c.open(c.cfg)
			ctx := t.Context()
			if err := s.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if err := s.Flush(ctx); !errors.Is(err, iqkvs.ErrClosed) {
				t.Errorf("Flush on a closed store = %v, want ErrClosed", err)
			}
		})
	}
}

// writesBeforeTheWriterCloses is how many writes go through the queue before it
// is closed.
//
// It is fifty against a depth of sixty four because that is the shape the defect
// was reported at, and a test that reproduces a report should reproduce the
// report. The test itself needs only that it stays under the evicting case's
// bound, so that a key missing at the end is a write the flush failed to
// account for rather than one the policy discarded.
const writesBeforeTheWriterCloses = 50

// flushCase is one front end at one configuration.
type flushCase struct {
	name string
	cfg  memory.Config
	open func(memory.Config) (flushableStore, *memory.Writer)
}

// flushCases is every way to reach the front end's Flush, because this defect
// was one line shared by all of them and a fix checked at one construction
// path proves nothing about the others.
//
// The default configuration is first for both front ends: it is the
// pass-through, where there is no queue and never was one to close, and it is
// where a caller who never configured a writer meets this. The queued shape is
// the only one that reaches the drain Close waits for, which is what makes the
// claim that nothing is outstanding mean anything. The evicting Balanced is a
// third construction path rather than a third setting, since it is built
// through newCache and was broken here in exactly the same way; [Config.Validate]
// refuses a queue depth alongside eviction, so it is a pass-through and there is
// no evicting ReadMostly to pair it with.
func flushCases() []flushCase {
	readMostly := func(cfg memory.Config) (flushableStore, *memory.Writer) {
		s := memory.NewReadMostly(cfg)
		return s, s.Writer()
	}
	balanced := func(cfg memory.Config) (flushableStore, *memory.Writer) {
		s := memory.NewBalanced(cfg)
		return s, s.Writer()
	}
	return []flushCase{
		{name: "ReadMostly/default", open: readMostly},
		{name: "ReadMostly/queued", cfg: writerConfig(64, memory.QueueBlock), open: readMostly},
		{name: "Balanced/default", open: balanced},
		{name: "Balanced/queued", cfg: writerConfig(64, memory.QueueBlock), open: balanced},
		{
			name: "Balanced/evicting",
			cfg:  memory.Config{Eviction: "lru", MaxEntries: 1024},
			open: balanced,
		},
	}
}

// flushableStore is what the front ends have in common for these tests: the
// portable store, its flush, and the string write that proves it is still open.
type flushableStore interface {
	iqkvs.ManagedStore
	iqkvs.Flusher
	iqkvs.StringWriter
}

// The same contract one level down, where the defect actually lived: a flush of
// a closed writer is not a refusal, because there is nothing left to refuse.
// Close drains, so by the time it returns every write the queue accepted has
// been applied, which is precisely the state a flush exists to report. The
// front ends above forward this answer, so a writer that reports "closed" here
// is a store that reports "closed" there.
//
// Writes are a different question and stay refused, which
// [TestWriterRefusesWritesAfterClose] holds: accepting one would be a promise
// to apply it, and there is no longer anything to apply it.
//
// Both shapes, because the default configuration is the pass-through with no
// queue at all and the queued one is the only shape where a drain happened.
func TestWriterFlushAfterCloseReportsNothingOutstanding(t *testing.T) {
	for shape, cfg := range map[string]memory.Config{
		"default": {},
		"queued":  writerConfig(4, memory.QueueBlock),
	} {
		t.Run(shape, func(t *testing.T) {
			g := newGatedTarget(t, false)
			w := memory.NewWriter(g, cfg)
			ctx := t.Context()

			mustWrite(t, w.SetString(ctx, "k", "v"))
			if err := w.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if v, ok := g.value(t, "k"); !ok || v != "v" {
				t.Fatalf("k = %q, %v after Close; the queue was not drained and this test proves nothing", v, ok)
			}
			if err := w.Flush(ctx); err != nil {
				t.Errorf("Flush after Close = %v; a drained queue has nothing outstanding", err)
			}
		})
	}
}

// The sharper form of the same defect, and the reason the fix is a wait rather
// than a nil: a flush that arrives while Close is still draining used to be
// told "closed" at the moment writes it had acknowledged were neither applied
// nor visible, which is the one answer a flush must never give. It now waits
// for the drain, as a flush of an open writer does.
//
// A queue depth is needed rather than the default, because the pass-through has
// no drain to overlap with: the property is about the window Close spends
// waiting for the queue, and only a queue has one.
func TestWriterFlushDuringACloseWaitsForTheDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newGatedTarget(t, true)
		w := memory.NewWriter(g, writerConfig(4, memory.QueueBlock))
		ctx := t.Context()

		// The gate is released however this test leaves, because a bubble whose
		// goroutines are still blocked when it ends reports a deadlock instead
		// of the assertion that failed.
		release := sync.OnceFunc(g.open)
		defer release()

		mustWrite(t, w.SetString(ctx, "inflight", "a"))
		synctest.Wait()
		mustWrite(t, w.SetString(ctx, "waiting", "b"))
		synctest.Wait()

		closed := make(chan error, 1)
		go func() { closed <- w.Close() }()
		synctest.Wait()

		flushed := make(chan error, 1)
		go func() { flushed <- w.Flush(ctx) }()
		synctest.Wait()
		select {
		case err := <-flushed:
			t.Fatalf("Flush returned %v while two writes it had acknowledged were still "+
				"unapplied, because a Close was draining them", err)
		default:
		}

		release()
		synctest.Wait()
		if err := <-flushed; err != nil {
			t.Errorf("Flush: %v", err)
		}
		if err := <-closed; err != nil {
			t.Errorf("Close: %v", err)
		}
		for key, want := range map[string]string{"inflight": "a", "waiting": "b"} {
			if v, ok := g.value(t, key); !ok || v != want {
				t.Errorf("%s = %q, %v after Flush returned", key, v, ok)
			}
		}
	})
}

// idleTarget is a target whose writes cost as close to nothing as a write can,
// so that a benchmark over it measures the queue rather than the store behind
// it. It implements [iqkvs.StringWriter] so the queue takes the path a real
// engine gives it.
//
// It counts what it was asked to do, because that count is the only thing that
// says whether the branch a benchmark is named for was taken. A queue named for
// the merge whose drain goroutine happened to keep up with the producer merges
// nothing and times the branch the benchmark beside it is for, and the two
// would then be one measurement reported twice.
//
// The counter is a plain field and not an atomic one, which is what keeps the
// assertion off the measurement. One goroutine applies every write a benchmark
// here makes: the drain goroutine when there is a queue, and the single writing
// goroutine when there is not, and no benchmark here writes from two. Close
// joins the drain goroutine before [benchmarkEnqueue] reads the count, so the
// read is ordered after every increment. An atomic add is measurable against the
// enqueue on the shapes that apply every write, and this suite would then be
// reporting the assertion's price as the queue's.
type idleTarget struct{ applied int64 }

func (t *idleTarget) Set(context.Context, string, []byte) error {
	t.applied++
	return nil
}

func (t *idleTarget) SetString(context.Context, string, string) error {
	t.applied++
	return nil
}

func (t *idleTarget) Delete(context.Context, string) error { t.applied++; return nil }

// enqueueBranch is what an arm's name claims about the queue it is timing.
//
// It exists because the configuration is what decides the branch and the
// configuration used to arrive as an argument nothing checked. Handing
// BenchmarkWriterEnqueueOneKey the pass-through configuration satisfied every
// assertion in this file, because a pass-through applies exactly the writes it
// is handed, and the arm went on reporting a number for a queue it had never
// built.
type enqueueBranch struct {
	// queued says the configuration builds a queue with a drain goroutine
	// behind it rather than a pass-through.
	queued bool
	// coalescing says two writes to one key that wait together are merged.
	coalescing bool
	// merges says the timed loop must actually make that merge happen, which is
	// true of the one arm that drives a burst to a single key through a
	// coalescing queue and false everywhere else.
	merges bool
}

// heldTarget stops the drain goroutine inside one write, so that a probe can
// read what the queue is holding rather than race the drainer.
//
// It is only ever used before the timer starts. The target the arms are measured
// against is [idleTarget], which does nothing at all, because a probe's channels
// on the timed path would be measuring the probe.
type heldTarget struct {
	// entered carries the news that a write has reached this target. It is
	// buffered and offered rather than sent, so the writes that follow the one
	// the probe is waiting for do not block here as well as on release.
	entered chan struct{}
	release chan struct{}
}

func newHeldTarget() *heldTarget {
	return &heldTarget{entered: make(chan struct{}, 1), release: make(chan struct{})}
}

func (h *heldTarget) hold() error {
	select {
	case h.entered <- struct{}{}:
	default:
	}
	<-h.release
	return nil
}

func (h *heldTarget) Set(context.Context, string, []byte) error { return h.hold() }

func (h *heldTarget) SetString(context.Context, string, string) error { return h.hold() }

func (h *heldTarget) Delete(context.Context, string) error { return h.hold() }

// assertBranch proves that this arm is measuring the queue its name claims,
// before anything is timed.
//
// Two checks, and both are needed. The first is the configuration itself, which
// is the whole of what [memory.NewWriter] decides the branch from, so an arm
// handed the wrong one is caught by name rather than by a number somebody
// notices later. The second drives a queue built from that same configuration
// through the branch and reads what it is holding, so what the arm claims is a
// behaviour rather than a field that might one day stop deciding anything.
//
// Neither is on the measurement. The probe has its own writer and its own
// target and is closed before the timer starts.
func assertBranch(b *testing.B, cfg memory.Config, want enqueueBranch) {
	b.Helper()
	if queued := cfg.Writer.QueueDepth > 0; queued != want.queued {
		b.Fatalf("this arm was handed a queue depth of %d, and it is named for a %s",
			cfg.Writer.QueueDepth, queueShape(want.queued))
	}
	if cfg.Writer.Coalescing != want.coalescing {
		b.Fatalf("this arm was handed Coalescing=%v, and it is named for a queue that %s",
			cfg.Writer.Coalescing, mergeShape(want.coalescing))
	}
	if !want.queued {
		assertPassThrough(b, cfg)
		return
	}
	assertQueueMerges(b, cfg, want.coalescing)
}

func queueShape(queued bool) string {
	if queued {
		return "queue"
	}
	return "pass-through"
}

func mergeShape(coalescing bool) string {
	if coalescing {
		return "merges"
	}
	return "does not merge"
}

// assertPassThrough shows that the write is performed by the call that made it.
//
// That is the whole of what a pass-through is, and it is the one thing a queue
// of any depth never does. The count is read from the goroutine that wrote,
// which is safe here and only here: a pass-through has no drain goroutine, and
// the check above has already refused any configuration that would give it one.
func assertPassThrough(b *testing.B, cfg memory.Config) {
	b.Helper()
	tgt := &idleTarget{}
	w := memory.NewWriter(tgt, cfg)
	for i := 1; i <= benchProbeBurst; i++ {
		if err := w.SetString(context.Background(), "probe", "v"); err != nil {
			b.Fatalf("probing the pass-through: %v", err)
		}
		if tgt.applied != int64(i) {
			b.Fatalf("write %d of the probe had not reached the target when it returned, "+
				"so something is holding writes and this arm is not timing a pass-through", i)
		}
	}
	if err := w.Close(); err != nil {
		b.Fatalf("closing the probe: %v", err)
	}
}

// assertQueueMerges shows whether two writes to one key waiting together become
// one, which is the branch the two modes part at.
//
// The first write is taken out of the queue at once and stopped inside the
// target, so the burst that follows waits in the queue rather than racing the
// drain goroutine, and what the queue is holding is then a fact rather than a
// likelihood. A coalescing queue holds one place for the burst and a default
// queue holds one per write.
func assertQueueMerges(b *testing.B, cfg memory.Config, coalescing bool) {
	b.Helper()
	tgt := newHeldTarget()
	w := memory.NewWriter(tgt, cfg)
	ctx := context.Background()

	if err := w.SetString(ctx, "probe", "v"); err != nil {
		b.Fatalf("probing the queue: %v", err)
	}
	<-tgt.entered
	for range benchProbeBurst {
		if err := w.SetString(ctx, "probe", "v"); err != nil {
			b.Fatalf("probing the queue: %v", err)
		}
	}
	pending := w.Pending()

	close(tgt.release)
	if err := w.Close(); err != nil {
		b.Fatalf("closing the probe: %v", err)
	}

	want := benchProbeBurst
	if coalescing {
		want = 1
	}
	if pending != want {
		b.Fatalf("%d writes to one key left %d waiting in the queue, and a queue that %s "+
			"leaves %d, so this arm is not timing the mode it is named for",
			benchProbeBurst, pending, mergeShape(coalescing), want)
	}
}

// benchProbeBurst is how many writes to one key [assertBranch] drives through
// the queue before the timer starts. Small, because it says which branch the
// queue took rather than anything about how the branch scales, and comfortably
// under every depth an arm here configures.
const benchProbeBurst = 4

// benchmarkEnqueue drives one key or many through a queue of the given shape.
//
// Both halves of the pipeline are timed, because both are what a caller waits
// for: a write claims a place and the drain goroutine frees it, so a queue the
// producer outruns paces the producer at the drainer's rate whatever the
// enqueue itself costs. That is the distinction that made the cost of this path
// hard to read. The two key counts separate them: a burst to one key is the
// case a coalescing queue collapses and a default one does not, so the pair
// says which of the two modes is being paid for.
func benchmarkEnqueue(b *testing.B, cfg memory.Config, keys int, want enqueueBranch) {
	assertBranch(b, cfg, want)
	tgt := &idleTarget{}
	w := memory.NewWriter(tgt, cfg)
	ctx := context.Background()
	ks := make([]string, keys)
	for i := range ks {
		ks[i] = "key-" + strconv.Itoa(i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	writes := 0
	for i := 0; b.Loop(); i++ {
		if err := w.SetString(ctx, ks[i%keys], "v"); err != nil {
			b.Fatal(err)
		}
		writes++
	}
	b.StopTimer()
	// Close drains, so every write this loop made has reached the target by the
	// time the count below is read.
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}

	applied := tgt.applied
	b.ReportMetric(float64(applied)/float64(writes), "applied/op")
	if want.merges {
		// The merge is the branch this benchmark is named for, and a queue that
		// applied one write per write did not take it, whether because the
		// configuration it was handed does not coalesce or because the drain
		// goroutine kept up and nothing was ever waiting beside anything else.
		// Either way what was timed is the shape the benchmark beside it times,
		// and the pair would be one measurement reported twice.
		if applied >= int64(writes) {
			b.Fatalf("the target applied %d of %d writes, so nothing merged and this is not "+
				"a measurement of the coalescing path", applied, writes)
		}
		return
	}
	// Every other benchmark is named for applying what it accepted: distinct
	// keys have nothing to merge onto whatever the mode, and a pass-through
	// holds nothing for anything to merge with. Fewer applications than writes
	// means writes merged that this benchmark is not for.
	if applied != int64(writes) {
		b.Fatalf("the target applied %d of %d writes, and nothing this benchmark is for "+
			"merges, so writes merged or the queue lost one", applied, writes)
	}
}

// The enqueue path, in both modes and at both ends of the key count.
//
// This is B-MEM-07's harness for criterion 33 and the only place the cost
// of the two modes is settled: no comment here or in [memory.Writer] states
// what either of them costs, because a number in a comment is a number nobody
// re-measures. What the suite is for is the trade the option is about, which is
// the applications and the publications a burst to one key no longer makes
// against what the merge costs a queue whose keys are all different.
//
// The queue is deep enough that a burst is absorbed rather than paced by the
// drain goroutine at every step, which is the depth a caller who wanted a queue
// would choose. Everything else is the default configuration.
const benchQueueDepth = 1024

func BenchmarkWriterEnqueueOneKey(b *testing.B) {
	benchmarkEnqueue(b, writerConfig(benchQueueDepth, memory.QueueBlock), 1,
		enqueueBranch{queued: true})
}

func BenchmarkWriterEnqueueOneKeyCoalescing(b *testing.B) {
	benchmarkEnqueue(b, coalescingConfig(benchQueueDepth, memory.QueueBlock), 1,
		enqueueBranch{queued: true, coalescing: true, merges: true})
}

func BenchmarkWriterEnqueueManyKeys(b *testing.B) {
	benchmarkEnqueue(b, writerConfig(benchQueueDepth, memory.QueueBlock), 4096,
		enqueueBranch{queued: true})
}

func BenchmarkWriterEnqueueManyKeysCoalescing(b *testing.B) {
	benchmarkEnqueue(b, coalescingConfig(benchQueueDepth, memory.QueueBlock), 4096,
		enqueueBranch{queued: true, coalescing: true})
}

// The floor the two modes are measured against: no queue, no drain goroutine
// and no semaphore, so what is timed is the call itself reaching the target.
func BenchmarkWriterEnqueuePassThrough(b *testing.B) {
	benchmarkEnqueue(b, writerConfig(0, memory.QueueBlock), 1, enqueueBranch{})
}
