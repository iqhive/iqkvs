package lincheck

import (
	"context"
	"errors"
	"fmt"
	"github.com/anishathalye/porcupine"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// markerPrefix begins the value written last to every key, so that the
// collector knows it has everything.
//
// Per key ordering is what makes this work and it is the only thing that has
// to: once the marker for a key has been delivered, every earlier change to
// that key has been delivered too, whatever is still in flight for the others.
//
// The key is part of the value rather than the prefix alone, because the
// witness below attributes an event to a write by its value and two keys
// carrying the same marker would make two writes indistinguishable.
const markerPrefix = "\x02marker-"

// markerFor is the marker value for one key.
func markerFor(key string) string { return markerPrefix + key }

// isMarker reports whether a delivered value is a marker.
func isMarker(value string) bool { return strings.HasPrefix(value, markerPrefix) }

// syncKey is written until the subscriber answers, so that the run knows the
// subscription exists before anything it wants to see happens.
//
// A subscription describes the store from the moment it exists, and the moment
// it exists is when the hub has registered it, which is inside the iteration of
// a sequence started on another goroutine. Writing first and trusting that the
// goroutine had got there produced exactly the defect this apparatus is
// supposed to find in the store: a subscriber whose first event carried a
// previous value from a change it had never been told about. It was the
// checker's own race, and the handshake is what tells the two apart for good.
const syncKey = "\x03sync"

// eventDrainBudget is how long the run waits for the markers.
//
// It is generous because it is not measuring anything. A machine under load can
// leave a subscriber unscheduled for a long time, and the only wrong answer
// here would be to call that a defect in the stream.
const eventDrainBudget = 30 * time.Second

// recordedEvent is one delivered event and the moment it arrived.
type recordedEvent struct {
	event iqkvs.Event
	at    int64
}

// eventLog collects a subscription on its own goroutine.
type eventLog struct {
	mu     sync.Mutex
	events []recordedEvent
	err    error
	// markers counts the markers delivered and taken those awaitMarkers has
	// already waited for; marked says that markers has moved.
	markers int
	taken   int
	marked  chan struct{}
	ready   chan struct{}
	done    chan struct{}
}

// newEventLog returns a log ready to collect one subscription.
func newEventLog() *eventLog {
	return &eventLog{
		marked: make(chan struct{}, 1),
		ready:  make(chan struct{}, 1),
		done:   make(chan struct{}),
	}
}

// collect runs the subscription until the context ends.
func (l *eventLog) collect(ctx context.Context, w iqkvs.Watcher, o iqkvs.WatchOptions, rec recorder) {
	defer close(l.done)
	for e, err := range w.Watch(ctx, o) {
		if err != nil {
			l.mu.Lock()
			l.err = err
			l.mu.Unlock()
			return
		}
		if e.Key == syncKey {
			select {
			case l.ready <- struct{}{}:
			default:
			}
			continue
		}
		l.mu.Lock()
		l.events = append(l.events, recordedEvent{event: e, at: rec.now()})
		marker := isMarker(string(e.Value))
		if marker {
			l.markers++
		}
		l.mu.Unlock()
		if marker {
			select {
			case l.marked <- struct{}{}:
			default:
			}
		}
	}
}

// awaitSubscription writes to the sync key until the subscriber answers.
//
// It writes repeatedly rather than once, because a write made before the hub
// registered the subscriber is not delivered to it at all and there would be
// nothing to wait for. The pause between attempts is what stops a store on a
// busy machine being hammered while its subscriber waits to be scheduled.
func (l *eventLog) awaitSubscription(store iqkvs.Store) error {
	deadline := time.After(eventDrainBudget)
	for {
		if err := store.Set(context.Background(), syncKey, []byte("s")); err != nil {
			return fmt.Errorf("lincheck: the sync write failed: %w", err)
		}
		select {
		case <-l.ready:
			return nil
		case <-l.done:
			return errors.New("lincheck: the subscription ended before it acknowledged anything")
		case <-deadline:
			return fmt.Errorf("lincheck: the subscription did not acknowledge a write within %v", eventDrainBudget)
		case <-time.After(100 * time.Microsecond):
		}
	}
}

// awaitMarkers waits for one marker per key, or gives up.
func (l *eventLog) awaitMarkers(n int) error {
	deadline := time.After(eventDrainBudget)
	for !l.take(n) {
		select {
		case <-l.marked:
		case <-l.done:
			return errors.New("lincheck: the subscription ended before its markers arrived")
		case <-deadline:
			return fmt.Errorf("lincheck: the markers did not arrive within %v", eventDrainBudget)
		}
	}
	return nil
}

// take marks n more markers as waited for, if that many have arrived since the
// last wait, and reports whether it did.
func (l *eventLog) take(n int) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.markers-l.taken < n {
		return false
	}
	l.taken += n
	return true
}

// recorded returns the events, once the collector has stopped.
func (l *eventLog) recorded() ([]recordedEvent, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.events, l.err
}

// checkEventStream asks whether a subscriber rebuilding state from the change
// stream ends up holding something the store's own readers agree with.
//
// The last checkpoint spent three rounds on exactly this, and what it settled
// was the hub's promise rather than a search over it: every event about one key
// arrives in the order the changes were applied, and nothing is missed while
// the subscription is live. This column holds the stream to that promise three
// ways and then uses it as evidence.
//
// The first way is the chain. Each event carries the previous value as well as
// the new one, so the events for one key form a chain, and a chain with a link
// missing or two links swapped is visible without knowing anything about what
// the writers did.
//
// The second is completeness: the values delivered for a key are exactly the
// values written to it, neither invented nor dropped.
//
// The third is the one this column exists for. The stream claims an order over
// writes that genuinely overlapped, which is a claim no reader made and which
// real time may forbid. So each write is pinned at the instant the stream
// implies, inside its own call and return, and the store's concurrent readers
// are then checked against that pinned order. If they all fit, the order the
// subscriber was given is an order every reader agreed with, which is the
// property a subscriber rebuilding state depends on and which nothing here had
// ever searched for.
func checkEventStream(st *opened, o Options) result {
	watcher, ok := st.ManagedStore.(iqkvs.Watcher)
	if !ok {
		return result{detail: "the store implements no Watcher, so there is no stream to record"}
	}

	keys := crossKeys("event-", o.Keys)
	writers := max(o.clients()/2, 1)
	readers := max(o.clients()-writers, 1)
	rounds := o.Ops
	rec := newRecorder(o)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	log := newEventLog()
	go log.collect(ctx, watcher, iqkvs.WatchOptions{
		WithValues: true,
		PrevValue:  true,
		// Sized above everything this run can produce, because a subscriber
		// that falls behind is told so and then has a hole, and a hole here
		// would be reported as the stream having lost an event when what it
		// lost was a race with this function's own arithmetic.
		Buffer: writers*rounds + len(keys) + 64,
	}, rec)

	background := context.Background()
	if err := log.awaitSubscription(st); err != nil {
		return result{detail: err.Error()}
	}

	h := &kvtest.History{}
	var wg sync.WaitGroup
	for client := range writers {
		wg.Go(func() {
			// Writes only. A delete event names no value, so one of several
			// concurrent deletes of a key cannot be told from another, and the
			// pinned order below would be guessing which write an event was
			// about. Removals are held to the same chain by [checkRemovalOrder]
			// below, where one goroutine makes them unambiguous.
			for i := range rounds {
				key := keys[(client+i)%len(keys)]
				value := "w" + strconv.Itoa(client) + "-" + strconv.Itoa(i)
				op := kvtest.Op{Client: client, Key: key, Kind: kvtest.OpSet, Input: value}
				op.Call = rec.now()
				op.Err = st.Set(background, key, []byte(value))
				op.Return = rec.now()
				h.Record(op)
			}
		})
	}
	for r := range readers {
		client := writers + r
		wg.Go(func() {
			for i := range rounds {
				key := keys[(client+i)%len(keys)]
				op := kvtest.Op{Client: client, Key: key, Kind: kvtest.OpGet}
				op.Call = rec.now()
				v, found, err := st.Get(background, key)
				op.Output, op.Found, op.Err = string(v), found, err
				op.Return = rec.now()
				h.Record(op)
			}
		})
	}
	wg.Wait()

	// Written after every writer has returned, so that per key ordering makes
	// the marker's arrival a proof that everything before it has arrived.
	for _, k := range keys {
		op := kvtest.Op{Client: writers + readers, Key: k, Kind: kvtest.OpSet, Input: markerFor(k)}
		op.Call = rec.now()
		op.Err = st.Set(background, k, []byte(markerFor(k)))
		op.Return = rec.now()
		h.Record(op)
	}
	if err := log.awaitMarkers(len(keys)); err != nil {
		return result{detail: err.Error()}
	}
	cancel()
	<-log.done

	events, watchErr := log.recorded()
	if watchErr != nil {
		return result{detail: "the subscription ended with an error: " + watchErr.Error()}
	}
	if err := checkStreamHealth(events); err != nil {
		return result{ops: len(events), err: err, detail: err.Error()}
	}
	if err := checkChain(events); err != nil {
		return result{ops: len(events), err: err, detail: err.Error()}
	}
	if err := checkStreamIsAWitness(h, events, o.Budget); err != nil {
		return result{ops: len(events), err: err, detail: err.Error()}
	}
	idempotent, err := checkRemovalOrder(st, watcher, rec)
	if err != nil {
		return result{ops: len(events), err: err, detail: err.Error()}
	}

	note := ""
	if idempotent > 0 {
		note = "; the store also announced " + strconv.Itoa(idempotent) +
			" change events that changed nothing, which a rebuilding subscriber absorbs and a " +
			"counter of removals does not"
	}
	return result{
		ops: len(events),
		detail: "the chain of previous values was unbroken, every write appeared exactly once, " +
			"and the order the stream claimed over " + strconv.Itoa(len(events)) +
			" events is one the store's own readers agreed with; removals were driven from one " +
			"writer and left a subscriber holding what the store holds" + note,
	}
}

// checkStreamHealth reports the events that mean the stream stopped describing
// the changes and started describing itself.
//
// None of them is a defect in the store. A lagged subscriber is the documented
// answer to a subscriber that cannot keep up, and a reset is the documented
// answer to a wholesale replacement. They are refused here because the checks
// below read the stream as a complete record, and a run in which one of these
// appeared is a run whose evidence has a hole rather than a run that found one.
func checkStreamHealth(events []recordedEvent) error {
	for _, e := range events {
		switch e.event.Type { //nolint:exhaustive // The rest are ordinary changes and are what every other check here reads.
		case iqkvs.EventLagged:
			return fmt.Errorf("lincheck: the subscriber fell behind and lost %d events, so this run proves nothing; "+
				"the buffer this column asks for is too small for the sizes it was given", e.event.Dropped)
		case iqkvs.EventReset, iqkvs.EventResyncRequired:
			return fmt.Errorf("lincheck: the stream reported %v, which nothing in this run should cause", e.event.Type)
		}
	}
	return nil
}

// checkChain follows each key's previous values through the stream.
//
// A subscriber rebuilding state applies the events for a key in the order they
// arrive, so the previous value an event carries is that subscriber's own
// current value if the order is right and something else if it is not. Two
// events swapped, or one missing, breaks the chain at the break rather than at
// the end, which is what makes this worth checking separately from the search:
// it names the pair.
func checkChain(events []recordedEvent) error {
	type link struct {
		value   string
		present bool
	}
	held := map[string]link{}
	for i, e := range events {
		ev := e.event
		if ev.Key == "" {
			continue
		}
		prev, seen := held[ev.Key]
		switch {
		case !seen && ev.Prev != nil:
			return fmt.Errorf(
				"lincheck: event %d is the first for key %q and carries a previous value of %q, "+
					"but the subscription began before anything was written",
				i, ev.Key, ev.Prev)
		case seen && prev.present && string(ev.Prev) != prev.value:
			return fmt.Errorf(
				"lincheck: event %d for key %q carries a previous value of %q, and the event before "+
					"it left that key holding %q; the chain a subscriber rebuilds from is broken here",
				i, ev.Key, ev.Prev, prev.value)
		case seen && !prev.present && ev.Prev != nil:
			return fmt.Errorf(
				"lincheck: event %d for key %q carries a previous value of %q, and the event before "+
					"it removed that key", i, ev.Key, ev.Prev)
		}

		if ev.Type == iqkvs.EventPut {
			held[ev.Key] = link{value: string(ev.Value), present: true}
			continue
		}
		held[ev.Key] = link{}
	}
	return nil
}

// checkStreamIsAWitness asks whether the order the stream claimed is an order
// the store's own readers agreed with.
//
// The stream orders writes that genuinely overlapped, and that is a claim no
// reader made: two writers that overlap on one key are both correct whichever
// wins, and only the stream says which did. So the search is given the real
// call and return of every operation, and a model that will accept a write only
// when it is the next one the stream announced for that key. If some ordering
// satisfies both, the order the subscriber was handed is a linearization of the
// whole history, which is precisely what a subscriber rebuilding state needs
// and what nothing here had ever searched for. If none does, either the stream
// claimed an order real time forbids or a reader saw something that order
// cannot explain, and neither is something a subscriber can be asked to live
// with.
//
// Pinning each write to a point implied by the stream would have been the
// obvious way to do this and it is wrong. An instant chosen greedily inside a
// write's window is earlier than the instant the write really took, so a reader
// that correctly returned the old value in between is then contradicted by a
// timeline this function invented. Constraining the order and leaving the
// windows alone asks the question without answering part of it first.
func checkStreamIsAWitness(h *kvtest.History, events []recordedEvent, budget time.Duration) error {
	byValue := map[string]kvtest.Op{}
	written := map[string]int{}
	var ops []porcupine.Operation
	for _, op := range h.Ops() {
		if op.Err != nil {
			continue
		}
		switch op.Kind { //nolint:exhaustive // This column's writers never delete; see the comment on its writer loop.
		case kvtest.OpSet:
			if _, clash := byValue[op.Input]; clash {
				return fmt.Errorf("lincheck: two writes carried the value %q, so no event can be attributed to one of them", op.Input)
			}
			byValue[op.Input] = op
			written[op.Key]++
			ops = append(ops, porcupine.Operation{
				ClientId: op.Client,
				Input:    input{key: op.Key, kind: kvtest.OpSet, value: op.Input},
				Output:   output{},
				Call:     op.Call,
				Return:   op.Return,
			})
		case kvtest.OpGet:
			ops = append(ops, porcupine.Operation{
				ClientId: op.Client,
				Input:    input{key: op.Key, kind: kvtest.OpGet},
				Output:   output{value: op.Output, found: op.Found},
				Call:     op.Call,
				Return:   op.Return,
			})
		}
	}

	announced := map[string][]string{}
	for i, e := range events {
		ev := e.event
		if ev.Type != iqkvs.EventPut {
			return fmt.Errorf("lincheck: event %d is a %v, and this column's writers only ever write", i, ev.Type)
		}
		op, known := byValue[string(ev.Value)]
		if !known {
			return fmt.Errorf("lincheck: event %d announced the value %q for key %q at %dns, which nobody wrote",
				i, ev.Value, ev.Key, e.at)
		}
		if op.Key != ev.Key {
			return fmt.Errorf("lincheck: event %d announced the value %q under key %q, and it was written to %q",
				i, ev.Value, ev.Key, op.Key)
		}
		announced[ev.Key] = append(announced[ev.Key], string(ev.Value))
	}

	for key, n := range written {
		if len(announced[key]) != n {
			return fmt.Errorf(
				"lincheck: %d writes to key %q completed and the stream announced %d of them; a subscriber "+
					"told about a subset of the writes rebuilds a state no reader ever saw",
				n, key, len(announced[key]))
		}
	}

	return search(witnessModel(announced), ops, budget)
}

// witnessState is a register and how far through the stream's order for that
// key the search has reached.
type witnessState struct {
	value string
	found bool
	// pos is the number of announced writes already placed for this key. It is
	// what turns the stream from something checked into something checked
	// against: a write is only ever accepted in the position the stream gave
	// it, so an ordering the search finds is an ordering the stream claimed.
	pos int
}

// witnessModel is the register, constrained to the order the stream announced.
func witnessModel(announced map[string][]string) porcupine.Model {
	return porcupine.Model{
		Init: func() any { return witnessState{} },
		Step: func(st, inp, out any) (bool, any) {
			s := st.(witnessState)
			in := inp.(input)
			switch in.kind {
			case kvtest.OpSet:
				order := announced[in.key]
				if s.pos >= len(order) || order[s.pos] != in.value {
					return false, s
				}
				return true, witnessState{value: in.value, found: true, pos: s.pos + 1}
			case kvtest.OpDelete:
				return true, witnessState{pos: s.pos}
			default:
				o := out.(output)
				return o.found == s.found && (!o.found || o.value == s.value), s
			}
		},
		Equal: func(a, b any) bool { return a.(witnessState) == b.(witnessState) },
		DescribeOperation: func(inp, out any) string {
			in := inp.(input)
			o := out.(output)
			switch in.kind {
			case kvtest.OpSet:
				return "set(" + strconv.Quote(in.value) + ")"
			case kvtest.OpDelete:
				return "delete()"
			default:
				if o.found {
					return "get() = " + strconv.Quote(o.value)
				}
				return "get() = miss"
			}
		},
		DescribeState: func(st any) string {
			s := st.(witnessState)
			if !s.found {
				return "miss after " + strconv.Itoa(s.pos) + " announced writes"
			}
			return strconv.Quote(s.value) + " after " + strconv.Itoa(s.pos) + " announced writes"
		},
		Partition: partitionByKey,
	}
}

// checkRemovalOrder holds removals to the same chain, from one goroutine, and
// reports how many events the store announced that changed nothing.
//
// The concurrent part above writes and never deletes, because a delete event
// names no value and several concurrent deletes of one key are
// indistinguishable in the stream. That is a limitation of the attribution and
// not of the store, so the removals are checked here instead, where one writer
// makes the sequence of changes exact: a put over nothing, a put over that, a
// removal, a second removal that changes nothing, and a put over the emptiness
// the first removal left.
//
// What the second removal produces is not something this package decides. A
// store here announces it as a removal, with no previous value, for a key that
// was not there, so a subscriber is told about a change that did not happen.
// That is harmless to a subscriber rebuilding state, because applying it leaves
// the state where it was, and it is not harmless to a reader of the stream who
// counts removals: the store's own Stats does not count it as one. So the check
// is on what a subscriber rebuilds rather than on the count of events, and the
// count of events that changed nothing is returned and reported rather than
// failed. Deciding whether the store should announce them belongs to the
// package that publishes them.
func checkRemovalOrder(st *opened, watcher iqkvs.Watcher, rec recorder) (int, error) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	key := "removal-0"
	log := newEventLog()
	go log.collect(ctx, watcher, iqkvs.WatchOptions{WithValues: true, PrevValue: true, Buffer: 64}, rec)
	if err := log.awaitSubscription(st); err != nil {
		return 0, err
	}

	drive := context.Background()
	steps := []struct {
		set   bool
		value string
	}{
		{set: true, value: "a"},
		{set: true, value: "b"},
		{},
		{},
		{set: true, value: "c"},
		{},
		{set: true, value: markerFor(key)},
	}
	for _, s := range steps {
		var err error
		switch {
		case s.set:
			err = st.Set(drive, key, []byte(s.value))
		default:
			err = st.Delete(drive, key)
		}
		if err != nil {
			return 0, fmt.Errorf("lincheck: the removal sequence could not be driven: %w", err)
		}
	}
	if err := log.awaitMarkers(1); err != nil {
		return 0, err
	}
	cancel()
	<-log.done

	events, err := log.recorded()
	if err != nil {
		return 0, fmt.Errorf("lincheck: the removal subscription ended with an error: %w", err)
	}
	if err := checkChain(events); err != nil {
		return 0, err
	}

	// What a subscriber rebuilds, and which events moved it. An event that left
	// the rebuilt state where it was is counted and set aside, because it is a
	// statement about the store's announcements and not about the order of its
	// changes, which is what this column is for.
	type change struct {
		kind  iqkvs.EventType
		value string
		prev  string
	}
	var moved []change
	idempotent := 0
	held, present := "", false
	for i, e := range events {
		ev := e.event
		switch ev.Type {
		case iqkvs.EventPut:
			if present && string(ev.Value) == held {
				idempotent++
				continue
			}
			held, present = string(ev.Value), true
		case iqkvs.EventDelete:
			if !present {
				idempotent++
				continue
			}
			held, present = "", false
		default:
			return 0, fmt.Errorf("lincheck: removal event %d is a %v, and nothing in this sequence causes one", i, ev.Type)
		}
		moved = append(moved, change{kind: ev.Type, value: string(ev.Value), prev: string(ev.Prev)})
	}

	want := []change{
		{kind: iqkvs.EventPut, value: "a"},
		{kind: iqkvs.EventPut, value: "b", prev: "a"},
		{kind: iqkvs.EventDelete, prev: "b"},
		{kind: iqkvs.EventPut, value: "c"},
		{kind: iqkvs.EventDelete, prev: "c"},
		{kind: iqkvs.EventPut, value: markerFor(key)},
	}
	if len(moved) != len(want) {
		return 0, fmt.Errorf(
			"lincheck: a sequence of four writes and three deletes, one of which removed nothing, moved a "+
				"subscriber's state %d times and should have moved it %d", len(moved), len(want))
	}
	for i, w := range want {
		if moved[i] != w {
			return 0, fmt.Errorf(
				"lincheck: the change a subscriber applied at position %d is %v value=%q prev=%q, and the "+
					"sequence driven from one goroutine can only have produced %v value=%q prev=%q",
				i, moved[i].kind, moved[i].value, moved[i].prev, w.kind, w.value, w.prev)
		}
	}

	// The rebuilt state has to be the store's state, which is the whole point of
	// rebuilding it and the one thing the sequence above cannot check on its own.
	value, found, err := st.Get(drive, key)
	if err != nil {
		return 0, fmt.Errorf("lincheck: reading the key the removal sequence left behind failed: %w", err)
	}
	if found != present || (found && string(value) != held) {
		return 0, fmt.Errorf(
			"lincheck: a subscriber that applied every event holds present=%t value=%q, and the store holds "+
				"present=%t value=%q", present, held, found, value)
	}
	return idempotent, nil
}

// publicationRounds is how many times the writer rewrites every hot key.
//
// Each round is one more chance for a reader to be handed a value from the
// wrong side of a publication, and the check is linear in the rounds, so this
// is not a budget so much as a resolution. Eight is enough for a directory that
// widens under the run to widen between rounds rather than only before the
// first one.
const publicationRounds = 8

// publicationHotKeys is the size of the set a reader reads from.
//
// It is small because the claim is per key: a reader and a writer have to meet
// on one key for a disagreement about that key's publication to exist at all.
// The store is made large by the growth writes below, not by this.
const publicationHotKeys = 32

// checkPublication asks whether the moment a write becomes visible is a single
// moment every reader agrees on, at a size no search can reach.
//
// The design's correctness argument for the extendible-directory variant
// is that a reader always observes a superset table, that a writer holds the
// resize lock, and that the linearization point is the last covering directory
// store. The last of those is the part a test can attack, and the attack has to
// happen while the directory is widening, because a widening is the one moment
// the covering store publishes a table laid out differently from the one the
// reader loaded. A widening needs more entries in a shard than Porcupine can
// search over, so this column does not search. It writes a rising round number
// into a small hot set while the same writer grows the store underneath it, and
// then asks three questions of the readings, all of them linear in the number
// of rounds rather than exponential in the overlap.
//
// The first is that no reader saw a round before the write that produced it was
// even called, which is a value from the future. The second is that no reader
// was called after round r+1's write had returned and still came back with
// round r, which is a reader disagreeing with the writer. The third is that no
// reader was called after another reader had returned round r+1 and still came
// back with round r, which is two readers disagreeing about when round r
// stopped being the answer, and which can happen while the write is still
// running, where the second question cannot see it. For one writer whose rounds
// only ever rise, the first two make the store a regular register and the third
// makes it an atomic one, which is per-key linearizability for this workload.
func checkPublication(st *opened, o Options) result {
	hot := publicationHotKeys
	slots := publicationRounds + 1
	ctx := context.Background()
	rec := newRecorder(o)

	// Indexed by key times slots plus round, so that the whole record is two
	// flat slices rather than a map per key: the readers touch these on every
	// observation, and a map there would be measuring the recorder.
	writeCall := make([]int64, hot*slots)
	writeReturn := make([]int64, hot*slots)
	for i := range writeCall {
		writeCall[i], writeReturn[i] = -1, -1
	}

	hotKey := func(k int) string { return "hot-" + strconv.Itoa(k) }

	// Round zero before anything reads, so that a miss is always a defect
	// rather than a key the writer has not reached yet.
	for k := range hot {
		writeCall[k*slots] = rec.now()
		if err := st.Set(ctx, hotKey(k), []byte("0")); err != nil {
			return result{detail: "the store refused the initial write: " + err.Error(), err: err}
		}
		writeReturn[k*slots] = rec.now()
	}

	done := make(chan struct{})
	readers := max(o.clients()-1, 1)
	views := make([]*publicationView, readers)

	// Every reader reads every hot key once before the first round and once
	// after the last, besides whatever it reads in between. Without the two
	// sweeps a reader the scheduler did not run until the writer had finished
	// observed nothing, and a run in which no reader observed anything passed:
	// under a coverage build on a busy machine the stale store below was
	// accepted over zero observations. The first sweep is what the writer
	// waits for, and the last is a reading of every key from after every round
	// was written, which is the reading a stale store cannot answer correctly.
	var wg, swept sync.WaitGroup
	swept.Add(readers)
	for reader := range readers {
		v := newPublicationView(hot, slots)
		views[reader] = v
		wg.Go(func() {
			read := func(k int) {
				call := rec.now()
				value, found, err := st.Get(ctx, hotKey(k))
				v.observe(k, slots, string(value), found, err, call, rec.now())
			}
			for k := range hot {
				read(k)
			}
			swept.Done()
			r := rand.New(rand.NewPCG(o.Seed, uint64(reader)+1))
			for {
				select {
				case <-done:
					for k := range hot {
						read(k)
					}
					return
				default:
				}
				read(r.IntN(hot))
			}
		})
	}
	swept.Wait()

	// One writer, because the rounds have to be totally ordered in real time
	// for the staleness question to have an answer at all: with two writers on
	// one key, a reader holding the older of two overlapping rounds is not
	// stale, it is early, and this column would be asking a question the
	// single-key column already asks properly.
	growthPerStep := max(o.Large/(publicationRounds*hot), 1)
	grown := 0
	var lastReturn int64
	for round := 1; round <= publicationRounds; round++ {
		value := []byte(strconv.Itoa(round))
		for k := range hot {
			i := k*slots + round
			writeCall[i] = rec.now()
			if err := st.Set(ctx, hotKey(k), value); err != nil {
				close(done)
				wg.Wait()
				return result{detail: "the store refused a hot write: " + err.Error(), err: err}
			}
			writeReturn[i] = rec.now()
			lastReturn = writeReturn[i]

			// The growth is what makes the directory widen while the readers
			// are reading, which is the whole reason this column is not just
			// the single-key column with different values.
			for range growthPerStep {
				if err := st.Set(ctx, "grow-"+strconv.Itoa(grown), []byte("g")); err != nil {
					close(done)
					wg.Wait()
					return result{detail: "the store refused a growth write: " + err.Error(), err: err}
				}
				grown++
			}
		}
	}

	// The last sweep is only a reading from after every round if the clock
	// can tell it was taken after the last round returned, and a clock that
	// advances on a timer interrupt often cannot: the sweep starts within
	// microseconds of the last write's return, so on Windows' default tick it
	// often reads the same instant, the verdict rightly reads that as
	// overlap, and on such a clock a store serving stale reads was accepted.
	// Waiting for the clock to move past that return is what makes the sweep
	// evidence on any clock; on a fine one the first reading has already
	// moved.
	rec.after(lastReturn)
	close(done)
	wg.Wait()

	merged := mergePublicationViews(views, hot, slots)
	return merged.verdict(hot, slots, writeCall, writeReturn, grown)
}

// publicationView is one reader's summary of what it saw.
//
// A reader performs far more reads than a history could hold, and none of them
// carries information beyond the earliest and the latest time it saw each round
// of each key. Keeping those two numbers instead of the reads themselves is
// what lets a reader run flat out for the whole of the writer's program without
// the recording becoming the thing being measured.
type publicationView struct {
	// minReturn is the earliest moment this reader returned that round for that
	// key, and maxCall the latest moment it was called and still returned it.
	minReturn []int64
	maxCall   []int64
	// misses and failures are reads that found nothing and reads that failed.
	// Neither is possible in this workload, so either is a defect.
	misses, failures int
	// unknown counts values the writer never wrote, which is the one thing the
	// two time checks cannot see.
	unknown int
}

// newPublicationView returns a view with every slot unobserved.
func newPublicationView(keys, slots int) *publicationView {
	v := &publicationView{
		minReturn: make([]int64, keys*slots),
		maxCall:   make([]int64, keys*slots),
	}
	for i := range v.minReturn {
		v.minReturn[i], v.maxCall[i] = math.MaxInt64, -1
	}
	return v
}

// observe folds one read into the view.
func (v *publicationView) observe(k, slots int, value string, found bool, err error, call, ret int64) {
	switch {
	case err != nil:
		v.failures++
		return
	case !found:
		v.misses++
		return
	}
	round, convErr := strconv.Atoi(value)
	if convErr != nil || round < 0 || round > publicationRounds {
		v.unknown++
		return
	}
	i := k*slots + round
	v.minReturn[i] = min(v.minReturn[i], ret)
	v.maxCall[i] = max(v.maxCall[i], call)
}

// mergePublicationViews combines the readers' summaries into one.
//
// The question is about readers disagreeing with one another, so the check runs
// over the union: the earliest return of a round across every reader against
// the latest call that still saw the round before it across every reader.
func mergePublicationViews(views []*publicationView, keys, slots int) *publicationView {
	out := newPublicationView(keys, slots)
	for _, v := range views {
		out.misses += v.misses
		out.failures += v.failures
		out.unknown += v.unknown
		for i := range out.minReturn {
			out.minReturn[i] = min(out.minReturn[i], v.minReturn[i])
			out.maxCall[i] = max(out.maxCall[i], v.maxCall[i])
		}
	}
	return out
}

// verdict reports what the merged readings mean.
func (v *publicationView) verdict(keys, slots int, writeCall, writeReturn []int64, grown int) result {
	observed := 0
	for i := range v.minReturn {
		if v.maxCall[i] >= 0 {
			observed++
		}
	}
	res := result{ops: observed}

	// A read that failed, missed or returned a value nobody wrote observes no
	// round, so a run whose every read went wrong also observed nothing. Those
	// arms come first so that such a run is reported by what went wrong with
	// its reads, and not as a run that never read at all.
	switch {
	case v.failures > 0:
		res.err = fmt.Errorf("lincheck: %d reads of a key that is always present failed", v.failures)
	case v.misses > 0:
		res.err = fmt.Errorf("lincheck: %d reads missed a key that was written before any read began", v.misses)
	case v.unknown > 0:
		res.err = fmt.Errorf("lincheck: %d reads returned a value no writer ever wrote", v.unknown)
	case observed == 0:
		// Nothing was seen and nothing went wrong, so nothing was checked,
		// and a pass would claim a run that did not happen.
		res.err = errors.New("lincheck: the readers observed no round of any key, so the run checked nothing")
	}
	if res.err != nil {
		res.detail = res.err.Error()
		return res
	}

	// Both comparisons are strict, because two equal readings order nothing. A
	// read called at the instant the next round's write returned may have been
	// called before that return, and one that returned at the instant its own
	// round's write was called may have returned after that call. On a clock
	// that advances on a timer interrupt that describes most of the reads in a
	// run, and reading the tie as an order refused every subject on the
	// Windows race leg, the ones guarded by a single mutex included.
	for k := range keys {
		for round := range slots {
			i := k*slots + round
			if v.maxCall[i] < 0 {
				continue
			}
			if c := writeCall[i]; c >= 0 && v.minReturn[i] < c {
				res.err = fmt.Errorf(
					"lincheck: a read of hot-%d returned round %d at %dns, and the write that "+
						"produced that round was not called until %dns; the value came from the future",
					k, round, v.minReturn[i], c)
				res.detail = res.err.Error()
				return res
			}
			next := i + 1
			if round+1 >= slots || writeReturn[next] < 0 {
				continue
			}
			if v.maxCall[i] > writeReturn[next] {
				res.err = fmt.Errorf(
					"lincheck: a read of hot-%d was called at %dns and returned round %d, and the "+
						"write of round %d had returned at %dns, before that call; the read was "+
						"served a round its writer had already replaced",
					k, v.maxCall[i], round, round+1, writeReturn[next])
				res.detail = res.err.Error()
				return res
			}
		}
	}

	// The third question is the one the merged view exists for: no read was
	// called after another read had returned a later round and still came
	// back with an earlier one. The question above measures a reader against
	// a write that has returned, so it cannot see a write that reaches some
	// readers before others, and that is the shape a widening would take if
	// the new table were published through one directory slot before the
	// last covering store: every disagreement happens while the write is
	// still running. Walking down from the top round, later is the earliest
	// return of any round above the one being looked at. Strict again,
	// because a call in the instant another read returned overlaps it, which
	// means two readers that disagree within one tick of a coarse clock are
	// not seen: only a disagreement the clock can tell apart is.
	for k := range keys {
		later, laterRound := int64(math.MaxInt64), -1
		for round := slots - 1; round >= 0; round-- {
			i := k*slots + round
			if v.maxCall[i] >= 0 && v.maxCall[i] > later {
				res.err = fmt.Errorf(
					"lincheck: a read of hot-%d was called at %dns and returned round %d, and another "+
						"read had already returned round %d at %dns; two readers do not agree on the "+
						"moment round %d became visible",
					k, v.maxCall[i], round, laterRound, later, laterRound)
				res.detail = res.err.Error()
				return res
			}
			if v.minReturn[i] < later {
				later, laterRound = v.minReturn[i], round
			}
		}
	}

	res.detail = "no reader saw a value from the future or a value another reader had already " +
		"superseded, over " + strconv.Itoa(observed) + " observed key and round pairs, " +
		strconv.Itoa(publicationRounds) + " rounds of " + strconv.Itoa(keys) +
		" hot keys, with " + strconv.Itoa(grown) + " further keys written underneath the readers"
	return res
}

// keyspaceKind is what one recorded operation did to the whole keyspace.
type keyspaceKind uint8

const (
	// ksWrite stored a value. It names one key, or the whole keyspace when the
	// key is empty, which is how an indivisible batch is recorded.
	ksWrite keyspaceKind = iota
	// ksRemove removed a key, or the whole keyspace when the key is empty.
	ksRemove
	// ksRead read the keyspace. It names one key when the reader read one key
	// on its own, and none when the reader read every key at one instant, which
	// a snapshot and a consistent enumeration do and an ordinary batch read
	// does not. Recording a batch read as one instant would be assuming the
	// answer: GetMany reads the keys one at a time, so a reader straddling a
	// batch through it has seen nothing a store promised not to show.
	ksRead
)

// keyspaceInput is what one cross-key operation asked for.
type keyspaceInput struct {
	kind keyspaceKind
	// key is the one key a write touched, and empty when the write touched
	// every key indivisibly. The distinction is the whole claim the
	// [AtomicBatch] column is about, so it is in the input rather than in a
	// second operation kind.
	key   string
	value string
}

// keyspaceOutput is what a read saw: the whole keyspace encoded by
// [encodeKeyspace] when the input named no key, and one field otherwise. It is
// empty for a write, which returns nothing.
type keyspaceOutput struct {
	state string
}

// absentMark stands for a key the store did not hold.
//
// It is a byte no value in this package's histories contains, so an encoded
// state is unambiguous without escaping. Values here are all generated by the
// checks themselves, which is what makes that safe to rely on.
const absentMark = "\x01"

// keyspaceSeparator divides one key's field from the next in an encoded state.
const keyspaceSeparator = "\x00"

// encodeKeyspace renders a whole-keyspace reading as one comparable value.
//
// Porcupine compares and memoises model states, so the state has to be
// comparable and cheap to hash. A map is neither, and a struct of slices would
// need an Equal that walks them on every step of a search that takes millions
// of steps, so the state is one string in a fixed key order.
func encodeKeyspace(keys []string, value func(i int, key string) (string, bool)) string {
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteString(keyspaceSeparator)
		}
		switch v, ok := value(i, k); {
		case ok:
			b.WriteString(v)
		default:
			b.WriteString(absentMark)
		}
	}
	return b.String()
}

// emptyKeyspace is the state of a store holding none of the keys.
func emptyKeyspace(keys []string) string {
	return encodeKeyspace(keys, func(int, string) (string, bool) { return "", false })
}

// keyspaceModel is the model the cross-key columns are checked against.
//
// It is a map rather than a register, and it is deliberately not partitioned.
// The register in [register] splits a history into one problem per key, which
// is what makes a search of any length possible, and it can only do that
// because no single-key operation relates two keys. Every claim in this file
// relates them: an indivisible batch, a snapshot and a consistent enumeration
// are each an assertion about several keys at one instant, and partitioning the
// history by key would throw away the only thing being checked. That is why
// these columns run over a keyspace of a few keys and a history of a few dozen
// operations: an unpartitioned search cannot be given more.
func keyspaceModel(keys []string) porcupine.Model {
	index := make(map[string]int, len(keys))
	for i, k := range keys {
		index[k] = i
	}
	empty := emptyKeyspace(keys)

	apply := func(state string, in keyspaceInput) string {
		fields := strings.Split(state, keyspaceSeparator)
		next := absentMark
		if in.kind == ksWrite {
			next = in.value
		}
		switch in.key {
		case "":
			for i := range fields {
				fields[i] = next
			}
		default:
			if i, ok := index[in.key]; ok {
				fields[i] = next
			}
		}
		return strings.Join(fields, keyspaceSeparator)
	}

	return porcupine.Model{
		Init: func() any { return empty },
		Step: func(st, inp, out any) (bool, any) {
			s := st.(string)
			in := inp.(keyspaceInput)
			if in.kind == ksRead {
				if in.key == "" {
					return out.(keyspaceOutput).state == s, s
				}
				i, ok := index[in.key]
				if !ok {
					return true, s
				}
				return strings.Split(s, keyspaceSeparator)[i] == out.(keyspaceOutput).state, s
			}
			return true, apply(s, in)
		},
		Equal: func(a, b any) bool { return a.(string) == b.(string) },
		DescribeOperation: func(inp, out any) string {
			in := inp.(keyspaceInput)
			target := "every key"
			if in.key != "" {
				target = in.key
			}
			switch in.kind {
			case ksWrite:
				return "set " + target + " = " + strconv.Quote(in.value)
			case ksRemove:
				return "delete " + target
			default:
				if in.key == "" {
					return "read all = " + describeKeyspace(keys, out.(keyspaceOutput).state)
				}
				return "read " + in.key + " = " + describeField(out.(keyspaceOutput).state)
			}
		},
		DescribeState: func(st any) string { return describeKeyspace(keys, st.(string)) },
	}
}

// describeKeyspace renders an encoded state for a failure message.
func describeKeyspace(keys []string, state string) string {
	fields := strings.Split(state, keyspaceSeparator)
	parts := make([]string, 0, len(fields))
	for i, f := range fields {
		name := "?"
		if i < len(keys) {
			name = keys[i]
		}
		if f == absentMark {
			parts = append(parts, name+"=miss")
			continue
		}
		parts = append(parts, name+"="+strconv.Quote(f))
	}
	return "{" + strings.Join(parts, " ") + "}"
}

// keyspaceHistory records cross-key operations from several goroutines.
//
// It is not [kvtest.History], because that record has one key per operation and
// the operations here have all of them. It records the per-key expansion beside
// the cross-key form as it goes, so that a subject which does not promise the
// cross-key claim can still be held to the per-key one from the same run rather
// than from a second one that saw a different interleaving.
type keyspaceHistory struct {
	keys []string

	mu     sync.Mutex
	cross  []porcupine.Operation
	perKey *kvtest.History
}

// newKeyspaceHistory returns an empty record over these keys.
func newKeyspaceHistory(keys []string) *keyspaceHistory {
	return &keyspaceHistory{keys: slices.Clone(keys), perKey: &kvtest.History{}}
}

// record adds one operation in both forms.
//
// The per-key expansion gives every key the operation's own call and return,
// which is the honest translation: a batch that took effect at one instant
// between its call and its return took effect at that instant for each of its
// keys, and a checker that is only told about one key at a time can hold it to
// exactly that and no more.
func (h *keyspaceHistory) record(client int, in keyspaceInput, out keyspaceOutput, call, ret int64) {
	op := porcupine.Operation{
		ClientId: client,
		Input:    in,
		Output:   out,
		Call:     call,
		Return:   ret,
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	h.cross = append(h.cross, op)

	for i, k := range h.keys {
		if in.key != "" && in.key != k {
			continue
		}
		e := kvtest.Op{Client: client, Key: k, Call: call, Return: ret}
		switch in.kind {
		case ksWrite:
			e.Kind, e.Input = kvtest.OpSet, in.value
		case ksRemove:
			e.Kind = kvtest.OpDelete
		default:
			e.Kind = kvtest.OpGet
			e.Output, e.Found = readField(in, out.state, i)
		}
		h.perKey.Record(e)
	}
}

// ops returns the cross-key operations recorded so far.
func (h *keyspaceHistory) ops() []porcupine.Operation {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.cross)
}

// readField picks one key's value out of what a read returned.
//
// A read that named a key returned that field alone, and a read that named none
// returned the whole vector. Both arrive here as one string, because the model
// above compares them the same way and a second output type would have to be
// kept in step with this one.
func readField(in keyspaceInput, state string, i int) (string, bool) {
	field := state
	if in.key == "" {
		fields := strings.Split(state, keyspaceSeparator)
		if i >= len(fields) {
			return "", false
		}
		field = fields[i]
	}
	if field == absentMark {
		return "", false
	}
	return field, true
}

// describeField renders one field for a failure message.
func describeField(field string) string {
	if field == absentMark {
		return "miss"
	}
	return strconv.Quote(field)
}

// crossKeys returns the keyspace a cross-key column runs over.
//
// The names carry the column's own prefix so that a consistent enumeration can
// be restricted to them, and so that the growth a different column left in the
// store cannot wander into this one's readings.
func crossKeys(prefix string, n int) []string {
	out := make([]string, 0, max(n, 2))
	for i := range max(n, 2) {
		out = append(out, prefix+strconv.Itoa(i))
	}
	return out
}
