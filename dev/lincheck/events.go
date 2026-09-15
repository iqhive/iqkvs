package lincheck

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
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
