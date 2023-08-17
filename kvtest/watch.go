package kvtest

import (
	"context"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sliceutil"
)

// modelWatcher is one subscription.
//
// Each has its own bounded ring. When it overflows, the oldest events go and
// the subscriber is told how many were lost. The writer is never blocked: that
// is the property this design exists to have, because the alternative makes
// subscribing to changes a way to stall the write path.
type modelWatcher struct {
	opts    iqkvs.WatchOptions
	events  []iqkvs.Event
	dropped uint64
	notify  chan struct{}
	done    chan struct{}
	closed  bool
}

func newModelWatcher(o iqkvs.WatchOptions) *modelWatcher {
	if o.Buffer <= 0 {
		o.Buffer = iqkvs.DefaultWatchBuffer
	}
	capacity := o.Buffer
	if capacity > 64 {
		capacity = 64
	}
	return &modelWatcher{
		opts:   o,
		events: make([]iqkvs.Event, 0, capacity),
		notify: make(chan struct{}, 1),
		done:   make(chan struct{}),
	}
}

// matches reports whether an event is one this subscription asked for.
//
// Events that describe the subscription rather than a key always match: a
// subscriber filtering on a prefix still needs to be told that it fell behind
// or that the store was replaced.
func (w *modelWatcher) matches(e iqkvs.Event) bool {
	switch e.Type {
	case iqkvs.EventLagged, iqkvs.EventReset, iqkvs.EventResyncRequired:
		return true
	case iqkvs.EventPut, iqkvs.EventDelete, iqkvs.EventExpire, iqkvs.EventEvict:
	}
	if w.opts.Prefix != "" && !hasPrefix(e.Key, w.opts.Prefix) {
		return false
	}
	if len(w.opts.Keys) > 0 && !sliceutil.Contains(w.opts.Keys, e.Key) {
		return false
	}
	return true
}

// offer queues an event, dropping the oldest if the ring is full. The model
// holds its lock; this must not block.
func (w *modelWatcher) offer(e iqkvs.Event) {
	if w.closed || !w.matches(e) {
		return
	}
	if !w.opts.WithValues {
		e.Value = nil
	}
	if !w.opts.PrevValue {
		e.Prev = nil
	}

	if len(w.events) >= w.opts.Buffer {
		// Drop the oldest and record the loss. The subscriber learns about it
		// from the lagged event emitted before the next real one, so a gap in
		// its view is never silent.
		w.events = w.events[1:]
		w.dropped++
	}
	w.events = append(w.events, e)

	select {
	case w.notify <- struct{}{}:
	default:
	}
}

func (w *modelWatcher) close() {
	if !w.closed {
		w.closed = true
		close(w.done)
	}
}

// publish delivers an event to every subscription. The caller holds the lock.
func (m *Model) publish(e iqkvs.Event) {
	for _, w := range m.watchers {
		w.offer(e)
		m.stats.EventsDelivered++
	}
}

// Watch yields events matching o until ctx is cancelled.
func (m *Model) Watch(ctx context.Context, o iqkvs.WatchOptions) iqkvs.PairVisitor[iqkvs.Event, error] {
	if err := m.check(ctx, iqkvs.OpWatch); err != nil {
		return func(yield func(iqkvs.Event, error) bool) { yield(iqkvs.Event{}, err) }
	}

	w := newModelWatcher(o)
	m.mu.Lock()
	id := m.nextSub
	m.nextSub++
	m.watchers[id] = w
	m.mu.Unlock()

	return func(yield func(iqkvs.Event, error) bool) {
		defer func() {
			m.mu.Lock()
			delete(m.watchers, id)
			w.close()
			m.mu.Unlock()
		}()

		for {
			events, dropped := m.drain(w)

			if dropped > 0 {
				if !yield(iqkvs.Event{Type: iqkvs.EventLagged, Dropped: dropped}, nil) {
					return
				}
			}
			for _, e := range events {
				if !yield(e, nil) {
					return
				}
			}

			if len(events) > 0 {
				continue
			}
			select {
			case <-w.notify:
			case <-ctx.Done():
				return
			case <-w.done:
				return
			}
		}
	}
}

// drain removes the queued events and the pending drop count together, so that
// a subscriber is told about a loss before the events that followed it.
func (m *Model) drain(w *modelWatcher) ([]iqkvs.Event, uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	events := w.events
	dropped := w.dropped
	w.events = make([]iqkvs.Event, 0, cap(w.events))
	w.dropped = 0
	m.stats.EventsDropped += dropped
	return events, dropped
}
