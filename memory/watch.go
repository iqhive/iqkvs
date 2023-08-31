package memory

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/iqhive/iqkvs"
)

// watchHub delivers change notifications.
//
// The property it exists to guarantee is that a subscriber cannot slow a
// writer down. Each subscriber has a bounded ring; when it overflows the oldest
// events go and the subscriber is told how many it lost. Blocking the writer
// instead, which is the only other option, turns subscribing to changes into a
// way of stalling the write path, and the first anyone knows about it is a
// latency graph nobody can explain.
type watchHub struct {
	// active is checked on every write, so it is an atomic rather than a lock:
	// a store with no subscribers pays one relaxed load per write, and that is
	// the common case by a wide margin.
	active atomic.Bool

	mu      sync.Mutex
	next    int
	subs    map[int]*subscriber
	buffer  int
	stopped bool

	delivered atomic.Uint64
	dropped   atomic.Uint64
}

type subscriber struct {
	opts iqkvs.WatchOptions

	mu      sync.Mutex
	events  []iqkvs.Event
	lost    uint64
	notify  chan struct{}
	closed  bool
	closeCh chan struct{}
}

func newWatchHub(buffer int) *watchHub {
	if buffer <= 0 {
		buffer = iqkvs.DefaultWatchBuffer
	}
	return &watchHub{subs: map[int]*subscriber{}, buffer: buffer}
}

// hasSubscribers reports whether anything is listening. Writes check this
// before doing any work to build an event.
func (h *watchHub) hasSubscribers() bool { return h.active.Load() }

// publish delivers an event to every matching subscriber. It never blocks.
func (h *watchHub) publish(e iqkvs.Event) {
	if !h.active.Load() {
		return
	}
	h.mu.Lock()
	subs := make([]*subscriber, 0, len(h.subs))
	for _, s := range h.subs {
		subs = append(subs, s)
	}
	h.mu.Unlock()

	for _, s := range subs {
		if s.offer(e, h.buffer) {
			h.delivered.Add(1)
		} else {
			h.dropped.Add(1)
		}
	}
}

// offer queues an event, dropping the oldest when full. It reports whether the
// event was queued without loss.
func (s *subscriber) offer(e iqkvs.Event, buffer int) bool {
	if !s.matches(e) {
		return true
	}
	if !s.opts.WithValues {
		e.Value = nil
	}
	if !s.opts.PrevValue {
		e.Prev = nil
	}

	s.mu.Lock()
	kept := true
	if len(s.events) >= buffer {
		s.events = s.events[1:]
		s.lost++
		kept = false
	}
	s.events = append(s.events, e)
	s.mu.Unlock()

	select {
	case s.notify <- struct{}{}:
	default:
	}
	return kept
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
func (h *watchHub) watch(ctx context.Context, o iqkvs.WatchOptions) iqkvs.PairVisitor[iqkvs.Event, error] {
	buffer := o.Buffer
	if buffer <= 0 {
		buffer = h.buffer
	}

	s := &subscriber{
		opts:    o,
		events:  make([]iqkvs.Event, 0, min(buffer, 64)),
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
	h.active.Store(true)
	h.mu.Unlock()

	return func(yield func(iqkvs.Event, error) bool) {
		defer h.unsubscribe(id, s)

		for {
			events, lost := s.drain()

			if lost > 0 {
				// The loss is reported before the events that followed it, so
				// a subscriber tracking state knows its view has a gap before
				// it acts on what came after.
				if !yield(iqkvs.Event{Type: iqkvs.EventLagged, Dropped: lost}, nil) {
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
			case <-s.notify:
			case <-ctx.Done():
				return
			case <-s.closeCh:
				return
			}
		}
	}
}

func (s *subscriber) drain() ([]iqkvs.Event, uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	events, lost := s.events, s.lost
	s.events = make([]iqkvs.Event, 0, cap(s.events))
	s.lost = 0
	return events, lost
}

func (h *watchHub) unsubscribe(id int, s *subscriber) {
	h.mu.Lock()
	delete(h.subs, id)
	h.active.Store(len(h.subs) > 0)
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
	h.active.Store(false)
	h.mu.Unlock()

	for _, s := range subs {
		s := s
		{
			s.mu.Lock()
			if !s.closed {
				s.closed = true
				close(s.closeCh)
			}
			s.mu.Unlock()
		}
	}
}

// counts returns the delivery statistics.
func (h *watchHub) counts() (subscribers int64, delivered, dropped uint64) {
	h.mu.Lock()
	subscribers = int64(len(h.subs))
	h.mu.Unlock()
	return subscribers, h.delivered.Load(), h.dropped.Load()
}
