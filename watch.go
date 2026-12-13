package iqkvs

import (
	"context"
	"errors"
	"iter"
	"time"
)

// EventType says what happened to a key.
type EventType uint8

// The event types.
const (
	// EventPut means the key was created or its value replaced.
	EventPut EventType = iota
	// EventDelete means the key was removed by request.
	EventDelete
	// EventExpire means the key was removed because its expiry passed.
	EventExpire
	// EventEvict means the key was removed to stay within a capacity limit.
	//
	// It is distinct from expiry and deletion because it means something
	// different to a caller: the key was not supposed to go away, and it did.
	EventEvict
	// EventLagged means the subscriber fell behind and events were dropped.
	// [Event.Dropped] says how many.
	//
	// The alternative to dropping is blocking the writer, which turns an
	// observability feature into an outage. Reporting the loss is what lets a
	// caller decide what to do about it instead of silently missing changes.
	EventLagged
	// EventReset means the store's contents were replaced wholesale, by a clear
	// or by loading an image. No sequence of individual events describes what
	// happened, so a subscriber that is tracking state must rebuild it.
	EventReset
	// EventResyncRequired means the subscription cannot continue from where it
	// was, because the backend discarded the history in between. A subscriber
	// must resynchronise rather than assume it saw everything.
	EventResyncRequired
)

// String returns the event type's name.
func (e EventType) String() string {
	switch e {
	case EventPut:
		return "put"
	case EventDelete:
		return "delete"
	case EventExpire:
		return "expire"
	case EventEvict:
		return "evict"
	case EventLagged:
		return "lagged"
	case EventReset:
		return "reset"
	case EventResyncRequired:
		return "resync-required"
	default:
		return "event(" + itoa(uint64(e)) + ")"
	}
}

// Event describes one change.
//
// It is [TypedEvent] over bytes, so that a typed store of bytes, whose Watch
// yields typed events, is a [Watcher] rather than a lookalike of one.
type Event = TypedEvent[[]byte]

// TypedEvent describes one change, for values of type T.
//
// Over bytes it is [Event], what every store's Watch yields; a [TypedStore]
// yields it over its own value type, with Value and Prev decoded.
type TypedEvent[T any] struct {
	// Type says what happened.
	Type EventType
	// Key is the affected key. It is empty for events that describe the
	// subscription rather than a key, such as lagging and reset.
	Key string
	// Value is the new value, when the subscription requested values and the
	// event has one. It belongs to the caller. It is the zero value, which for
	// [Event] is nil, for removals.
	//
	// For an [Event], which carries bytes, presence is what nil decides: a
	// value that is there is non-nil even when it holds no bytes, and nil means
	// there is none. A store whose wire format cannot tell an empty value from
	// an absent one, which protocol buffers cannot, restores the distinction
	// before it publishes the event. Without that, a typed store reading events
	// decodes the empty case as a valid zero value while every other read of
	// the same key reports it as corrupt.
	Value T
	// Prev is the previous value, when requested and available, and the zero
	// value otherwise.
	Prev T
	// Version identifies the state the key reached, on stores with versions.
	Version Version
	// Time is when the change happened, as the store observed it.
	Time time.Time
	// Dropped is the number of events lost, on an [EventLagged] event.
	Dropped uint64
	// Compacted reports that history was discarded by the backend, on an
	// [EventResyncRequired] event.
	Compacted bool
}

// WatchChan adapts a watch sequence to a channel, for callers who want to
// select over it.
//
// It starts one goroutine, which runs until ctx is cancelled or the sequence
// ends. The channel is closed when it stops. An error ending the subscription
// is delivered through the returned function, which blocks until the goroutine
// has finished.
func WatchChan(ctx context.Context, seq iter.Seq2[Event, error], buffer int) (<-chan Event, func() error) {
	ch := newWatchChannel(buffer)
	done := make(chan struct{})
	var err error

	go func() {
		defer close(done)
		defer close(ch)
		err = sendEvents(ctx, seq, ch)
	}()

	return ch, func() error {
		<-done
		return err
	}
}

func newWatchChannel(buffer int) chan Event {
	if buffer <= 0 {
		buffer = DefaultWatchBuffer
	}
	// The one channel in the library with a buffer above one, kept by the
	// maintainer's decision: its size is the caller's, who has the load the
	// house rule asks a larger buffer to be justified by.
	return make(chan Event, buffer)
}

func sendEvents(ctx context.Context, seq iter.Seq2[Event, error], ch chan<- Event) error {
	for event, err := range seq {
		if err != nil {
			return err
		}
		select {
		case ch <- event:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// errWatchStreamClosed is the cancellation cause that tells a Close from a
// caller cancelling their own context, which is a reason Err has to report.
var errWatchStreamClosed = errors.New("iqkvs: watch stream closed")

// WatchStreamOf adapts a watch to a [WatchStream].
//
// It takes the function that starts the watch, and not a sequence, because
// Close can end an idle subscription only by cancelling the context the
// sequence waits on. watch must use the context it is given:
//
//	stream := iqkvs.WatchStreamOf(ctx, func(ctx context.Context) iter.Seq2[iqkvs.Event, error] {
//		return watcher.Watch(ctx, o)
//	}, 0)
//
// Like [WatchChan] it starts one goroutine; Close ends it and waits for it to
// finish, so that a caller can be sure nothing is still running when Close
// returns.
func WatchStreamOf(ctx context.Context, watch func(context.Context) iter.Seq2[Event, error], buffer int) WatchStream {
	ctx, cancel := context.WithCancelCause(ctx)
	seq := watch(ctx)
	w := &watchStream{ch: newWatchChannel(buffer), done: make(chan struct{}), cancel: cancel}

	go func() {
		// done closes before ch, so that a caller who has seen Events close
		// finds the error already there.
		defer close(w.ch)
		defer close(w.done)
		defer cancel(nil)
		err := sendEvents(ctx, seq, w.ch)
		if errors.Is(err, context.Canceled) && errors.Is(context.Cause(ctx), errWatchStreamClosed) {
			// Closing is not a failure, even though it cancels the context that
			// the subscription was waiting on.
			return
		}
		w.err = err
	}()
	return w
}

type watchStream struct {
	ch     chan Event
	cancel context.CancelCauseFunc
	// done guards err: it is written before done closes and read only after.
	done chan struct{}
	err  error
}

// Events returns the channel of events.
func (w *watchStream) Events() <-chan Event { return w.ch }

// Err returns the error that ended the subscription, and nil while it is still
// running.
func (w *watchStream) Err() error {
	select {
	case <-w.done:
		return w.err
	default:
		return nil
	}
}

// Close ends the subscription and waits for its goroutine to finish.
func (w *watchStream) Close() error {
	w.cancel(errWatchStreamClosed)
	<-w.done
	return nil
}
