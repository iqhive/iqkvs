package iqkvs_test

import (
	"context"
	"errors"
	"iter"
	"runtime"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory"
)

func eventSeq(events ...iqkvs.Event) iter.Seq2[iqkvs.Event, error] {
	return func(yield func(iqkvs.Event, error) bool) {
		for _, e := range events {
			if !yield(e, nil) {
				return
			}
		}
	}
}

func TestWatchChanDeliversAndCloses(t *testing.T) {
	ch, wait := iqkvs.WatchChan(t.Context(),
		eventSeq(
			iqkvs.Event{Type: iqkvs.EventPut, Key: "a"},
			iqkvs.Event{Type: iqkvs.EventDelete, Key: "b"},
		), 4)

	var got []string
	for e := range ch {
		got = append(got, e.Type.String()+":"+e.Key)
	}
	if err := wait(); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0] != "put:a" || got[1] != "delete:b" {
		t.Errorf("got %v", got)
	}
}

func TestWatchChanStopsOnContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	// A sequence that never ends, so only cancellation can stop it.
	endless := func(yield func(iqkvs.Event, error) bool) {
		for {
			if !yield(iqkvs.Event{Type: iqkvs.EventPut, Key: "k"}, nil) {
				return
			}
		}
	}

	ch, wait := iqkvs.WatchChan(ctx, endless, 1)
	<-ch
	cancel()

	// Drain so the producing goroutine is not blocked on a full channel.
	for range ch {
		// Draining so the producing goroutine is never blocked on a full channel.
	}
	if err := wait(); !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want context.Canceled", err)
	}
}

func TestWatchChanSurfacesSequenceErrors(t *testing.T) {
	failing := func(yield func(iqkvs.Event, error) bool) {
		yield(iqkvs.Event{Type: iqkvs.EventPut, Key: "a"}, nil)
		yield(iqkvs.Event{}, iqkvs.ErrUnavailable)
	}

	ch, wait := iqkvs.WatchChan(t.Context(), failing, 4)
	for range ch {
		// Draining so the producing goroutine is never blocked on a full channel.
	}
	if err := wait(); !errors.Is(err, iqkvs.ErrUnavailable) {
		t.Errorf("err = %v", err)
	}
}

// Close must leave nothing running, or a program that opens and closes many
// subscriptions accumulates goroutines.
func TestWatchStreamCloseStopsItsGoroutine(t *testing.T) {
	endless := func(context.Context) iter.Seq2[iqkvs.Event, error] {
		return func(yield func(iqkvs.Event, error) bool) {
			for yield(iqkvs.Event{Type: iqkvs.EventPut, Key: "k"}, nil) {
			}
		}
	}

	before := runtime.NumGoroutine()
	stream := iqkvs.WatchStreamOf(t.Context(), endless, 1)
	<-stream.Events()

	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	if err := stream.Close(); err != nil {
		t.Fatal("Close is not idempotent:", err)
	}
	// Closing is not a failure, even though it cancels the context the
	// subscription was waiting on.
	if err := stream.Err(); err != nil {
		t.Errorf("Err after Close = %v, want nil", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > before && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if after := runtime.NumGoroutine(); after > before {
		t.Errorf("goroutines went from %d to %d after Close", before, after)
	}
}

func TestEventTypeNamesAreStable(t *testing.T) {
	for e, want := range map[iqkvs.EventType]string{
		iqkvs.EventPut:            "put",
		iqkvs.EventDelete:         "delete",
		iqkvs.EventExpire:         "expire",
		iqkvs.EventEvict:          "evict",
		iqkvs.EventLagged:         "lagged",
		iqkvs.EventReset:          "reset",
		iqkvs.EventResyncRequired: "resync-required",
	} {
		if got := e.String(); got != want {
			t.Errorf("event name changed: got %q, want %q", got, want)
		}
	}
}

// Expiry, eviction and deletion are three different things happening to a
// caller's data, and a subscriber that cannot tell them apart cannot react
// correctly to any of them.
func TestRemovalEventsAreDistinct(t *testing.T) {
	seen := map[iqkvs.EventType]bool{}
	for _, e := range []iqkvs.EventType{iqkvs.EventDelete, iqkvs.EventExpire, iqkvs.EventEvict} {
		if seen[e] {
			t.Errorf("%v duplicates another removal event", e)
		}
		seen[e] = true
	}
}

func TestDefaultWatchBufferIsBounded(t *testing.T) {
	if iqkvs.DefaultWatchBuffer <= 0 {
		t.Fatal("the default watch buffer is not positive")
	}
	// Requesting no buffer must not mean an unbounded one: that turns a slow
	// consumer into unbounded memory growth.
	ch, wait := iqkvs.WatchChan(t.Context(), eventSeq(), 0)
	for range ch {
		// Draining so the producing goroutine is never blocked on a full channel.
	}
	if err := wait(); err != nil {
		t.Fatal(err)
	}
	if cap(ch) != iqkvs.DefaultWatchBuffer {
		t.Errorf("buffer capacity %d, want the default %d", cap(ch), iqkvs.DefaultWatchBuffer)
	}
}

// idleWatch is a subscription with nothing to say, which only its context ends.
func idleWatch(ctx context.Context) iter.Seq2[iqkvs.Event, error] {
	return func(yield func(iqkvs.Event, error) bool) {
		<-ctx.Done()
		yield(iqkvs.Event{}, ctx.Err())
	}
}

// Nothing arrives on an idle subscription, so only the context its sequence
// waits on can end it.
func TestWatchStreamCloseEndsAnIdleSubscription(t *testing.T) {
	store := memory.NewBalanced(memory.Config{})
	t.Cleanup(func() { _ = store.Close() })
	watcher, ok := iqkvs.FeaturesOf(store).Watcher()
	if !ok {
		t.Fatal("the store has no watch, so this test would prove nothing")
	}
	stream := iqkvs.WatchStreamOf(t.Context(), func(ctx context.Context) iter.Seq2[iqkvs.Event, error] {
		return watcher.Watch(ctx, iqkvs.WatchOptions{})
	}, 1)

	closed := make(chan struct{})
	for range 2 {
		go func() {
			_ = stream.Close()
			closed <- struct{}{}
		}()
	}
	for range 2 {
		select {
		case <-closed:
		case <-time.After(10 * time.Second):
			t.Fatal("Close did not end an idle subscription")
		}
	}
	for range stream.Events() {
		// Draining, because an event already buffered is still delivered.
	}
	if err := stream.Err(); err != nil {
		t.Errorf("Err after Close = %v, want nil", err)
	}
}

// A caller ranging over Events reads Err when the range ends, without closing
// first. The repetition is for the race detector and for the moment between
// the channel closing and the error being visible.
func TestWatchStreamErrIsThereWhenEventsCloses(t *testing.T) {
	failing := func(context.Context) iter.Seq2[iqkvs.Event, error] {
		return func(yield func(iqkvs.Event, error) bool) {
			if yield(iqkvs.Event{Type: iqkvs.EventPut, Key: "a"}, nil) {
				yield(iqkvs.Event{}, iqkvs.ErrUnavailable)
			}
		}
	}
	for range 200 {
		stream := iqkvs.WatchStreamOf(t.Context(), failing, 1)
		for range stream.Events() {
			_ = stream.Err()
		}
		if err := stream.Err(); !errors.Is(err, iqkvs.ErrUnavailable) {
			t.Fatalf("Err once Events closed = %v, want ErrUnavailable", err)
		}
		if err := stream.Close(); err != nil {
			t.Fatal(err)
		}
		if err := stream.Err(); !errors.Is(err, iqkvs.ErrUnavailable) {
			t.Fatalf("Err after Close = %v; closing hid why the subscription ended", err)
		}
	}
}

func TestWatchStreamErrMayBeReadDuringClose(t *testing.T) {
	stream := iqkvs.WatchStreamOf(t.Context(), idleWatch, 1)
	read := make(chan error)
	go func() {
		for range stream.Events() {
			// Waiting for the channel to close.
		}
		read <- stream.Err()
	}()
	if err := stream.Err(); err != nil {
		t.Errorf("Err while running = %v", err)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-read; err != nil {
		t.Errorf("Err after Close = %v, want nil", err)
	}
}

// The caller's own cancellation is why the subscription ended, and a Close
// afterwards, which every caller defers, does not change that.
func TestWatchStreamReportsTheCallersCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	stream := iqkvs.WatchStreamOf(ctx, idleWatch, 1)
	cancel()
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	if err := stream.Err(); !errors.Is(err, context.Canceled) {
		t.Errorf("Err = %v, want context.Canceled", err)
	}
}
