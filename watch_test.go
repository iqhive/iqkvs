package iqkvs_test

import (
	"context"
	"errors"
	"iter"
	"runtime"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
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
	ch, wait := iqkvs.WatchChan(testutil.CleanupContext(t), eventSeq(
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

	ch, wait := iqkvs.WatchChan(testutil.CleanupContext(t), failing, 4)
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
	endless := func(yield func(iqkvs.Event, error) bool) {
		for {
			if !yield(iqkvs.Event{Type: iqkvs.EventPut, Key: "k"}, nil) {
				return
			}
		}
	}

	before := runtime.NumGoroutine()
	stream := iqkvs.WatchStreamOf(testutil.CleanupContext(t), endless, 1)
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
	ch, wait := iqkvs.WatchChan(testutil.CleanupContext(t), eventSeq(), 0)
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
