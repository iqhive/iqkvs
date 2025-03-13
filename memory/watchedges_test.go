package memory_test

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/memory"
)

// A subscription that names its keys is told about those keys and no others.
func TestAWatchOfNamedKeysSeesOnlyThoseKeys(t *testing.T) {
	s := memory.NewBalanced(memory.Config{})
	t.Cleanup(func() { _ = s.Close() })

	ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
	seq := s.Watch(ctx, iqkvs.WatchOptions{Keys: []string{"wanted"}})
	for _, k := range []string{"unwanted", "wanted", "also unwanted"} {
		if err := s.StoreString(k, "v"); err != nil {
			t.Fatal(err)
		}
	}
	cancel()

	var events, others int
	for e, err := range seq {
		if err != nil {
			t.Fatal(err)
		}
		events++
		if e.Key != "wanted" {
			others++
		}
	}
	if events != 1 || others != 0 {
		t.Errorf("a watch of one key received %d events, %d of them for keys it did not name", events, others)
	}
}

// A subscriber that stops at the notice of what it lost stops there: the
// notice is handed over like any other event, and the loop ends when the
// caller's does.
func TestAWatcherCanStopAtTheNoticeOfWhatItLost(t *testing.T) {
	s := memory.NewBalanced(memory.Config{})
	t.Cleanup(func() { _ = s.Close() })

	const buffer = 4
	seq := s.Watch(testutil.CleanupContext(t), iqkvs.WatchOptions{Buffer: buffer})
	for i := range 4 * buffer {
		if err := s.StoreString("k", strconv.Itoa(i)); err != nil {
			t.Fatal(err)
		}
	}

	var first iqkvs.Event
	seen := 0
	for e, err := range seq {
		if err != nil {
			t.Fatal(err)
		}
		seen++
		first = e
		break
	}
	if seen != 1 {
		t.Fatalf("the loop saw %d events and stopped at the first", seen)
	}
	if first.Type != iqkvs.EventLagged || first.Dropped == 0 {
		t.Errorf("a subscriber that fell behind was first told %v with %d dropped, want the lag notice",
			first.Type, first.Dropped)
	}
}

// Closing the store ends a subscription that is waiting for its next event.
func TestClosingTheStoreEndsAWaitingWatch(t *testing.T) {
	s := memory.NewBalanced(memory.Config{})
	seq := s.Watch(testutil.CleanupContext(t), iqkvs.WatchOptions{})

	ended := make(chan int, 1)
	go func() {
		n := 0
		for range seq {
			n++
		}
		ended <- n
	}()
	// Close whether or not the goroutine has reached its wait: a watch that
	// has not started yet finds the subscription closed, and one that has is
	// woken by the close. Both have to end.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case n := <-ended:
		if n != 0 {
			t.Errorf("a watch of a store nobody wrote to received %d events", n)
		}
	case <-time.After(time.Minute):
		t.Fatal("a watch was still waiting a minute after its store was closed")
	}
}
