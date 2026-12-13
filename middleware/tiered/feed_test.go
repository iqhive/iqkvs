package tiered_test

import (
	"context"
	"errors"
	"iter"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/tiered"
)

// droppingFeed yields what the test sends it until the test drops it, and then
// ends with the error it is dropped with, or without one for nil, as a watch
// whose connection went does.
func droppingFeed(events <-chan iqkvs.Event, drop <-chan error) tiered.Feed {
	return func(ctx context.Context) iter.Seq2[iqkvs.Event, error] {
		return func(yield func(iqkvs.Event, error) bool) {
			for {
				select {
				case e := <-events:
					if !yield(e, nil) {
						return
					}
				case err := <-drop:
					if err != nil {
						yield(iqkvs.Event{}, err)
					}
					return
				case <-ctx.Done():
					return
				}
			}
		}
	}
}

// TestAFeedThatEndsIsSubscribedToAgain is a feed that drops once. Nothing
// subscribed again, so L1 went on being filled and nothing ever invalidated it.
func TestAFeedThatEndsIsSubscribedToAgain(t *testing.T) {
	for name, dropped := range map[string]error{"with an error": errors.New("stream reset"), "without one": nil} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			l2 := kvtest.NewFake(keeping)
			events, drop := make(chan iqkvs.Event), make(chan error)
			store := tiered.Wrap(kvtest.NewFake(keeping), l2, tiered.WithInvalidationFeed(droppingFeed(events, drop)))
			defer closeStore(t, store)

			if err := store.Set(ctx, "k", []byte("old")); err != nil {
				t.Fatal(err)
			}
			drop <- dropped
			// Changed while nothing is subscribed: no event will name it.
			if err := l2.Set(ctx, "k", []byte("missed")); err != nil {
				t.Fatal(err)
			}

			// Taken only by a second subscription, which starts after L1 has
			// been emptied of what the first one's end left there.
			select {
			case events <- iqkvs.Event{Type: iqkvs.EventPut, Key: "another"}:
			case <-time.After(5 * time.Second):
				t.Fatal("nothing subscribed to the feed again within five seconds")
			}
			wantValue(t, "a change made while the feed was down", store, "k", "missed")

			before := store.Invalidations()
			if err := l2.Set(ctx, "k", []byte("new")); err != nil {
				t.Fatal(err)
			}
			events <- iqkvs.Event{Type: iqkvs.EventPut, Key: "k"}
			awaitInvalidation(t, store, before)
			wantValue(t, "a change the second subscription reported", store, "k", "new")
		})
	}
}

// TestCloseInterruptsTheWaitForAFeed is a feed that never works, whose waits
// have grown past what a Close should take.
func TestCloseInterruptsTheWaitForAFeed(t *testing.T) {
	calls := make(chan struct{}, 64)
	store := tiered.Wrap(kvtest.NewFake(keeping), kvtest.NewFake(keeping), tiered.WithInvalidationFeed(
		func(context.Context) iter.Seq2[iqkvs.Event, error] {
			calls <- struct{}{}
			return func(yield func(iqkvs.Event, error) bool) { yield(iqkvs.Event{}, iqkvs.ErrUnavailable) }
		}))
	// Five calls are followed by a wait of 800ms at least.
	for range 5 {
		<-calls
	}
	time.Sleep(50 * time.Millisecond)
	began := time.Now()
	closeStore(t, store)
	if took := time.Since(began); took > 500*time.Millisecond {
		t.Errorf("Close waited %v for a feed nobody was following", took)
	}
	if n := len(calls); n != 0 {
		t.Errorf("the feed was called %d more times without waiting", n)
	}
}
