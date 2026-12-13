package memory

import (
	"iter"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/clock"
)

// watching subscribes once per entry of opts and returns a function that reads
// the next event of the wanted type from every subscription.
func watching(t *testing.T, s *store, opts ...iqkvs.WatchOptions) func(iqkvs.EventType) []iqkvs.Event {
	t.Helper()
	pulls := make([]func() (iqkvs.Event, error, bool), len(opts))
	for i, o := range opts {
		next, stop := iter.Pull2(s.Watch(t.Context(), o))
		t.Cleanup(stop)
		pulls[i] = next
	}
	return func(want iqkvs.EventType) []iqkvs.Event {
		t.Helper()
		events := make([]iqkvs.Event, len(pulls))
		for i, next := range pulls {
			for {
				e, err, ok := next()
				if err != nil || !ok {
					t.Fatalf("subscriber %d ended before a %v: %v", i, want, err)
				}
				if e.Type == want {
					events[i] = e
					break
				}
			}
		}
		return events
	}
}

// checkOwned has every subscriber write over its whole event and checks that
// each still held what was published when its own turn came.
func checkOwned(t *testing.T, events []iqkvs.Event, opts []iqkvs.WatchOptions, value, prev string) {
	t.Helper()
	tokens := make([]string, len(events))
	for i, e := range events {
		tokens[i] = string(e.Version.Token)
	}
	for i, e := range events {
		wantValue, wantPrev := "", ""
		if opts[i].WithValues {
			wantValue = value
		}
		if opts[i].PrevValue {
			wantPrev = prev
		}
		if string(e.Value) != wantValue || string(e.Prev) != wantPrev {
			t.Errorf("subscriber %d holds value %q and previous %q after another wrote to its own event, want %q and %q",
				i, e.Value, e.Prev, wantValue, wantPrev)
		}
		if string(e.Version.Token) != tokens[i] {
			t.Errorf("subscriber %d's version changed when another wrote to its own", i)
		}
		for _, b := range [][]byte{e.Value, e.Prev, e.Version.Token} {
			for j := range b {
				b[j] = '#'
			}
		}
	}
}

// An event belongs to the subscriber that received it, so one that decodes or
// appends in place must not be changing what another is reading.
func TestSubscribersDoNotShareAnEventsBuffers(t *testing.T) {
	opts := []iqkvs.WatchOptions{
		{WithValues: true, PrevValue: true},
		{WithValues: true},
		{},
		{PrevValue: true},
		{Prefix: "elsewhere", WithValues: true, PrevValue: true},
		{WithValues: true, PrevValue: true},
	}
	// The one that matches nothing still has to read something, so it is left
	// out of the reads and kept in the set being delivered to.
	reading := append(append([]iqkvs.WatchOptions{}, opts[:4]...), opts[5])

	subscribe := func(t *testing.T, s *store) func(iqkvs.EventType) []iqkvs.Event {
		_, stop := iter.Pull2(s.Watch(t.Context(), opts[4]))
		t.Cleanup(stop)
		return watching(t, s, reading...)
	}

	t.Run("put and delete", func(t *testing.T) {
		s := storeOf(t, NewBalanced(Config{}))
		if err := s.SetString(t.Context(), "k", "before"); err != nil {
			t.Fatal(err)
		}
		next := subscribe(t, s)
		if err := s.SetString(t.Context(), "k", "after"); err != nil {
			t.Fatal(err)
		}
		checkOwned(t, next(iqkvs.EventPut), reading, "after", "before")
		if err := s.Delete(t.Context(), "k"); err != nil {
			t.Fatal(err)
		}
		checkOwned(t, next(iqkvs.EventDelete), reading, "", "after")
	})

	t.Run("expiry", func(t *testing.T) {
		fake := clock.NewFake(time.Unix(1_000_000_000, 0))
		s := storeOf(t, NewBalanced(Config{
			Clock:      fake,
			Expiration: ExpirationConfig{ClockResolution: -1, SweepInterval: time.Hour},
		}))
		if err := s.SetTTL(t.Context(), "k", []byte("before"), time.Second); err != nil {
			t.Fatal(err)
		}
		next := subscribe(t, s)
		fake.Advance(2 * time.Second)
		s.Sweep()
		checkOwned(t, next(iqkvs.EventExpire), reading, "", "before")
	})

	t.Run("eviction", func(t *testing.T) {
		c := NewBalancedCache(Config{MaxEntries: 1, Shards: 1, Eviction: "fifo"})
		t.Cleanup(func() { _ = c.Close() })
		if err := c.SetString(t.Context(), "k", "before"); err != nil {
			t.Fatal(err)
		}
		next := subscribe(t, c.store)
		for _, k := range []string{"a", "b", "c", "d"} {
			if err := c.SetString(t.Context(), k, "before"); err != nil {
				t.Fatal(err)
			}
		}
		checkOwned(t, next(iqkvs.EventEvict), reading, "", "before")
	})

	t.Run("reset", func(t *testing.T) {
		s := storeOf(t, NewBalanced(Config{}))
		next := subscribe(t, s)
		if err := s.Clear(t.Context()); err != nil {
			t.Fatal(err)
		}
		checkOwned(t, next(iqkvs.EventReset), reading, "", "")
	})
}

// Delivering inside the shard lock is paid for by every writer, so it copies
// only to keep two subscribers apart, and only what each asked for.
func TestAllocDeliveringAnEventCopiesOnlyForAnotherSubscriber(t *testing.T) {
	const token = 1
	for name, tc := range map[string]struct {
		opts []iqkvs.WatchOptions
		want float64
	}{
		"one subscriber wanting everything": {
			opts: []iqkvs.WatchOptions{{WithValues: true, PrevValue: true}},
		},
		"one wanting everything beside one the key does not match": {
			opts: []iqkvs.WatchOptions{{WithValues: true, PrevValue: true}, {Prefix: "elsewhere", WithValues: true}},
		},
		"two wanting no values": {
			opts: []iqkvs.WatchOptions{{}, {}},
			want: token,
		},
		"two wanting everything": {
			opts: []iqkvs.WatchOptions{{WithValues: true, PrevValue: true}, {WithValues: true, PrevValue: true}},
			want: token + 2,
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newWatchHub(minRingSize)
			for _, o := range tc.opts {
				_ = h.watch(t.Context(), o, nil)
			}
			e := iqkvs.Event{
				Type: iqkvs.EventPut, Key: "k", Value: []byte("value"), Prev: []byte("previous"),
				Version: iqkvs.Version{Driver: "memory", Token: make([]byte, 16)},
			}
			snap := h.changeSnapshot()
			// The queues grow on the way to their depth, which is not the
			// delivery's cost.
			for range 2 * minRingSize {
				h.publishTo(snap, e)
			}
			if got := testing.AllocsPerRun(100, func() { h.publishTo(snap, e) }); got != tc.want {
				t.Errorf("delivering one event allocated %v times, want %v", got, tc.want)
			}
		})
	}
}
