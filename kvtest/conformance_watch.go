package kvtest

import (
	"context"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sequtil"
	"github.com/iqhive/iqkvs/internal/testutil"
)

func (s *suite) testWatch(t *testing.T) {
	t.Run("DeliversChanges", func(t *testing.T) {
		st := s.store(t)
		w, _ := iqkvs.FeaturesOf(st).Watcher()

		ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
		defer cancel()

		events := make(chan iqkvs.Event, 16)
		errs := make(chan error, 1)
		go func() {
			defer close(events)

			advance, finish := sequtil.Pull2(w.Watch(ctx, iqkvs.WatchOptions{WithValues: true}))
			defer finish()
			for {
				e, err, available := advance()
				if !available {
					break
				}

				if err != nil {
					errs <- err
					return
				}
				select {
				case events <- e:
				case <-ctx.Done():
					return
				}

			}
			finish(

			// Give the subscription a moment to establish. A store whose watch is
			// best-effort may legitimately miss a change made this quickly, which
			// is why the assertions below are conditional on the declared tier.
			)

		}()

		time.Sleep(20 * time.Millisecond)

		if err := st.Set(ctx, "k", []byte("v")); err != nil {
			t.Fatal(err)
		}

		if !s.contract.WatchComplete {
			t.Skip("this store's watches are best-effort, so no particular event is guaranteed")
		}

		select {
		case e := <-events:
			if e.Type != iqkvs.EventPut {
				t.Errorf("the first event was %v, want a put", e.Type)
			}
			if e.Key != "k" {
				t.Errorf("the event was for %q", e.Key)
			}
			if s.contract.WatchValues && string(e.Value) != "v" {
				t.Errorf("the event carried %q", e.Value)
			}
		case err := <-errs:
			t.Fatalf("the subscription failed: %v", err)
		case <-time.After(2 * time.Second):
			t.Fatal("no event arrived within two seconds")
		}
	})

	t.Run("DeliversDeletions", func(t *testing.T) {
		if !s.contract.WatchComplete {
			t.Skip("this store's watches are best-effort")
		}
		st := s.store(t)
		w, _ := iqkvs.FeaturesOf(st).Watcher()

		ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
		defer cancel()

		if err := st.Set(ctx, "k", []byte("v")); err != nil {
			t.Fatal(err)
		}

		events := make(chan iqkvs.Event, 16)
		go func() {
			defer close(events)

			advance2, finish2 := sequtil.Pull2(w.Watch(ctx, iqkvs.WatchOptions{}))
			defer finish2()
			for {
				e, err, available2 := advance2()
				if !available2 {
					break
				}

				if err != nil {
					return
				}
				select {
				case events <- e:
				case <-ctx.Done():
					return
				}

			}
			finish2()

		}()
		time.Sleep(20 * time.Millisecond)

		if err := st.Delete(ctx, "k"); err != nil {
			t.Fatal(err)
		}

		deadline := time.After(2 * time.Second)
		for {
			select {
			case e, ok := <-events:
				if !ok {
					t.Fatal("the subscription ended before a deletion arrived")
				}
				if e.Type == iqkvs.EventDelete && e.Key == "k" {
					return
				}
			case <-deadline:
				t.Fatal("no deletion event arrived within two seconds")
			}
		}
	})

	t.Run("PrefixFilter", func(t *testing.T) {
		if !s.contract.WatchComplete {
			t.Skip("this store's watches are best-effort")
		}
		st := s.store(t)
		w, _ := iqkvs.FeaturesOf(st).Watcher()

		ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
		defer cancel()

		events := make(chan iqkvs.Event, 16)
		go func() {
			defer close(events)

			advance3, finish3 := sequtil.Pull2(w.Watch(ctx, iqkvs.WatchOptions{Prefix: "wanted:"}))
			defer finish3()
			for {
				e, err, available3 := advance3()
				if !available3 {
					break
				}

				if err != nil {
					return
				}
				select {
				case events <- e:
				case <-ctx.Done():
					return
				}

			}
			finish3()

		}()
		time.Sleep(20 * time.Millisecond)

		if err := st.Set(ctx, "ignored:1", []byte("v")); err != nil {
			t.Fatal(err)
		}
		if err := st.Set(ctx, "wanted:1", []byte("v")); err != nil {
			t.Fatal(err)
		}

		select {
		case e := <-events:
			if e.Key != "wanted:1" {
				t.Errorf("the filter let through %q", e.Key)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("no event arrived within two seconds")
		}
	})

	// The property that matters most: a subscriber that stops reading must not
	// be able to stall a writer. The alternative turns an observability feature
	// into an outage on the write path.
	t.Run("SlowSubscriberNeverBlocksAWriter", func(t *testing.T) {
		st := s.store(t)
		w, _ := iqkvs.FeaturesOf(st).Watcher()

		ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
		defer cancel()

		started := make(chan struct{})
		go func() {
			first := true

			advance4, finish4 := sequtil.Pull2(w.Watch(ctx, iqkvs.WatchOptions{Buffer: 4}))
			defer finish4()
			for {
				_, _, available4 := advance4()
				if !available4 {
					break

					// Then stop consuming entirely.
				}
				{
					if first {
						close(started)
						first = false
					}

					<-ctx.Done()
					return
				}
			}
			finish4()

		}()

		if err := st.Set(ctx, "warmup", []byte("v")); err != nil {
			t.Fatal(err)
		}
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Skip("the subscription did not deliver an event to stall on")
		}

		done := make(chan error, 1)
		go func() {
			for i := range 1000 {
				if err := st.Set(ctx, "k"+string(rune('a'+i%26)), []byte("v")); err != nil {
					done <- err
					return
				}
			}
			done <- nil
		}()

		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("writes stalled behind a subscriber that stopped reading")
		}
	})
}
