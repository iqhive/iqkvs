package sqlkvtest

import (
	"bytes"
	"context"
	"errors"
	"math"
	"runtime"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// item12CloseView is item 12 (View): Close called inside View, a callback
// that panics, and the claim that View lends rather than copies.
//
// Close inside the callback must neither deadlock nor pull the value out
// from under it: the connection is closed when View releases it. A panic
// must release the connection on its way out, or a few of them would empty
// the pool and the next operation would wait for ever. And a View of a large
// value must allocate far less than the value, or the capability is a Get
// with extra steps.
func item12CloseView(t *testing.T, s Subject) {
	t.Run("Close", func(t *testing.T) { closeInsideView(t, s) })
	t.Run("Panic", func(t *testing.T) { panicInsideView(t, s) })
	t.Run("Lends", func(t *testing.T) { viewLends(t, s) })
}

// viewer opens a store with one key and returns its View.
func viewer(t *testing.T, s Subject, value []byte) (iqkvs.Store, iqkvs.Viewer) {
	t.Helper()
	st, _ := s.open(t)
	v, ok := iqkvs.FeaturesOf(st).Viewer()
	if !ok {
		t.Skip("the store does not offer View at its default configuration")
	}
	if err := st.Set(t.Context(), "k", value); err != nil {
		t.Fatal(err)
	}
	return st, v
}

func closeInsideView(t *testing.T, s Subject) {
	want := bytes.Repeat([]byte("v"), 4096)
	st, v := viewer(t, s, want)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	done := make(chan struct{})
	var (
		found     bool
		err       error
		intact    bool
		closeErrs error
	)
	go func() {
		defer close(done)
		found, err = v.View(ctx, "k", func(b []byte) error {
			closeErrs = iqkvs.Close(st)
			intact = bytes.Equal(b, want)
			return nil
		})
	}()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("View with Close inside its callback did not return")
	}
	if closeErrs != nil {
		t.Errorf("Close inside View: %v", closeErrs)
	}
	if !intact {
		t.Error("the value changed under the callback when Close ran inside it")
	}
	if err != nil && !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("View whose callback closed the store: found %v, %v; want the value or ErrClosed", found, err)
	}
	if _, _, err := st.Get(ctx, "k"); !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("Get after Close inside View: %v, want ErrClosed", err)
	}
}

func panicInsideView(t *testing.T, s Subject) {
	st, v := viewer(t, s, []byte("v"))
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	for range 64 {
		func() {
			defer func() {
				if r := recover(); r != "boom" {
					t.Fatalf("View's callback panicked with boom and View panicked with %v", r)
				}
			}()
			_, _ = v.View(ctx, "k", func([]byte) error { panic("boom") })
		}()
	}
	if err := st.Set(ctx, "k", []byte("after")); err != nil {
		t.Fatalf("Set after 64 Views that panicked: %v", err)
	}
	if got, _, err := st.Get(ctx, "k"); err != nil || string(got) != "after" {
		t.Fatalf("Get after 64 Views that panicked: %q, %v", got, err)
	}
}

func viewLends(t *testing.T, s Subject) {
	const size = 1 << 20
	st, v := viewer(t, s, bytes.Repeat([]byte{0xA5}, size))
	ctx := t.Context()
	// The least of several rounds: a round can also pay for allocation that
	// has nothing to do with the read, such as a fresh receive buffer after a
	// collection emptied the client's pools, and failed the full suite once
	// on PostgreSQL 15 when this took one round.
	measure := func(fn func() int) uint64 {
		if fn() != size {
			t.Fatal("the read did not deliver the value")
		}
		least := uint64(math.MaxUint64)
		for range 5 {
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			const runs = 8
			for range runs {
				fn()
			}
			runtime.ReadMemStats(&after)
			least = min(least, (after.TotalAlloc-before.TotalAlloc)/runs)
		}
		return least
	}
	viewed := measure(func() int {
		n := 0
		if _, err := v.View(ctx, "k", func(b []byte) error { n = len(b); return nil }); err != nil {
			t.Fatal(err)
		}
		return n
	})
	got := measure(func() int {
		b, _, err := st.Get(ctx, "k")
		if err != nil {
			t.Fatal(err)
		}
		return len(b)
	})
	// Get copies the value out of whatever the client received it into, and
	// View must not: whatever the client allocates to receive it, both pay.
	if viewed+size/2 > got {
		t.Errorf("a View of a %d-byte value allocated %d bytes and a Get %d: View copies as Get does", size, viewed, got)
	}
}
