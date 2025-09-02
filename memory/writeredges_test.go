package memory_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/goutil"
	"github.com/iqhive/iqkvs/memory"
)

// NewWriter refuses a configuration that cannot work by panicking, naming what
// is wrong, as the store constructors do; see [memory.NewWriter].
func TestNewWriterRefusesAConfigurationThatCannotWork(t *testing.T) {
	for _, c := range []struct {
		name   string
		target memory.Target
		cfg    memory.Config
		names  string
	}{
		{"no target", nil, writerConfig(4, memory.QueueBlock), "store to write to"},
		{"a negative depth", newGatedTarget(t, false), writerConfig(-1, memory.QueueBlock), "QueueDepth"},
		{"an unknown policy", newGatedTarget(t, false), writerConfig(4, memory.QueueReject+1), "WhenFull"},
	} {
		t.Run(c.name, func(t *testing.T) {
			defer func() {
				r := recover()
				if r == nil {
					t.Fatalf("NewWriter built a writer given %s", c.name)
				}
				if msg, _ := r.(string); !strings.Contains(msg, c.names) {
					t.Errorf("NewWriter's refusal of %s does not name %s: %v", c.name, c.names, r)
				}
			}()
			w := memory.NewWriter(c.target, c.cfg)
			_ = w.Close()
		})
	}
}

// A pass-through writer, which has no queue, refuses a write once it is closed
// just as a queue does.
func TestAClosedPassThroughWriterRefusesAWrite(t *testing.T) {
	g := newGatedTarget(t, false)
	w := memory.NewWriter(g, writerConfig(0, memory.QueueBlock))
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	err := w.SetString(t.Context(), "k", "v")
	var oe *iqkvs.OpError
	if !errors.As(err, &oe) || oe.Kind != iqkvs.KindClosed || !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("a closed pass-through writer returned %v, want its closed error", err)
	}
	if n := len(g.applied()); n != 0 {
		t.Errorf("a closed pass-through writer applied %d writes", n)
	}
}

// With context checking on, which is the default, a cancelled context is
// refused before the queue is reached, by a write and by a flush alike; a nil
// one is a caller's mistake and is refused as one.
func TestAWriterRefusesACancelledContextBeforeTheQueue(t *testing.T) {
	g := newGatedTarget(t, false)
	w := memory.NewWriter(g, writerConfig(4, memory.QueueBlock))
	t.Cleanup(func() { _ = w.Close() })

	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := w.SetString(cancelled, "k", "v"); !errors.Is(err, context.Canceled) {
		t.Errorf("a write with a cancelled context returned %v, want context.Canceled", err)
	}
	if n := w.Pending(); n != 0 {
		t.Errorf("a write with a cancelled context was queued: %d pending", n)
	}
	if err := w.Flush(cancelled); !errors.Is(err, context.Canceled) {
		t.Errorf("a flush with a cancelled context returned %v, want context.Canceled", err)
	}

	var none context.Context
	err := w.Flush(none)
	var oe *iqkvs.OpError
	if !errors.As(err, &oe) || oe.Kind != iqkvs.KindInvalid || oe.Operation != iqkvs.OpFlush {
		t.Errorf("a flush with a nil context returned %v, want an invalid-argument error for the flush", err)
	}
}

// stepTarget holds every write until the test lets it through, and records the
// keys it applied in the order it applied them. It is built inside a synctest
// bubble, so a writer blocked on it is durably blocked.
type stepTarget struct {
	release chan struct{}
	mu      sync.Mutex
	keys    []string
}

func newStepTarget() *stepTarget { return &stepTarget{release: make(chan struct{})} }

func (s *stepTarget) Set(_ context.Context, key string, _ []byte) error {
	<-s.release
	s.mu.Lock()
	defer s.mu.Unlock()
	s.keys = append(s.keys, key)
	return nil
}

func (s *stepTarget) Delete(ctx context.Context, key string) error {
	return s.Set(ctx, key, nil)
}

func (s *stepTarget) applied() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.keys)
}

// fill leaves a writer of depth places with its drain goroutine held inside
// the target applying "held", and the queue full of the keys named, in order.
func fill(t *testing.T, w *memory.Writer, queued ...string) {
	t.Helper()
	ctx := context.Background()
	mustWrite(t, w.SetString(ctx, "held", "v"))
	synctest.Wait()
	for _, k := range queued {
		mustWrite(t, w.SetString(ctx, k, "v"))
	}
}

// A write waiting for room in a full queue is released by the end of its own
// context with that context's error, and takes no place.
func TestAWriteWaitingForRoomEndsWithItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		target := newStepTarget()
		// Context checking off, so that the cancelled context reaches the
		// wait rather than being refused at the door.
		off := false
		cfg := writerConfig(1, memory.QueueBlock)
		cfg.CheckContext = &off
		w := memory.NewWriter(target, cfg)
		fill(t, w, "queued")

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := w.SetString(ctx, "waiting", "v"); !errors.Is(err, context.Canceled) {
			t.Errorf("a write waiting on a full queue returned %v when its context ended, want context.Canceled", err)
		}
		if n := w.Pending(); n != 1 {
			t.Errorf("%d writes are waiting, and only the one that found room should be", n)
		}

		close(target.release)
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if got := target.applied(); !slices.Equal(got, []string{"held", "queued"}) {
			t.Errorf("the target applied %d writes, want the two that were accepted", len(got))
		}
	})
}

// A write waiting for room when the writer is closed is released with the
// closed error, rather than waiting for a drain that will never reach it, and
// the close still applies every write it had accepted.
func TestCloseReleasesAWriteWaitingForRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		target := newStepTarget()
		w := memory.NewWriter(target, writerConfig(1, memory.QueueBlock))
		fill(t, w, "queued")

		waited := make(chan error, 1)
		go func() { waited <- w.SetString(context.Background(), "waiting", "v") }()
		synctest.Wait()

		closed := make(chan error, 1)
		go func() { closed <- w.Close() }()
		err := <-waited
		var oe *iqkvs.OpError
		if !errors.As(err, &oe) || oe.Kind != iqkvs.KindClosed || !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("a write waiting on a full queue returned %v when the writer closed, want the closed error", err)
		}

		close(target.release)
		if err := <-closed; err != nil {
			t.Fatal(err)
		}
		if got := target.applied(); !slices.Equal(got, []string{"held", "queued"}) {
			t.Errorf("the close applied %d writes, want the two it had accepted and not the refused one", len(got))
		}
	})
}

// Two writes of one key that both waited for room on a coalescing queue take
// one place between them: the second finds the first waiting and merges onto
// it, and gives back the place it waited for, so the store is asked for the
// key once and a place is left for the next key.
func TestTwoWritesOfOneKeyThatWaitedForRoomTakeOnePlace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		target := newStepTarget()
		w := memory.NewWriter(target, coalescingConfig(2, memory.QueueBlock))
		fill(t, w, "first", "second")

		ctx := context.Background()
		var raced sync.WaitGroup
		errs := make([]error, 2)
		for i := range errs {
			goutil.StartGroup(&raced, func() { errs[i] = w.SetString(ctx, "raced", "v") })
		}
		synctest.Wait()

		// One step of the target frees one place, which the first of the two
		// takes; the second step frees another, which the second takes and
		// finds the key already waiting.
		target.release <- struct{}{}
		synctest.Wait()
		target.release <- struct{}{}
		raced.Wait()
		for _, err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}

		// A place is free after the merge, so a write of another key is taken
		// at once rather than waiting.
		taken := make(chan error, 1)
		go func() { taken <- w.SetString(ctx, "next", "v") }()
		synctest.Wait()
		select {
		case err := <-taken:
			if err != nil {
				t.Fatal(err)
			}
		default:
			t.Error("a write of another key waited for room, so the merged write kept the place it waited for")
		}

		close(target.release)
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		got := target.applied()
		if n := strings.Count(strings.Join(got, ","), "raced"); n != 1 {
			t.Errorf("the store was asked for the merged key %d times, want once", n)
		}
		if !slices.Contains(got, "next") {
			t.Error("the write that followed the merge was never applied")
		}
	})
}
