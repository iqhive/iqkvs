package memory

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// These cases synchronize on target entry, registered flush waiters and
// closure state; they do not substitute a scheduler yield for global
// quiescence.
var writerTargetFailure = errors.New("target refused write")

type writerBlockingTarget struct {
	mu                  sync.Mutex
	values              map[string]string
	calls               []string
	entered             chan struct{}
	gate                chan struct{}
	enterOnce, openOnce sync.Once
	failKey             string
}

func (s *writerBlockingTarget) open() { s.openOnce.Do(func() { close(s.gate) }) }
func (s *writerBlockingTarget) Set(_ context.Context, key string, value []byte) error {
	s.enterOnce.Do(func() { close(s.entered) })
	<-s.gate
	if key == s.failKey {
		return writerTargetFailure
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.values[key] = string(value)
	s.calls = append(s.calls, "set:"+key)
	return nil
}
func (s *writerBlockingTarget) Delete(_ context.Context, key string) error {
	s.enterOnce.Do(func() { close(s.entered) })
	<-s.gate
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.values, key)
	s.calls = append(s.calls, "delete:"+key)
	return nil
}
func (s *writerBlockingTarget) value(key string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.values[key]
	return v, ok
}
func compatWriter(t *testing.T, depth int, policy QueueFullPolicy, coalescing, blocked bool) (*Writer, *writerBlockingTarget) {
	t.Helper()
	target := &writerBlockingTarget{values: map[string]string{}, entered: make(chan struct{}), gate: make(chan struct{})}
	if !blocked {
		target.open()
	}
	w := NewWriter(target, Config{Writer: WriterConfig{QueueDepth: depth, WhenFull: policy, Coalescing: coalescing}})
	t.Cleanup(func() { target.open(); _ = w.Close() })
	return w, target
}
func compatAwait(t *testing.T, name string, condition func() bool) {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for !condition() {
		select {
		case <-deadline.C:
			t.Fatalf("waiting for %s", name)
		default:
			runtime.Gosched()
		}
	}
}
func compatReceive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for writer synchronization")
		var zero T
		return zero
	}
}
func compatWrite(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func compatRegisteredFlush(w *Writer) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.idle) > 0
}
func compatClosed(w *Writer) bool { w.mu.Lock(); defer w.mu.Unlock(); return w.closed }

type compatObservedContext struct {
	context.Context
	once    sync.Once
	entered chan struct{}
}

func (c *compatObservedContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.entered) })
	return c.Context.Done()
}
func compatContext(ctx context.Context) *compatObservedContext {
	return &compatObservedContext{Context: ctx, entered: make(chan struct{})}
}

func TestWriterSynchronizationOrderingAndCoalescing(t *testing.T) {
	for _, merge := range []bool{false, true} {
		w, target := compatWriter(t, 8, QueueBlock, merge, true)
		ctx := context.Background()
		compatWrite(t, w.SetString(ctx, "stall", "s"))
		compatReceive(t, target.entered)
		compatWrite(t, w.SetString(ctx, "a", "1"))
		compatWrite(t, w.SetString(ctx, "b", "2"))
		compatWrite(t, w.SetString(ctx, "a", "3"))
		compatWrite(t, w.Delete(ctx, "a"))
		wantPending := 4
		if merge {
			wantPending = 2
		}
		if w.Pending() != wantPending {
			t.Fatalf("coalescing=%v pending=%d", merge, w.Pending())
		}
		if _, ok := target.value("b"); ok {
			t.Fatal("acknowledged write applied before target gate opened")
		}
		flushed := make(chan error, 1)
		go func() { flushed <- w.Flush(ctx) }()
		compatAwait(t, "registered flush", func() bool { return compatRegisteredFlush(w) })
		target.open()
		compatWrite(t, compatReceive(t, flushed))
		if _, ok := target.value("a"); ok {
			t.Fatal("queued delete was lost")
		}
		if v, ok := target.value("b"); !ok || v != "2" {
			t.Fatal("accepted write missing after flush")
		}
		target.mu.Lock()
		calls := append([]string(nil), target.calls...)
		target.mu.Unlock()
		want := []string{"set:stall", "set:a", "set:b", "set:a", "delete:a"}
		if merge {
			want = []string{"set:stall", "delete:a", "set:b"}
		}
		if len(calls) != len(want) {
			t.Fatalf("coalescing=%v applied %d operations, want %d", merge, len(calls), len(want))
		}
		for i := range want {
			if calls[i] != want[i] {
				t.Fatalf("coalescing=%v operation %d out of order", merge, i)
			}
		}
	}
}
func TestWriterSynchronizationQueueCapacity(t *testing.T) {
	for _, merge := range []bool{false, true} {
		w, target := compatWriter(t, 1, QueueReject, merge, true)
		ctx := context.Background()
		compatWrite(t, w.SetString(ctx, "stall", "s"))
		compatReceive(t, target.entered)
		compatWrite(t, w.SetString(ctx, "queued", "1"))
		err := w.SetString(ctx, "queued", "2")
		if merge {
			compatWrite(t, err)
		} else if !errors.Is(err, iqkvs.ErrCapacity) {
			t.Fatalf("full default queue returned %v", err)
		}
		err = w.SetString(ctx, "rejected", "3")
		if !errors.Is(err, iqkvs.ErrCapacity) {
			t.Fatalf("full queue returned %v", err)
		}
		var op *iqkvs.OpError
		if !errors.As(err, &op) || op.Kind != iqkvs.KindCapacity || op.Retry != iqkvs.RetryBackoff {
			t.Fatal("queue rejection lost structured classification")
		}
		target.open()
		compatWrite(t, w.Flush(ctx))
		if _, ok := target.value("rejected"); ok {
			t.Fatal("rejected write reached the target")
		}
	}
}
func TestWriterSynchronizationBlockedCancelsAndResumes(t *testing.T) {
	for _, merge := range []bool{false, true} {
		w, target := compatWriter(t, 1, QueueBlock, merge, true)
		ctx := context.Background()
		compatWrite(t, w.SetString(ctx, "stall", "s"))
		compatReceive(t, target.entered)
		compatWrite(t, w.SetString(ctx, "queued", "1"))
		cancelCtx, cancel := context.WithCancel(ctx)
		observed := compatContext(cancelCtx)
		finished := make(chan error, 1)
		go func() { finished <- w.SetString(observed, "canceled", "2") }()
		compatReceive(t, observed.entered)
		cancel()
		if err := compatReceive(t, finished); !errors.Is(err, context.Canceled) {
			t.Fatalf("full blocking queue returned %v instead of cancellation", err)
		}
		resumed := compatContext(ctx)
		go func() { finished <- w.SetString(resumed, "resumed", "3") }()
		compatReceive(t, resumed.entered)
		target.open()
		compatWrite(t, compatReceive(t, finished))
		compatWrite(t, w.Flush(ctx))
		if _, ok := target.value("canceled"); ok {
			t.Fatal("canceled write applied")
		}
		if v, ok := target.value("resumed"); !ok || v != "3" {
			t.Fatal("blocked write did not resume when room became available")
		}
	}
}
func TestWriterSynchronizationFlushWaitsForInFlightAndCancelsCleanly(t *testing.T) {
	w, target := compatWriter(t, 2, QueueBlock, false, true)
	ctx := context.Background()
	compatWrite(t, w.SetString(ctx, "stall", "s"))
	compatReceive(t, target.entered)
	if w.Pending() != 0 {
		t.Fatal("test requires an empty queue with one operation in flight")
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	observed := compatContext(cancelCtx)
	flushed := make(chan error, 1)
	go func() { flushed <- w.Flush(observed) }()
	compatReceive(t, observed.entered)
	cancel()
	if err := compatReceive(t, flushed); !errors.Is(err, context.Canceled) {
		t.Fatalf("flush returned %v", err)
	}
	w.mu.Lock()
	waiters := len(w.idle)
	w.mu.Unlock()
	if waiters != 0 {
		t.Fatal("canceled flush retained its waiter")
	}
	go func() { flushed <- w.Flush(ctx) }()
	compatAwait(t, "in-flight flush waiter", func() bool { return compatRegisteredFlush(w) })
	target.open()
	compatWrite(t, compatReceive(t, flushed))
	if _, ok := target.value("stall"); !ok {
		t.Fatal("flush returned before its in-flight write applied")
	}
}
func TestWriterSynchronizationCloseDrainsAndStopsItsWorker(t *testing.T) {
	for _, merge := range []bool{false, true} {
		w, target := compatWriter(t, 8, QueueBlock, merge, true)
		ctx := context.Background()
		compatWrite(t, w.SetString(ctx, "stall", "s"))
		compatReceive(t, target.entered)
		input := []byte("original")
		compatWrite(t, w.Set(ctx, "copied", input))
		input[0] = 'X'
		closed := make(chan error, 1)
		go func() { closed <- w.Close() }()
		compatAwait(t, "writer closure", func() bool { return compatClosed(w) })
		target.open()
		compatWrite(t, compatReceive(t, closed))
		select {
		case <-w.done:
		default:
			t.Fatal("Close returned before the worker completed")
		}
		if v, ok := target.value("copied"); !ok || v != "original" {
			t.Fatal("queued value did not survive input reuse and close")
		}
		compatWrite(t, w.Close())
		if err := w.SetString(ctx, "late", "x"); !errors.Is(err, iqkvs.ErrClosed) {
			t.Fatalf("closed writer returned %v", err)
		}
	}
}
func TestWriterSynchronizationDeferredErrorsAreReportedOnce(t *testing.T) {
	for _, atClose := range []bool{false, true} {
		w, target := compatWriter(t, 4, QueueBlock, false, false)
		target.failKey = "bad"
		compatWrite(t, w.SetString(context.Background(), "bad", "x"))
		if atClose {
			if err := w.Close(); !errors.Is(err, writerTargetFailure) {
				t.Fatalf("Close returned %v", err)
			}
			compatWrite(t, w.Close())
		} else {
			if err := w.Flush(context.Background()); !errors.Is(err, writerTargetFailure) {
				t.Fatalf("Flush returned %v", err)
			}
			compatWrite(t, w.Flush(context.Background()))
		}
	}
}
func TestWriterSynchronizationZeroDepthAndNilContexts(t *testing.T) {
	w, target := compatWriter(t, 0, QueueBlock, false, false)
	if w.slots != nil || w.done != nil {
		t.Fatal("zero-depth writer allocated worker machinery")
	}
	compatWrite(t, w.SetString(context.Background(), "direct", "v"))
	if _, ok := target.value("direct"); !ok {
		t.Fatal("pass-through write was not synchronous")
	}
	for _, err := range []error{w.Set(nil, "k", nil), w.SetString(nil, "k", "v"), w.Delete(nil, "k"), w.Flush(nil)} {
		if !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Fatalf("nil context returned %v", err)
		}
	}
}
func TestWriterSynchronizationClosePreservesEveryAcceptedWrite(t *testing.T) {
	for round := 0; round < 16; round++ {
		w, target := compatWriter(t, 4, QueueBlock, false, false)
		ctx := context.Background()
		compatWrite(t, w.SetString(ctx, "initial", "v"))
		var group sync.WaitGroup
		var acceptedMu sync.Mutex
		accepted := []string{"initial"}
		start := make(chan struct{})
		for worker := 0; worker < 4; worker++ {
			worker := worker
			group.Add(1)
			go func() {
				defer group.Done()
				<-start
				for i := 0; i < 16; i++ {
					key := string(rune('a'+worker)) + string(rune('A'+i))
					if w.SetString(ctx, key, "v") == nil {
						acceptedMu.Lock()
						accepted = append(accepted, key)
						acceptedMu.Unlock()
					}
				}
			}()
		}
		close(start)
		compatWrite(t, w.Close())
		joined := make(chan struct{})
		go func() { group.Wait(); close(joined) }()
		compatReceive(t, joined)
		for _, key := range accepted {
			if _, ok := target.value(key); !ok {
				t.Fatal("Close lost an accepted write")
			}
		}
	}
}
func TestWriterSynchronizationDoesNotOwnItsStore(t *testing.T) {
	target := NewReadMostly(Config{})
	defer target.Close()
	w := NewWriter(target, Config{Writer: WriterConfig{QueueDepth: 4}})
	compatWrite(t, w.SetString(context.Background(), "before", "v"))
	compatWrite(t, w.Close())
	compatWrite(t, target.SetString(context.Background(), "after", "v"))
}
