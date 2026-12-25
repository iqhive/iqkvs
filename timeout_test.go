package iqkvs_test

import (
	"context"
	"errors"
	"iter"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
)

// A timeout wrapper has to be transparent. Its descriptor keeps every
// capability the store underneath has, because bounding an operation does not
// remove it, and the suite fails a store that advertises one with no method
// behind it. The first version of this wrapper forwarded ten of the thirty
// optional interfaces and advertised all thirty: adding a timeout silently took
// away compare-and-swap, conditional writes, sizes and the rest.
func TestConformanceThroughTimeout(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return iqkvs.WithTimeout(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}), time.Minute)
	}, kvtest.WithClock(clock))
}

// The feature set offers an iterator whenever the store underneath scans at
// all, so over a store with only a sequence one that refused every call would
// be a method offered and then withheld.
func TestTimeoutIteratorOverAStoreWithOnlyASequence(t *testing.T) {
	probe := ttlBalancedSequence{Balanced: memory.NewBalanced(memory.Config{})}
	t.Cleanup(func() { _ = probe.Close() })
	if _, ok := iqkvs.FeaturesOf(probe).IteratorScanner(); ok {
		t.Fatal("the store underneath has an iterator, so this test would prove nothing")
	}
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(testing.TB) iqkvs.Store {
		return iqkvs.WithTimeout(ttlBalancedSequence{Balanced: memory.NewBalanced(memory.Config{
			Clock:      ttlMemoryClock{clock},
			Expiration: memory.ExpirationConfig{ClockResolution: -1},
		})}, time.Minute)
	}, kvtest.WithClock(clock))
}

// lateSequence is a store whose walk reads its context when it is pulled, as a
// driver's does, and whose context has ended by then. The memory engine reads it
// when the walk is asked for, so over that alone the test below passed only where
// a deadline a nanosecond away is past at once. It is on Linux and it is not on
// Windows, whose clock can stand still for fifteen milliseconds.
type lateSequence struct{ ttlBalancedSequence }

func (s lateSequence) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(s) }

func (s lateSequence) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		<-ctx.Done()
		s.ttlBalancedSequence.Scan(ctx, o)(yield)
	}
}

func TestTimeoutIteratorOverASequenceExpires(t *testing.T) {
	inner := lateSequence{ttlBalancedSequence{Balanced: memory.NewBalanced(memory.Config{})}}
	if err := inner.Set(t.Context(), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	s := iqkvs.WithTimeout(inner, time.Millisecond)
	t.Cleanup(func() { _ = s.Close() })
	// A wrapper that applied no deadline would leave the walk waiting for ever.
	// This ends it with an error that is not the one the test asks for.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	guard := time.AfterFunc(10*time.Second, cancel)
	defer guard.Stop()
	it, err := s.NewIterator(ctx, iqkvs.ScanOptions{Unbounded: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = it.Close() })
	for it.Next(ctx) {
		t.Error("an iterator past its deadline yielded an entry")
	}
	if err := it.Err(); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Err = %v, want the deadline", err)
	}
}

// The refusals this wrapper makes itself come from NewIterator, in the order
// [TestAWrapperSaysItIsClosedBeforeItRefusesAWalk] holds the others to.
func TestTimeoutIteratorRefusesWhenItIsMade(t *testing.T) {
	s := iqkvs.WithTimeout(ttlBalancedSequence{Balanced: memory.NewBalanced(memory.Config{})}, time.Minute)
	var nilCtx context.Context
	for _, walk := range unofferedWalks() {
		if _, err := s.NewIterator(t.Context(), walk.o); !errors.Is(err, iqkvs.ErrUnsupported) {
			t.Errorf("%s returned %v, want ErrUnsupported", walk.name, err)
		}
		if _, err := s.NewIterator(nilCtx, walk.o); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s with a nil context returned %v, want ErrInvalidArgument", walk.name, err)
		}
	}
	if _, err := s.NewIterator(t.Context(), iqkvs.ScanOptions{}); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("a walk with no limit returned %v, want ErrInvalidArgument", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	for _, walk := range unofferedWalks() {
		if _, err := s.NewIterator(t.Context(), walk.o); !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("%s after Close returned %v, want ErrClosed", walk.name, err)
		}
	}
}
