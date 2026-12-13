package iqkvs_test

import (
	"context"
	"errors"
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

func TestTimeoutIteratorOverASequenceExpires(t *testing.T) {
	inner := ttlBalancedSequence{Balanced: memory.NewBalanced(memory.Config{})}
	if err := inner.Set(t.Context(), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	s := iqkvs.WithTimeout(inner, time.Nanosecond)
	t.Cleanup(func() { _ = s.Close() })
	it, err := s.NewIterator(t.Context(), iqkvs.ScanOptions{Unbounded: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = it.Close() })
	for it.Next(t.Context()) {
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
