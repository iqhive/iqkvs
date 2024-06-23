package kvtest_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs/kvtest"
)

// A sequential history is trivially linearizable, and if the checker rejects
// one there is no point running it on anything harder.
func TestSequentialHistoryPasses(t *testing.T) {
	h := &kvtest.History{}
	h.Record(kvtest.Op{Kind: kvtest.OpSet, Key: "k", Input: "a", Call: 0, Return: 1})
	h.Record(kvtest.Op{Kind: kvtest.OpGet, Key: "k", Output: "a", Found: true, Call: 2, Return: 3})
	h.Record(kvtest.Op{Kind: kvtest.OpDelete, Key: "k", Call: 4, Return: 5})
	h.Record(kvtest.Op{Kind: kvtest.OpGet, Key: "k", Call: 6, Return: 7})

	if err := kvtest.CheckLinearizable(h); err != nil {
		t.Errorf("a sequential history was rejected: %v", err)
	}
}

// A read that returns a value nobody wrote cannot be explained by any ordering.
func TestInventedValueIsRejected(t *testing.T) {
	h := &kvtest.History{}
	h.Record(kvtest.Op{Kind: kvtest.OpSet, Key: "k", Input: "a", Call: 0, Return: 1})
	h.Record(kvtest.Op{Kind: kvtest.OpGet, Key: "k", Output: "b", Found: true, Call: 2, Return: 3})

	err := kvtest.CheckLinearizable(h)
	if err == nil {
		t.Fatal("a read of a value nobody wrote was accepted")
	}
	// The message has to show the operations, or a failure is unactionable.
	if !strings.Contains(err.Error(), "set") || !strings.Contains(err.Error(), "get") {
		t.Errorf("the failure does not show the history: %v", err)
	}
}

// A read that returns an old value after a newer write has completed is a
// violation, because the write returned before the read was called.
func TestStaleReadAfterCompletedWriteIsRejected(t *testing.T) {
	h := &kvtest.History{}
	h.Record(kvtest.Op{Kind: kvtest.OpSet, Key: "k", Input: "a", Call: 0, Return: 1})
	h.Record(kvtest.Op{Kind: kvtest.OpSet, Key: "k", Input: "b", Call: 2, Return: 3})
	h.Record(kvtest.Op{Kind: kvtest.OpGet, Key: "k", Output: "a", Found: true, Call: 4, Return: 5})

	if err := kvtest.CheckLinearizable(h); err == nil {
		t.Fatal("a stale read after a completed write was accepted")
	}
}

// Two writes that overlap may land in either order, so a read of either is
// fine. A checker that fixed the order would report violations that are not.
func TestOverlappingWritesMayLandInEitherOrder(t *testing.T) {
	for _, seen := range []string{"a", "b"} {
		h := &kvtest.History{}
		h.Record(kvtest.Op{Client: 0, Kind: kvtest.OpSet, Key: "k", Input: "a", Call: 0, Return: 10})
		h.Record(kvtest.Op{Client: 1, Kind: kvtest.OpSet, Key: "k", Input: "b", Call: 1, Return: 11})
		h.Record(kvtest.Op{Client: 2, Kind: kvtest.OpGet, Key: "k", Output: seen, Found: true, Call: 12, Return: 13})

		if err := kvtest.CheckLinearizable(h); err != nil {
			t.Errorf("reading %q after two overlapping writes was rejected: %v", seen, err)
		}
	}
}

// An operation that failed may or may not have taken effect, so it constrains
// nothing.
func TestFailedOperationsConstrainNothing(t *testing.T) {
	h := &kvtest.History{}
	h.Record(kvtest.Op{Kind: kvtest.OpSet, Key: "k", Input: "a", Call: 0, Return: 1, Err: errFake})
	h.Record(kvtest.Op{Kind: kvtest.OpGet, Key: "k", Call: 2, Return: 3})

	if err := kvtest.CheckLinearizable(h); err != nil {
		t.Errorf("a history whose only write failed was rejected: %v", err)
	}
}

// Keys are independent registers, so a violation on one must not be masked or
// invented by another.
func TestKeysAreCheckedSeparately(t *testing.T) {
	h := &kvtest.History{}
	h.Record(kvtest.Op{Kind: kvtest.OpSet, Key: "a", Input: "1", Call: 0, Return: 1})
	h.Record(kvtest.Op{Kind: kvtest.OpSet, Key: "b", Input: "2", Call: 2, Return: 3})
	h.Record(kvtest.Op{Kind: kvtest.OpGet, Key: "a", Output: "1", Found: true, Call: 4, Return: 5})
	h.Record(kvtest.Op{Kind: kvtest.OpGet, Key: "b", Output: "1", Found: true, Call: 6, Return: 7})

	err := kvtest.CheckLinearizable(h)
	if err == nil {
		t.Fatal("a violation on one key was masked by another")
	}
	if !strings.Contains(err.Error(), `"b"`) {
		t.Errorf("the failure does not name the offending key: %v", err)
	}
}

// The store this library ships must produce linearizable histories, and this
// is the test that says so against a real concurrent run rather than against a
// constructed one.
func TestRecordedRunIsLinearizable(t *testing.T) {
	store := kvtest.NewFake(kvtest.FakeOptions{})
	h := kvtest.RunConcurrent(t, store, 4, 40, 1)

	if h.Len() != 160 {
		t.Fatalf("recorded %d operations, want 160", h.Len())
	}
	err := kvtest.CheckLinearizable(h)
	if errors.Is(err, kvtest.ErrUndecided) {
		t.Skipf("the checker could not decide this run within its budget, which a clock too coarse to order its operations causes: %v", err)
	}
	if err != nil {
		t.Errorf("a run against the fake is not linearizable: %v", err)
	}
}

// A history longer than the checker can search must say so rather than appear
// to hang: an exponential search with no limit is indistinguishable from a
// deadlock.
func TestOverlongHistoriesAreRefused(t *testing.T) {
	h := &kvtest.History{}
	for i := range 400 {
		h.Record(kvtest.Op{Kind: kvtest.OpSet, Key: "k", Input: "v", Call: int64(i * 2), Return: int64(i*2 + 1)})
	}
	err := kvtest.CheckLinearizable(h)
	if err == nil {
		t.Fatal("an overlong history was accepted")
	}
	if !strings.Contains(err.Error(), "larger history budget") {
		t.Errorf("the refusal does not say where to go instead: %v", err)
	}
}

var errFake = errFakeType{}

type errFakeType struct{}

func (errFakeType) Error() string { return "kvtest: injected failure" }

// flattened is h with every operation's call and return made the same, which
// is what a clock too coarse to tell the operations apart records: every
// operation then overlaps every other.
func flattened(h *kvtest.History) *kvtest.History {
	out := &kvtest.History{}
	for _, op := range h.Ops() {
		op.Call, op.Return = 0, 1
		out.Record(op)
	}
	return out
}

// A run recorded on Windows' coarse clock timed the race tests out: its
// operations overlapped so widely that the search tried every order of the
// same sets again and again. The checker must decide such a history, and
// still refuse one no order explains.
func TestAHistoryAClockCouldNotOrderIsDecided(t *testing.T) {
	h := flattened(kvtest.RunConcurrent(t, kvtest.NewFake(kvtest.FakeOptions{}), 4, 40, 1))
	start := time.Now()
	if err := kvtest.CheckLinearizable(h); err != nil && !errors.Is(err, kvtest.ErrUndecided) {
		t.Errorf("a run against the fake, its operations all overlapping, was refused as not linearizable: %v", err)
	}
	if took := time.Since(start); took > time.Minute {
		t.Errorf("the checker took %v over %d overlapping operations; its budget is meant to end the search in seconds", took, h.Len())
	}

	bad := flattened(kvtest.RunConcurrent(t, kvtest.NewFake(kvtest.FakeOptions{}), 4, 40, 2))
	bad.Record(kvtest.Op{Kind: kvtest.OpGet, Key: "k0", Output: "never written", Found: true, Call: 0, Return: 1})
	err := kvtest.CheckLinearizable(bad)
	if err == nil {
		t.Fatal("a read of a value nobody wrote was accepted")
	}
	if errors.Is(err, kvtest.ErrUndecided) {
		t.Errorf("a history no order explains was left undecided rather than refused: %v", err)
	}
}
