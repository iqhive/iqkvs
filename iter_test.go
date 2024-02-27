package iqkvs_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/sequtil"
	"github.com/iqhive/iqkvs/internal/testutil"
)

func seqOf(entries ...iqkvs.ScanEntry) iqkvs.PairVisitor[iqkvs.ScanEntry, error] {
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		for _, e := range entries {
			if !yield(e, nil) {
				return
			}
		}
	}
}

func entries(keys ...string) []iqkvs.ScanEntry {
	out := make([]iqkvs.ScanEntry, len(keys))
	for i, k := range keys {
		out[i] = iqkvs.ScanEntry{Key: k, Value: []byte(k)}
	}
	return out
}

// countingIterator records whether it was closed, which is the resource leak
// the adapters exist to prevent.
type countingIterator struct {
	items  []iqkvs.ScanEntry
	i      int
	err    error
	closed atomic.Int32
}

func (c *countingIterator) Next(context.Context) bool {
	if c.err != nil || c.i >= len(c.items) {
		return false
	}
	c.i++
	return true
}
func (c *countingIterator) Key() string            { return c.items[c.i-1].Key }
func (c *countingIterator) Value() []byte          { return c.items[c.i-1].Value }
func (c *countingIterator) Version() iqkvs.Version { return c.items[c.i-1].Version }
func (c *countingIterator) Err() error             { return c.err }
func (c *countingIterator) Close() error           { c.closed.Add(1); return nil }

func TestSeqIterYieldsEverything(t *testing.T) {
	it := &countingIterator{items: entries("a", "b", "c")}

	var got []string

	advance, finish := sequtil.Pull2(iqkvs.SeqIter(testutil.CleanupContext(t), it))
	defer finish()
	for {
		e, err, available := advance()
		if !available {
			break
		}

		if err != nil {
			t.Fatal(err)
		}
		got = append(got, e.Key)

	}
	finish()

	if strings.Join(got, ",") != "a,b,c" {
		t.Errorf("got %v", got)
	}
	if it.closed.Load() != 1 {
		t.Errorf("the iterator was closed %d times, want once", it.closed.Load())
	}
}

// Breaking out early is the case that leaks when it is forgotten.
func TestSeqIterClosesOnEarlyBreak(t *testing.T) {
	it := &countingIterator{items: entries("a", "b", "c")}

	advance2, finish2 := sequtil.Pull2(iqkvs.SeqIter(testutil.CleanupContext(t), it))
	defer finish2()
	for {
		_, _, available2 := advance2()
		if !available2 {
			break
		}
		{
			break
		}
	}
	finish2()

	if it.closed.Load() != 1 {
		t.Error("breaking out of the loop left the iterator open")
	}
}

func TestSeqIterReportsTheIteratorError(t *testing.T) {
	it := &countingIterator{items: entries("a"), err: iqkvs.ErrUnavailable}

	var gotErr error

	advance3, finish3 := sequtil.Pull2(iqkvs.SeqIter(testutil.CleanupContext(t), it))
	defer finish3()
	for {
		_, nextValue, available3 := advance3()
		if !available3 {
			break
		}
		err := nextValue
		{
			if err != nil {
				gotErr = err
			}
		}
	}
	finish3()

	if !errors.Is(gotErr, iqkvs.ErrUnavailable) {
		t.Errorf("err = %v", gotErr)
	}
	if it.closed.Load() != 1 {
		t.Error("a failing iterator was not closed")
	}
}

func TestIterSeqRoundTrip(t *testing.T) {
	it := iqkvs.IterSeq(seqOf(entries("x", "y")...))
	defer it.Close()

	ctx := testutil.CleanupContext(t)
	var got []string
	for it.Next(ctx) {
		got = append(got, it.Key())
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, ",") != "x,y" {
		t.Errorf("got %v", got)
	}
}

func TestIterSeqSurfacesSequenceErrors(t *testing.T) {
	failing := func(yield func(iqkvs.ScanEntry, error) bool) {
		yield(iqkvs.ScanEntry{Key: "a"}, nil)
		yield(iqkvs.ScanEntry{}, iqkvs.ErrCorrupt)
	}

	it := iqkvs.IterSeq(failing)
	defer it.Close()

	ctx := testutil.CleanupContext(t)
	count := 0
	for it.Next(ctx) {
		count++
	}
	if count != 1 {
		t.Errorf("yielded %d entries before the error", count)
	}
	if !errors.Is(it.Err(), iqkvs.ErrCorrupt) {
		t.Errorf("Err = %v", it.Err())
	}
}

// An iterator built from a sequence parks a goroutine; abandoning it without
// closing would leak that goroutine forever.
func TestIterSeqCloseIsIdempotentAndStopsThePull(t *testing.T) {
	it := iqkvs.IterSeq(seqOf(entries("a", "b", "c")...))
	if !it.Next(testutil.CleanupContext(t)) {
		t.Fatal("no first entry")
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	if it.Next(testutil.CleanupContext(t)) {
		t.Error("a closed iterator produced another entry")
	}
}

// Collecting into memory is where an unbounded enumeration stops being slow and
// starts being fatal, so the limit is the collector's own, not the sequence's.
func TestCollectRequiresItsOwnLimit(t *testing.T) {
	got, err := iqkvs.Collect(seqOf(entries("a", "b", "c", "d")...), 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Errorf("collected %d entries, want 2", len(got))
	}

	if _, err := iqkvs.Collect(seqOf(), 0); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("a non-positive limit returned %v", err)
	}
	if _, err := iqkvs.CollectKeys(func(yield func(string, error) bool) {}, -1); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("a negative limit returned %v", err)
	}
}

func TestCollectReturnsWhatItHadWhenTheSequenceFails(t *testing.T) {
	failing := func(yield func(iqkvs.ScanEntry, error) bool) {
		yield(iqkvs.ScanEntry{Key: "a"}, nil)
		yield(iqkvs.ScanEntry{}, iqkvs.ErrUnavailable)
	}
	got, err := iqkvs.Collect(failing, 10)
	if !errors.Is(err, iqkvs.ErrUnavailable) {
		t.Fatalf("err = %v", err)
	}
	if len(got) != 1 {
		t.Errorf("the entries read before the failure were discarded: %v", got)
	}
}

// A scan is bounded unless the caller says otherwise, in so many words.
func TestScanOptionsAreBoundedByDefault(t *testing.T) {
	err := iqkvs.ScanOptions{}.Validate()
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Fatalf("an unbounded scan was accepted by default: %v", err)
	}
	if !strings.Contains(err.Error(), "Unbounded") {
		t.Errorf("the error does not name the opt-out: %v", err)
	}

	if err := (iqkvs.ScanOptions{Limit: 100}).Validate(); err != nil {
		t.Errorf("a bounded scan was rejected: %v", err)
	}
	if err := (iqkvs.ScanOptions{Unbounded: true}).Validate(); err != nil {
		t.Errorf("an explicit opt-out was rejected: %v", err)
	}
}

func TestScanOptionsValidation(t *testing.T) {
	cases := map[string]iqkvs.ScanOptions{
		"negative batch size": {Limit: 10, BatchSize: -1},
		"inverted range":      {Limit: 10, Start: "z", End: "a"},
	}
	for name, o := range cases {
		if err := o.Validate(); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}

func TestScanErrorCarriesTheErrorAsTheOnlyElement(t *testing.T) {
	// A sequence cannot report a problem before its first element, so an
	// invalid option arrives as one.
	n := 0
	var gotErr error

	advance4, finish4 := sequtil.Pull2(iqkvs.ScanError(iqkvs.ErrInvalidArgument))
	defer finish4()
	for {
		_, nextValue2, available4 := advance4()
		if !available4 {
			break
		}
		err := nextValue2
		{
			n++
			gotErr = err
		}
	}
	finish4()

	if n != 1 || !errors.Is(gotErr, iqkvs.ErrInvalidArgument) {
		t.Errorf("yielded %d elements, last error %v", n, gotErr)
	}

	n = 0

	advance5, finish5 := sequtil.Pull2(iqkvs.KeyScanError(iqkvs.ErrUnsupported))
	defer finish5()
	for {
		_, nextValue3, available5 := advance5()
		if !available5 {
			break
		}
		err := nextValue3
		{
			n++
			gotErr = err
		}
	}
	finish5()

	if n != 1 || !errors.Is(gotErr, iqkvs.ErrUnsupported) {
		t.Errorf("yielded %d elements, last error %v", n, gotErr)
	}
}

func ExampleCollect() {
	seq := seqOf(entries("alpha", "beta", "gamma")...)

	found, err := iqkvs.Collect(seq, 2)
	if err != nil {
		panic(err)
	}
	for _, e := range found {
		fmt.Println(e.Key)
	}
	// Output:
	// alpha
	// beta
}
