package sqlite_test

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/driver/sqlite"
	"github.com/iqhive/iqkvs/kvtest"
)

// TestAConsistentScanNeedsASecondReader: a consistent walk holds one reader
// for its whole length, so with one reader the capability is withdrawn and
// the walk refused, rather than a read from the caller's loop waiting for
// the reader the walk holds.
func TestAConsistentScanNeedsASecondReader(t *testing.T) {
	s := open(t, func(c *sqlite.Config) { c.MaxReaders = 1 })
	if s.Descriptor().Capabilities.Has(iqkvs.CapConsistentScan) {
		t.Fatal("a store with one reader publishes consistent_scan")
	}
	for _, err := range s.Scan(t.Context(), iqkvs.ScanOptions{Consistent: true, Limit: 10}) {
		if !errors.Is(err, iqkvs.ErrUnsupported) {
			t.Errorf("a consistent walk on a store with one reader: %v", err)
		}
		break
	}
	if !open(t, nil).Descriptor().Capabilities.Has(iqkvs.CapConsistentScan) {
		t.Error("a store at the default configuration does not publish consistent_scan")
	}
}

// TestAConsistentScanEndsAtItsTimeout: the snapshot is held for at most
// ConsistentScanTimeout; a page asked for after it fails with ErrTimeout,
// and the reader is given back.
func TestAConsistentScanEndsAtItsTimeout(t *testing.T) {
	s := open(t, func(c *sqlite.Config) { c.ConsistentScanTimeout = 100 * time.Millisecond; c.MaxReaders = 2 })
	ctx := t.Context()
	for i := range 8 {
		if err := s.Set(ctx, "k"+strconv.Itoa(i), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	var (
		seen    int
		lastErr error
	)
	for _, err := range s.Scan(ctx, iqkvs.ScanOptions{Unbounded: true, BatchSize: 2, Consistent: true}) {
		if err != nil {
			lastErr = err
			break
		}
		seen++
		if seen == 2 {
			time.Sleep(200 * time.Millisecond)
		}
	}
	if !errors.Is(lastErr, iqkvs.ErrTimeout) {
		t.Errorf("a walk past its timeout ended with %v after %d entries, want ErrTimeout after 2", lastErr, seen)
	}
	short, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for range 3 {
		n := 0
		for _, err := range s.Scan(short, iqkvs.ScanOptions{Unbounded: true, Consistent: true}) {
			if err != nil {
				t.Fatalf("a walk after one that timed out: %v", err)
			}
			n++
		}
		if n != 8 {
			t.Errorf("a walk after one that timed out saw %d keys, want 8", n)
		}
	}
}

// TestATxnWhoseFunctionPanicsGivesBackTheWriter: the panic goes on to the
// caller, and the transaction is rolled back and the writer released first,
// so that the next write does not wait for it.
func TestATxnWhoseFunctionPanicsGivesBackTheWriter(t *testing.T) {
	s := open(t, nil)
	ctx := t.Context()
	func() {
		defer func() {
			if recover() == nil {
				t.Error("the function's panic did not reach the caller")
			}
		}()
		_ = s.Txn(ctx, func(tx iqkvs.Tx) error {
			if err := tx.Set("k", []byte("inside"), iqkvs.WriteOptions{}); err != nil {
				return err
			}
			panic("deliberate")
		})
	}()
	short, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := s.Set(short, "after", []byte("v")); err != nil {
		t.Fatalf("a write after a panicking transaction: %v", err)
	}
	if _, found, _ := s.Get(ctx, "k"); found {
		t.Error("a transaction whose function panicked committed its write")
	}
}

// TestATxnInsideATxnIsRefused: a transaction started under the context its
// handle carries is refused as nested, rather than waiting for the writer
// the outer one holds.
func TestATxnInsideATxnIsRefused(t *testing.T) {
	s := open(t, nil)
	err := s.Txn(t.Context(), func(tx iqkvs.Tx) error {
		inner := tx.(interface{ Context() context.Context }).Context()
		err := s.Txn(inner, func(iqkvs.Tx) error { return nil })
		if !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("a nested transaction: %v", err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// TestTxnAttemptsBoundTheRetries: TxnWithOptions's bound, and the store's
// TxnAttempts when it gives none, are how many times fn runs when every
// attempt conflicts, and the result is then ErrConflict, definitely not
// applied. Every attempt here conflicts by a lapse the flush finds: attempt
// a reads key a, live, and moves the clock past its deadline.
func TestTxnAttemptsBoundTheRetries(t *testing.T) {
	for _, tc := range []struct {
		o    iqkvs.TxnOptions
		want int
	}{{iqkvs.TxnOptions{}, 3}, {iqkvs.TxnOptions{MaxAttempts: 5}, 5}} {
		clock := kvtest.NewClock()
		s := open(t, func(c *sqlite.Config) { c.Clock = clock; c.TxnAttempts = 3 })
		ctx := t.Context()
		for i := range 8 {
			if err := s.SetTTL(ctx, "k"+strconv.Itoa(i), []byte("v"), time.Duration(i+1)*time.Minute); err != nil {
				t.Fatal(err)
			}
		}
		calls := 0
		err := s.TxnWithOptions(ctx, tc.o, func(tx iqkvs.Tx) error {
			_, found, err := tx.Get("k" + strconv.Itoa(calls))
			calls++
			if err != nil || !found {
				t.Errorf("attempt %d read its key: found=%v err=%v", calls, found, err)
			}
			clock.Advance(time.Minute)
			return tx.Set("out", []byte("v"), iqkvs.WriteOptions{})
		})
		if !errors.Is(err, iqkvs.ErrConflict) || iqkvs.IsAmbiguous(err) || calls != tc.want {
			t.Errorf("MaxAttempts %d: %d runs ending in %v, want %d ending in a definite ErrConflict",
				tc.o.MaxAttempts, calls, err, tc.want)
		}
		if _, found, _ := s.Get(ctx, "out"); found {
			t.Errorf("MaxAttempts %d: a transaction that conflicted on every attempt wrote", tc.o.MaxAttempts)
		}
	}
}

// TestAnAtomicBatchIsCheckedWhole: an invalid item, or a batch beyond
// MaxBatchOps or MaxBatchBytes, refuses the whole batch before anything is
// written.
func TestAnAtomicBatchIsCheckedWhole(t *testing.T) {
	s := open(t, func(c *sqlite.Config) { c.MaxBatchOps = 3; c.MaxBatchBytes = 1 << 20; c.MaxValueBytes = 1 << 19 })
	ctx := t.Context()
	item := func(k string) iqkvs.SetItem { return iqkvs.SetItem{Key: k, Value: []byte("v")} }
	if err := s.AtomicSetMany(ctx, []iqkvs.SetItem{item("a"), item("b"), item("c"), item("d")}); !errors.Is(err, iqkvs.ErrBatchTooLarge) {
		t.Errorf("four items over a limit of three: %v", err)
	}
	big := make([]byte, 1<<19)
	if err := s.AtomicSetMany(ctx, []iqkvs.SetItem{{Key: "a", Value: big}, {Key: "b", Value: big}, item("c")}); !errors.Is(err, iqkvs.ErrBatchTooLarge) {
		t.Errorf("a batch over the byte limit: %v", err)
	}
	if err := s.AtomicDeleteMany(ctx, []string{"a", "b", "c", "d"}); !errors.Is(err, iqkvs.ErrBatchTooLarge) {
		t.Errorf("a delete of four keys over a limit of three: %v", err)
	}
	if n, err := s.Len(ctx); err != nil || n != 0 {
		t.Errorf("refused batches left %d keys (%v)", n, err)
	}
	d := s.Descriptor()
	if d.Limits.MaxBatchOps != 3 || d.Limits.MaxBatchBytes != 1<<20 || d.Atomicity != iqkvs.MultiKey {
		t.Errorf("the descriptor publishes MaxBatchOps %d, MaxBatchBytes %d and %v",
			d.Limits.MaxBatchOps, d.Limits.MaxBatchBytes, d.Atomicity)
	}
}
