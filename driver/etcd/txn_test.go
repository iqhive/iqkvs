package etcd

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// TestTransactionReadsItsOwnWrites decides what etcd's native transaction
// cannot do and this one must.
func TestTransactionReadsItsOwnWrites(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	ctx := t.Context()

	err := store.Txn(ctx, func(tx iqkvs.Tx) error {
		if err := tx.Set("k", []byte("written"), iqkvs.WriteOptions{}); err != nil {
			return err
		}
		value, found, err := tx.Get("k")
		if err != nil {
			return err
		}
		if !found || string(value) != "written" {
			return fmt.Errorf("the transaction could not read its own write: %q found=%v", value, found)
		}
		if err := tx.Delete("k"); err != nil {
			return err
		}
		if _, found, err := tx.Get("k"); err != nil || found {
			return fmt.Errorf("the transaction saw a key it had deleted: found=%v: %w", found, err)
		}
		return tx.Set("k", []byte("final"), iqkvs.WriteOptions{})
	})
	if err != nil {
		t.Fatalf("the transaction failed: %v", err)
	}
	value, found, err := store.Get(ctx, "k")
	if err != nil || !found || string(value) != "final" {
		t.Errorf("after the transaction the key is %q (found=%v err=%v)", value, found, err)
	}
}

// TestTransactionIsSerialisable decides the isolation the descriptor declares.
//
// Two goroutines run the same read-modify-write over one key. Serialisability
// means the result is the same as running them one after the other, which for a
// counter means the total is the number of transactions that committed. A
// transaction that read at one moment and wrote without validating what it read
// would lose updates, and the total would be lower.
func TestTransactionIsSerialisable(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	ctx := t.Context()

	const (
		writers = 8
		each    = 10
	)
	if err := store.Set(ctx, "n", []byte("0")); err != nil {
		t.Fatal(err)
	}

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		failures []error
	)
	for range writers {
		wg.Go(func() {
			for range each {
				err := store.TxnWithOptions(ctx, iqkvs.TxnOptions{MaxAttempts: 100}, func(tx iqkvs.Tx) error {
					value, found, err := tx.Get("n")
					if err != nil {
						return err
					}
					if !found {
						return errors.New("the counter disappeared")
					}
					var n int
					if _, err := fmt.Sscanf(string(value), "%d", &n); err != nil {
						return err
					}
					return tx.Set("n", fmt.Appendf(nil, "%d", n+1), iqkvs.WriteOptions{})
				})
				if err != nil {
					mu.Lock()
					failures = append(failures, err)
					mu.Unlock()
				}
			}
		})
	}
	wg.Wait()
	for _, err := range failures {
		t.Errorf("a transaction failed: %v", err)
	}

	value, _, err := store.Get(ctx, "n")
	if err != nil {
		t.Fatal(err)
	}
	if string(value) != strconv.Itoa(writers*each) {
		t.Errorf("after %d serialised increments the counter is %q, so updates were lost", writers*each, value)
	}
}

// TestTransactionValidatesWhatItRead decides the compare list: a transaction
// that acted on a key it read must not commit if that key has changed.
func TestTransactionValidatesWhatItRead(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	ctx := t.Context()

	if err := store.Set(ctx, "guard", []byte("original")); err != nil {
		t.Fatal(err)
	}

	attempts := 0
	err := store.TxnWithOptions(ctx, iqkvs.TxnOptions{MaxAttempts: 3}, func(tx iqkvs.Tx) error {
		attempts++
		if _, _, err := tx.Get("guard"); err != nil {
			return err
		}
		if attempts == 1 {
			// Change the key the closure has just read, from outside the
			// transaction. The commit must not hold.
			if err := store.Set(ctx, "guard", []byte("changed")); err != nil {
				return err
			}
		}
		return tx.Set("result", []byte("v"), iqkvs.WriteOptions{})
	})
	if err != nil {
		t.Fatalf("the transaction failed rather than retrying: %v", err)
	}
	if attempts < 2 {
		t.Errorf("the transaction committed on its first attempt after the key it read had changed")
	}

	// And a key that keeps changing exhausts the attempts and reports a
	// conflict rather than looping.
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for n := 0; ; n++ {
			select {
			case <-stop:
				return
			default:
			}
			_ = store.Set(ctx, "busy", fmt.Appendf(nil, "%d", n))
		}
	}()
	err = store.TxnWithOptions(ctx, iqkvs.TxnOptions{MaxAttempts: 2}, func(tx iqkvs.Tx) error {
		if _, _, err := tx.Get("busy"); err != nil {
			return err
		}
		time.Sleep(20 * time.Millisecond)
		return tx.Set("busy-result", []byte("v"), iqkvs.WriteOptions{})
	})
	close(stop)
	<-done
	if err != nil && !errors.Is(err, iqkvs.ErrConflict) {
		t.Errorf("a transaction that ran out of attempts returned %v, want a conflict", err)
	}
}

// TestTransactionCommitsEverythingOrNothing decides that a failed closure
// leaves nothing behind.
func TestTransactionCommitsEverythingOrNothing(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	ctx := t.Context()

	sentinel := errors.New("deliberate")
	err := store.Txn(ctx, func(tx iqkvs.Tx) error {
		if err := tx.Set("a", []byte("1"), iqkvs.WriteOptions{}); err != nil {
			return err
		}
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("the transaction returned %v, want the closure's own error", err)
	}
	if _, found, _ := store.Get(ctx, "a"); found {
		t.Error("a failed transaction left a write behind")
	}
}

// TestTransactionRefusesNesting decides the rule of the portable interface, and
// records where the check can and cannot see.
func TestTransactionRefusesNesting(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	ctx := t.Context()

	err := store.Txn(ctx, func(tx iqkvs.Tx) error {
		inner, ok := tx.(interface{ Context() context.Context })
		if !ok {
			return errors.New("the transaction handle offers no context")
		}
		return store.Txn(inner.Context(), func(iqkvs.Tx) error { return nil })
	})
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("a nested transaction returned %v, want an argument error", err)
	}
}

// TestTransactionBeyondTheOperationLimit decides that a transaction larger than
// the cluster allows is refused with the limit named rather than sent.
func TestTransactionBeyondTheOperationLimit(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t, func(c *Config) { c.MaxTxnOps = 4 })
	ctx := t.Context()

	err := store.Txn(ctx, func(tx iqkvs.Tx) error {
		for i := range 10 {
			if err := tx.Set(fmt.Sprintf("k%d", i), []byte("v"), iqkvs.WriteOptions{}); err != nil {
				return err
			}
		}
		return nil
	})
	if !errors.Is(err, iqkvs.ErrBatchTooLarge) {
		t.Errorf("a transaction beyond the operation limit returned %v", err)
	}
	if n, err := store.Len(ctx); err != nil || n != 0 {
		t.Errorf("a refused transaction wrote %d entries (err=%v)", n, err)
	}
}

// TestTransactionCancelledBeforeCommit decides that a context cancelled before
// the commit aborts and returns the context's error.
func TestTransactionCancelledBeforeCommit(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)

	ctx, cancel := context.WithCancel(t.Context())
	err := store.Txn(ctx, func(tx iqkvs.Tx) error {
		if err := tx.Set("k", []byte("v"), iqkvs.WriteOptions{}); err != nil {
			return err
		}
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("a transaction cancelled before its commit returned %v", err)
	}
	if _, found, _ := store.Get(t.Context(), "k"); found {
		t.Error("a cancelled transaction wrote anyway")
	}
}

// TestTransactionPreservingAnExpiry decides that a transaction's preserving
// write means the same thing as the store's own.
//
// etcd refuses a write that keeps an absent key's expiry, and one etcd
// transaction has no branch per operation, so the non-transactional write makes
// the absent case the other branch of a transaction of its own and this one
// settles it by reading the key. The portable contract says a preserving write
// against an absent key is an ordinary write with no expiry, and a caller who
// went through Txn used to get the cluster's refusal instead.
func TestTransactionPreservingAnExpiry(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	ctx := t.Context()

	t.Run("AgainstAnAbsentKey", func(t *testing.T) {
		err := store.Txn(ctx, func(tx iqkvs.Tx) error {
			return tx.Set("absent", []byte("v"), iqkvs.WriteOptions{PreserveTTL: true})
		})
		if err != nil {
			t.Fatalf("a preserving write against an absent key inside a transaction: %v", err)
		}
		value, found, err := store.Get(ctx, "absent")
		if err != nil || !found || string(value) != "v" {
			t.Fatalf("the key it should have written: found=%v value=%q err=%v", found, value, err)
		}
		if info, err := store.Expiration(ctx, "absent"); err != nil || info.State != iqkvs.ExpirationPersistent {
			t.Errorf("the key it wrote is %v, want persistent: %v", info.State, err)
		}
	})

	t.Run("AgainstAKeyWithAnExpiry", func(t *testing.T) {
		if err := store.SetTTL(ctx, "expiring", []byte("v"), 30*time.Second); err != nil {
			t.Fatal(err)
		}
		err := store.Txn(ctx, func(tx iqkvs.Tx) error {
			return tx.Set("expiring", []byte("w"), iqkvs.WriteOptions{PreserveTTL: true})
		})
		if err != nil {
			t.Fatalf("a preserving write inside a transaction: %v", err)
		}
		info, err := store.Expiration(ctx, "expiring")
		if err != nil {
			t.Fatal(err)
		}
		if info.State != iqkvs.ExpirationScheduled {
			t.Errorf("the expiry the write was told to keep is %v, want scheduled", info.State)
		}
		value, _, err := store.Get(ctx, "expiring")
		if err != nil || string(value) != "w" {
			t.Errorf("the value it wrote is %q: %v", value, err)
		}
	})

	t.Run("TheKeyItReadIsInTheCompareList", func(t *testing.T) {
		// Reading the key is what tells the commit which of the two cases it
		// is in, and a read the commit did not pin would be an answer that
		// could be stale by the time the write applied. So the read joins the
		// compare list, and a key created by somebody else in between makes the
		// transaction retry rather than write with the wrong branch.
		first := true
		err := store.Txn(ctx, func(tx iqkvs.Tx) error {
			if err := tx.Set("racing", []byte("v"), iqkvs.WriteOptions{PreserveTTL: true}); err != nil {
				return err
			}
			if first {
				first = false
				return store.SetTTL(context.WithoutCancel(ctx), "racing", []byte("other"), 30*time.Second)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("the transaction: %v", err)
		}
		if first {
			t.Fatal("the closure ran once, so the read it made was never pinned")
		}
		if info, err := store.Expiration(ctx, "racing"); err != nil || info.State != iqkvs.ExpirationScheduled {
			t.Errorf("the second attempt saw the key that appeared under it as %v: %v", info.State, err)
		}
	})
}

// TestTransactionWithAnExpiry decides that a write inside a transaction carries
// the lease the strategy chose, like any other.
func TestTransactionWithAnExpiry(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	ctx := t.Context()

	err := store.Txn(ctx, func(tx iqkvs.Tx) error {
		return tx.Set("k", []byte("v"), iqkvs.WriteOptions{TTL: 30 * time.Second})
	})
	if err != nil {
		t.Fatalf("the transaction failed: %v", err)
	}
	info, err := store.Expiration(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}
	if info.State != iqkvs.ExpirationScheduled || info.Remaining < 30*time.Second {
		t.Errorf("a transaction's expiry left the key %v with %v remaining", info.State, info.Remaining)
	}
}
