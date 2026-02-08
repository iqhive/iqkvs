package etcd

import (
	"context"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	clientv3 "go.etcd.io/etcd/client/v3"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"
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

// TestBatchReadFormsDifferByMoreThanSpeed decides the fact criterion 42 turns on: the
// transaction form answers every key at one revision and the concurrent form
// does not.
//
// A benchmark comparing the two on latency alone cannot settle the default,
// because the two are not answering the same question, and this is the test
// that says so in code rather than in a record.
func TestBatchReadFormsDifferByMoreThanSpeed(t *testing.T) {
	t.Parallel()
	h := newHarness()
	ctx := t.Context()

	// A batch larger than one transaction, so that both forms take several
	// requests and the difference has somewhere to appear.
	const keys = 40
	names := make([]string, keys)
	for i := range names {
		names[i] = fmt.Sprintf("k%03d", i)
	}

	// Every key is written to the same generation in one indivisible batch, so
	// a reader that observed one moment sees one generation across all of them
	// and a reader that observed several can see two.
	writer := h.open(t)
	generation := func(n int) []byte { return fmt.Appendf(nil, "g%04d", n) }
	write := func(n int) error {
		items := make([]iqkvs.SetItem, len(names))
		for i, key := range names {
			items[i] = iqkvs.SetItem{Key: key, Value: generation(n)}
		}
		return writer.AtomicSetMany(ctx, items)
	}
	if err := write(0); err != nil {
		t.Fatal(err)
	}

	// Read through a store whose transaction limit is small, so that the batch
	// takes several requests and the difference between the two forms has
	// somewhere to appear.
	torn := func(store *Store, rounds int) (seen int, err error) {
		for range rounds {
			results, readErr := store.GetMany(ctx, names, nil)
			if readErr != nil {
				return seen, readErr
			}
			first := string(results[0].Value)
			for _, r := range results {
				if string(r.Value) != first {
					seen++
					break
				}
			}
		}
		return seen, nil
	}

	t.Run("TransactionFormIsOneRevision", func(t *testing.T) {
		store := h.openAt(t, writer.Prefix(), WithBatchReads(BatchReadTransaction), func(c *Config) { c.MaxTxnOps = 4 })
		stop := make(chan struct{})
		done := make(chan struct{})
		go func() {
			defer close(done)
			for n := 1; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				if err := write(n); err != nil {
					return
				}
			}
		}()
		seen, err := torn(store, 200)
		close(stop)
		<-done
		if err != nil {
			t.Fatalf("reading a batch: %v", err)
		}
		if seen != 0 {
			t.Errorf("the transaction form answered %d of 200 batches at more than one moment", seen)
		}
	})

	t.Run("ConcurrentFormIsNot", func(t *testing.T) {
		store := h.openAt(t, writer.Prefix(), WithBatchReads(BatchReadConcurrent), func(c *Config) { c.MaxTxnOps = 4 })
		stop := make(chan struct{})
		done := make(chan struct{})
		go func() {
			defer close(done)
			for n := 1; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				if err := write(n); err != nil {
					return
				}
			}
		}()
		seen, err := torn(store, 200)
		close(stop)
		<-done
		if err != nil {
			t.Fatalf("reading a batch: %v", err)
		}
		if seen == 0 {
			t.Skip("the concurrent form answered every batch at one moment here, which it is not obliged to do and which this machine was too quiet to disprove")
		}
		t.Logf("the concurrent form answered %d of 200 batches at more than one moment", seen)
	})

	t.Run("BothFormsAgreeWhenNothingIsChanging", func(t *testing.T) {
		for _, mode := range []BatchReadMode{BatchReadTransaction, BatchReadConcurrent} {
			store := h.open(t, WithBatchReads(mode), func(c *Config) { c.MaxTxnOps = 8 })
			for i, key := range names {
				if err := store.Set(ctx, key, fmt.Appendf(nil, "v%03d", i)); err != nil {
					t.Fatal(err)
				}
			}
			results, err := store.GetMany(ctx, names, nil)
			if err != nil {
				t.Fatalf("%s: %v", mode, err)
			}
			for i, r := range results {
				if r.Key != names[i] || !r.Found || string(r.Value) != fmt.Sprintf("v%03d", i) {
					t.Errorf("%s: result %d is %+v", mode, i, r)
				}
			}
		}
	})

	t.Run("TheDescriptorSaysWhichFormIsInForce", func(t *testing.T) {
		transaction := h.open(t, WithBatchReads(BatchReadTransaction))
		concurrent := h.open(t, WithBatchReads(BatchReadConcurrent))
		if got := iqkvs.Inspect(transaction).SupportFor(iqkvs.CapBatch); got != iqkvs.EmulatedStrong {
			t.Errorf("the transaction form reports %v", got)
		}
		if got := iqkvs.Inspect(concurrent).SupportFor(iqkvs.CapBatch); got != iqkvs.EmulatedWeak {
			t.Errorf("the concurrent form reports %v", got)
		}
	})
}

// TestBatchResultsAreAligned decides that results line up with the input,
// including a key the caller named twice.
func TestBatchResultsAreAligned(t *testing.T) {
	t.Parallel()
	h := newHarness()
	ctx := t.Context()

	for _, mode := range []BatchReadMode{BatchReadTransaction, BatchReadConcurrent} {
		t.Run(string(mode), func(t *testing.T) {
			store := h.open(t, WithBatchReads(mode))
			if err := store.Set(ctx, "a", []byte("A")); err != nil {
				t.Fatal(err)
			}
			keys := []string{"a", "missing", "a", "", "a"}
			results, err := store.GetMany(ctx, keys, nil)
			if err == nil {
				t.Fatal("a batch containing an invalid key reported no error")
			}
			var batchErr *iqkvs.BatchError
			if !errors.As(err, &batchErr) {
				t.Fatalf("the failure is not a *BatchError: %v", err)
			}
			if !slices.Equal(batchErr.Indexes, []int{3}) {
				t.Errorf("the batch error names positions %v, want just the empty key's", batchErr.Indexes)
			}
			if !batchErr.Partial {
				t.Error("a batch where most keys succeeded is not reported as partial")
			}

			for i, want := range []struct {
				found bool
				value string
			}{{true, "A"}, {false, ""}, {true, "A"}, {false, ""}, {true, "A"}} {
				if results[i].Key != keys[i] {
					t.Errorf("result %d is for %q, want %q", i, results[i].Key, keys[i])
				}
				if results[i].Found != want.found || string(results[i].Value) != want.value {
					t.Errorf("result %d is %+v", i, results[i])
				}
			}

			// The repeated key's results are separate buffers, because the
			// bytes belong to the caller.
			if len(results[0].Value) > 0 {
				results[0].Value[0] = 'X'
				if string(results[2].Value) != "A" {
					t.Error("two results for one key share a buffer, so a caller who modifies one modifies the other")
				}
			}
		})
	}
}

// TestDivisibleBatchesSplitAndIndivisibleOnesRefuse decides the rule that
// splitting an atomic batch destroys the property it was asked for.
func TestDivisibleBatchesSplitAndIndivisibleOnesRefuse(t *testing.T) {
	t.Parallel()
	h := newHarness()
	ctx := t.Context()
	store := h.open(t, func(c *Config) { c.MaxTxnOps = 8 })

	items := make([]iqkvs.SetItem, 30)
	keys := make([]string, 30)
	for i := range items {
		keys[i] = fmt.Sprintf("k%03d", i)
		items[i] = iqkvs.SetItem{Key: keys[i], Value: []byte("v")}
	}

	if err := store.SetMany(ctx, items); err != nil {
		t.Fatalf("a divisible batch larger than one transaction was refused: %v", err)
	}
	if n, err := store.Len(ctx); err != nil || n != 30 {
		t.Errorf("after a split batch the store holds %d entries (err=%v)", n, err)
	}

	if err := store.AtomicSetMany(ctx, items); !errors.Is(err, iqkvs.ErrBatchTooLarge) {
		t.Errorf("an indivisible batch beyond the transaction limit returned %v, want a refusal", err)
	}
	if err := store.AtomicDeleteMany(ctx, keys); !errors.Is(err, iqkvs.ErrBatchTooLarge) {
		t.Errorf("an indivisible delete beyond the transaction limit returned %v, want a refusal", err)
	}

	if err := store.DeleteMany(ctx, keys); err != nil {
		t.Fatalf("a divisible delete larger than one transaction was refused: %v", err)
	}
	if n, err := store.Len(ctx); err != nil || n != 0 {
		t.Errorf("after a split delete the store holds %d entries (err=%v)", n, err)
	}
}

// TestAtomicBatchIsIndivisible decides that an atomic batch either applies
// entirely or not at all, which is the property the refusals above protect.
func TestAtomicBatchIsIndivisible(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	ctx := t.Context()

	items := []iqkvs.SetItem{
		{Key: "a", Value: []byte("1")},
		{Key: "b", Value: []byte("2")},
		{Key: "c", Value: []byte("3")},
	}
	if err := store.AtomicSetMany(ctx, items); err != nil {
		t.Fatalf("writing an indivisible batch: %v", err)
	}
	for _, item := range items {
		if _, found, _ := store.Get(ctx, item.Key); !found {
			t.Errorf("%q was not written", item.Key)
		}
	}

	// One oversized value refuses the whole batch before anything is sent.
	items[1].Value = make([]byte, iqkvs.Inspect(store).Limits.MaxValueBytes+1)
	if err := store.AtomicSetMany(ctx, items); !errors.Is(err, iqkvs.ErrValueTooLarge) {
		t.Errorf("a batch with an oversized value returned %v", err)
	}

	if err := store.AtomicDeleteMany(ctx, []string{"a", "b", "c"}); err != nil {
		t.Fatalf("deleting an indivisible batch: %v", err)
	}
	if n, err := store.Len(ctx); err != nil || n != 0 {
		t.Errorf("after an indivisible delete the store holds %d entries (err=%v)", n, err)
	}
}

// expiryWait is how long a test waits past an expiry before deciding the key
// has gone.
//
// A lease is a whole number of seconds, this driver adds a margin of one more,
// and the cluster revokes expired leases on a timer of its own rather than at
// the instant they expire. Waiting less than this is a flake on a busy machine
// and waiting much more is minutes across a package.
const expiryWait = 5 * time.Second

// shortTTL is the smallest expiry worth asking for here.
const shortTTL = time.Second

// TestExpiry decides what the conformance suite cannot.
//
// The suite asks its expiry questions with a minute-long expiry, and a store
// with no controllable clock skips them against the contract's own bound rather
// than waiting a minute nine times. A cluster's clock cannot be injected, so
// the questions are asked here instead, at expiries a test can afford, and the
// answers are the same answers.
func TestExpiry(t *testing.T) {
	t.Parallel()
	h := newHarness()

	t.Run("ValueExpires", func(t *testing.T) {
		t.Parallel()
		store := h.open(t)
		ctx := t.Context()

		if err := store.SetTTL(ctx, "k", []byte("v"), shortTTL); err != nil {
			t.Fatalf("writing with an expiry: %v", err)
		}
		if _, found, err := store.Get(ctx, "k"); err != nil || !found {
			t.Fatalf("the key was gone before its expiry: found=%v err=%v", found, err)
		}
		time.Sleep(expiryWait)
		if _, found, err := store.Get(ctx, "k"); err != nil || found {
			t.Errorf("the key outlived its expiry: found=%v err=%v", found, err)
		}
	})

	t.Run("ExpiryNeverArrivesEarly", func(t *testing.T) {
		t.Parallel()
		store := h.open(t)
		ctx := t.Context()

		// The whole of criterion 41's correctness half, end to end: whatever the
		// strategy, the key is still there for as long as the caller asked.
		written := time.Now()
		if err := store.SetTTL(ctx, "k", []byte("v"), 3*time.Second); err != nil {
			t.Fatalf("writing with an expiry: %v", err)
		}
		for time.Since(written) < 3*time.Second {
			if _, found, err := store.Get(ctx, "k"); err != nil || !found {
				t.Fatalf("the key went %v after a three second expiry was asked for: found=%v err=%v",
					time.Since(written), found, err)
			}
			time.Sleep(200 * time.Millisecond)
		}
	})

	t.Run("PersistentWriteClearsAnExpiry", func(t *testing.T) {
		t.Parallel()
		store := h.open(t)
		ctx := t.Context()

		if err := store.SetTTL(ctx, "k", []byte("v"), shortTTL); err != nil {
			t.Fatalf("writing with an expiry: %v", err)
		}
		if err := store.Set(ctx, "k", []byte("w")); err != nil {
			t.Fatalf("writing without one: %v", err)
		}
		info, err := store.Expiration(ctx, "k")
		if err != nil {
			t.Fatalf("reading the expiry: %v", err)
		}
		if info.State != iqkvs.ExpirationPersistent {
			t.Errorf("a persistent write left the key %v, want persistent", info.State)
		}
		time.Sleep(expiryWait)
		if _, found, _ := store.Get(ctx, "k"); !found {
			t.Error("a persistent write did not clear the expiry the key had")
		}
	})

	t.Run("PreserveTTLKeepsIt", func(t *testing.T) {
		t.Parallel()
		store := h.open(t)
		ctx := t.Context()

		if err := store.SetTTL(ctx, "k", []byte("v"), 30*time.Second); err != nil {
			t.Fatalf("writing with an expiry: %v", err)
		}
		swapped, err := store.Replace(ctx, "k", []byte("w"), iqkvs.WriteOptions{PreserveTTL: true})
		if err != nil || !swapped {
			t.Fatalf("replacing while preserving the expiry: swapped=%v err=%v", swapped, err)
		}
		info, err := store.Expiration(ctx, "k")
		if err != nil {
			t.Fatalf("reading the expiry: %v", err)
		}
		if info.State != iqkvs.ExpirationScheduled {
			t.Errorf("a preserving write left the key %v, want scheduled", info.State)
		}
	})

	t.Run("PreserveTTLOnAConditionalCreateWritesWithoutOne", func(t *testing.T) {
		t.Parallel()
		store := h.open(t)
		ctx := t.Context()

		// A zero version is the caller saying they expect the key not to exist,
		// so a compare-and-swap carrying one is a create and has no expiry to
		// preserve. Asking the cluster to keep an absent key's lease is a
		// request it refuses outright, which reached the caller as a failed
		// write where the contract says an ordinary one.
		created, _, err := store.CompareAndSwap(ctx, "k", iqkvs.Version{}, []byte("v"),
			iqkvs.WriteOptions{PreserveTTL: true})
		if err != nil || !created {
			t.Fatalf("a preserving compare-and-swap against an absent key: created=%v err=%v", created, err)
		}
		info, err := store.Expiration(ctx, "k")
		if err != nil {
			t.Fatal(err)
		}
		if info.State != iqkvs.ExpirationPersistent {
			t.Errorf("the key it created is %v, want persistent", info.State)
		}

		// And the same call against a key that is there keeps the expiry it
		// had, which is the half that was already right.
		if err := store.SetTTL(ctx, "e", []byte("v"), 30*time.Second); err != nil {
			t.Fatal(err)
		}
		read, found, err := store.GetVersioned(ctx, "e")
		if err != nil || !found {
			t.Fatalf("reading the version back: found=%v err=%v", found, err)
		}
		swapped, _, err := store.CompareAndSwap(ctx, "e", read.Version, []byte("w"),
			iqkvs.WriteOptions{PreserveTTL: true})
		if err != nil || !swapped {
			t.Fatalf("a preserving compare-and-swap against a key with an expiry: swapped=%v err=%v", swapped, err)
		}
		if info, err := store.Expiration(ctx, "e"); err != nil || info.State != iqkvs.ExpirationScheduled {
			t.Errorf("the expiry was not kept: %v err=%v", info.State, err)
		}
	})

	t.Run("PreserveTTLAgainstAnAbsentKeyWritesWithoutOne", func(t *testing.T) {
		t.Parallel()
		store := h.open(t)
		ctx := t.Context()

		// This is the compatibility notes fact the mapping refuses to assume: etcd
		// refuses an ignore-lease write against a key that does not exist, so
		// the driver makes the absent case the other branch of one
		// transaction. The check is that the caller sees an ordinary write
		// rather than the cluster's refusal.
		if err := store.Set(ctx, "k", []byte("v")); err != nil {
			t.Fatal(err)
		}
		if err := store.Delete(ctx, "k"); err != nil {
			t.Fatal(err)
		}
		if err := store.SetWithOptions(ctx, "k", []byte("v"), iqkvs.WriteOptions{PreserveTTL: true}); err != nil {
			t.Fatalf("a preserving write against an absent key failed: %v", err)
		}
		info, err := store.Expiration(ctx, "k")
		if err != nil {
			t.Fatal(err)
		}
		if info.State != iqkvs.ExpirationPersistent {
			t.Errorf("the key is %v, want persistent", info.State)
		}
	})

	t.Run("TouchSetsANewExpiry", func(t *testing.T) {
		t.Parallel()
		store := h.open(t)
		ctx := t.Context()

		if err := store.Set(ctx, "k", []byte("v")); err != nil {
			t.Fatal(err)
		}
		found, err := store.Touch(ctx, "k", 30*time.Second)
		if err != nil || !found {
			t.Fatalf("touching: found=%v err=%v", found, err)
		}
		info, err := store.Expiration(ctx, "k")
		if err != nil {
			t.Fatal(err)
		}
		if info.State != iqkvs.ExpirationScheduled || info.Remaining <= 0 {
			t.Errorf("after a touch the key is %v with %v left", info.State, info.Remaining)
		}
		if _, found, err := store.Get(ctx, "k"); err != nil || !found {
			t.Errorf("a touch lost the value: found=%v err=%v", found, err)
		}

		persisted, err := store.Persist(ctx, "k")
		if err != nil || !persisted {
			t.Fatalf("persisting: found=%v err=%v", persisted, err)
		}
		info, err = store.Expiration(ctx, "k")
		if err != nil {
			t.Fatal(err)
		}
		if info.State != iqkvs.ExpirationPersistent {
			t.Errorf("after persisting the key is %v, want persistent", info.State)
		}
	})

	t.Run("IncrementExpiryAppliesOnlyOnCreation", func(t *testing.T) {
		t.Parallel()
		store := h.open(t)
		ctx := t.Context()

		if _, err := store.Increment(ctx, "n", 1, shortTTL); err != nil {
			t.Fatalf("creating a counter with an expiry: %v", err)
		}
		if _, err := store.Increment(ctx, "n", 1, time.Hour); err != nil {
			t.Fatalf("incrementing an existing counter: %v", err)
		}
		// The second call named an hour and the key was already there, so the
		// expiry it named must have been ignored and the key must go when the
		// first one said.
		time.Sleep(expiryWait)
		if _, found, _ := store.Get(ctx, "n"); found {
			t.Error("an increment against an existing key replaced the expiry it was created with")
		}
	})

	t.Run("ALeaseIsNeverShorterThanAsked", func(t *testing.T) {
		t.Parallel()
		store := h.open(t)
		ctx := t.Context()

		for _, ttl := range []time.Duration{time.Second, 1500 * time.Millisecond, 4 * time.Second, 7 * time.Second} {
			if err := store.SetTTL(ctx, "k", []byte("v"), ttl); err != nil {
				t.Fatalf("writing with %v: %v", ttl, err)
			}
			info, err := store.Expiration(ctx, "k")
			if err != nil {
				t.Fatal(err)
			}
			// The cluster's own answer about the lease it granted, not this
			// process's arithmetic about when the write happened.
			if info.Remaining < ttl {
				t.Errorf("an expiry of %v produced a lease with %v left, which is shorter than was asked for", ttl, info.Remaining)
			}
		}
	})
}

// TestExpiryZeroIsRefused decides the interface's rule that a zero expiry is a
// mistake rather than a request for none.
func TestExpiryZeroIsRefused(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	ctx := t.Context()

	for name, err := range map[string]error{
		"SetTTL":      store.SetTTL(ctx, "k", []byte("v"), 0),
		"Touch":       firstError(store.Touch(ctx, "k", 0)),
		"GetAndTouch": secondError(store.GetAndTouch(ctx, "k", 0)),
	} {
		if !errors.Is(err, iqkvs.ErrInvalidTTL) {
			t.Errorf("%s with a zero expiry returned %v, want an invalid expiry", name, err)
		}
	}
}

// TestConditionalAndVersions decides the mapping's transactional half: a
// conditional write is a transaction on the key's version and a
// compare-and-swap is one on its modification revision.
func TestConditionalAndVersions(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	ctx := t.Context()

	created, err := store.Create(ctx, "k", []byte("one"), iqkvs.WriteOptions{})
	if err != nil || !created {
		t.Fatalf("creating: created=%v err=%v", created, err)
	}
	again, err := store.Create(ctx, "k", []byte("two"), iqkvs.WriteOptions{})
	if err != nil || again {
		t.Fatalf("creating twice: created=%v err=%v", again, err)
	}

	vv, found, err := store.GetVersioned(ctx, "k")
	if err != nil || !found {
		t.Fatalf("reading with a version: found=%v err=%v", found, err)
	}
	revision, found, err := store.Revision(ctx, "k")
	if err != nil || !found {
		t.Fatalf("reading the numeric version: found=%v err=%v", found, err)
	}
	if got := versionOf(int64(revision)); !got.Equal(vv.Version) {
		t.Errorf("the numeric version and the opaque one disagree: %v against %v", got, vv.Version)
	}

	swapped, next, err := store.CompareAndSwap(ctx, "k", vv.Version, []byte("three"), iqkvs.WriteOptions{})
	if err != nil || !swapped {
		t.Fatalf("swapping on the version just read: swapped=%v err=%v", swapped, err)
	}
	if next.Equal(vv.Version) {
		t.Error("the version did not change across a write")
	}

	stale, _, err := store.CompareAndSwap(ctx, "k", vv.Version, []byte("four"), iqkvs.WriteOptions{})
	if err != nil || stale {
		t.Fatalf("swapping on a stale version: swapped=%v err=%v", stale, err)
	}

	deleted, err := store.CompareAndDelete(ctx, "k", vv.Version)
	if err != nil || deleted {
		t.Fatalf("deleting on a stale version: deleted=%v err=%v", deleted, err)
	}
	deleted, err = store.CompareAndDelete(ctx, "k", next)
	if err != nil || !deleted {
		t.Fatalf("deleting on the current version: deleted=%v err=%v", deleted, err)
	}

	// A version from another store's driver is refused rather than
	// misinterpreted.
	_, _, err = store.CompareAndSwap(ctx, "k", iqkvs.Version{Driver: "somebody-else", Token: []byte("xx")}, []byte("v"), iqkvs.WriteOptions{})
	if !errors.Is(err, iqkvs.ErrInvalidVersion) {
		t.Errorf("a foreign version returned %v, want an invalid version", err)
	}
}

// TestSwapReturnsThePreviousValue decides that Swap is one request rather than a
// read and a write with a window between them.
func TestSwapReturnsThePreviousValue(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	ctx := t.Context()

	prev, found, err := store.Swap(ctx, "k", []byte("one"), iqkvs.WriteOptions{})
	if err != nil || found || prev != nil {
		t.Fatalf("swapping into an absent key: prev=%q found=%v err=%v", prev, found, err)
	}
	prev, found, err = store.Swap(ctx, "k", []byte("two"), iqkvs.WriteOptions{})
	if err != nil || !found || string(prev) != "one" {
		t.Fatalf("swapping: prev=%q found=%v err=%v", prev, found, err)
	}
}

// TestIncrementRefusesWhatIsNotACounter decides that a value in another
// encoding is an error rather than a silent reset.
func TestIncrementRefusesWhatIsNotACounter(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	ctx := t.Context()

	if err := store.Set(ctx, "n", []byte("not a number")); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Increment(ctx, "n", 1, 0); !errors.Is(err, iqkvs.ErrNotAnInteger) {
		t.Errorf("incrementing a value that is not a counter returned %v", err)
	}
	if err := store.Set(ctx, "n", []byte("9223372036854775807")); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Increment(ctx, "n", 1, 0); !errors.Is(err, iqkvs.ErrOverflow) {
		t.Errorf("overflowing a counter returned %v", err)
	}
}

// TestClearScoping decides the rule the design does not make: a store
// whose scope is the cluster's whole keyspace may not clear it.
func TestClearScoping(t *testing.T) {
	t.Parallel()
	h := newHarness()
	ctx := t.Context()

	t.Run("APrefixedStoreClearsItsOwnScope", func(t *testing.T) {
		store := h.open(t)
		if err := store.Set(ctx, "k", []byte("v")); err != nil {
			t.Fatal(err)
		}
		if err := store.Clear(ctx); err != nil {
			t.Fatalf("clearing a scope of its own: %v", err)
		}
		if n, err := store.Len(ctx); err != nil || n != 0 {
			t.Errorf("after a clear the store holds %d entries (err=%v)", n, err)
		}
		if !iqkvs.Inspect(store).Capabilities.Has(iqkvs.CapClear) {
			t.Error("a store that can clear does not advertise it")
		}
	})

	t.Run("AStoreWithNoPrefixRefuses", func(t *testing.T) {
		cfg := h.config()
		cfg.Prefix = ""
		store, err := Open(ctx, cfg)
		if err != nil {
			t.Fatalf("opening: %v", err)
		}
		defer func() { _ = store.Close() }()

		if err := store.Clear(ctx); !errors.Is(err, iqkvs.ErrUnsupported) {
			t.Errorf("clearing the cluster's whole keyspace returned %v, want unsupported", err)
		}
		if iqkvs.Inspect(store).Capabilities.Has(iqkvs.CapClear) {
			t.Error("a store that refuses to clear still advertises the capability")
		}
		if _, offered := iqkvs.FeaturesOf(store).Clearer(); offered {
			t.Error("a store that refuses to clear still offers the interface")
		}
		if err := iqkvs.CheckDescriptorConsistency(store); err != nil {
			t.Errorf("the three views disagree: %v", err)
		}
	})

	t.Run("AllowFlushIsTheOptIn", func(t *testing.T) {
		cfg := h.config()
		prefix := cfg.Prefix
		cfg.Prefix = ""
		cfg.AllowFlush = true
		store, err := Open(ctx, cfg)
		if err != nil {
			t.Fatalf("opening: %v", err)
		}
		defer func() { _ = store.Close() }()

		if err := store.Set(ctx, prefix+"only-this-one", []byte("v")); err != nil {
			t.Fatal(err)
		}
		if !iqkvs.Inspect(store).Capabilities.Has(iqkvs.CapClear) {
			t.Error("the opt-in did not advertise the capability")
		}
		if _, offered := iqkvs.FeaturesOf(store).Clearer(); !offered {
			t.Error("the opt-in did not offer the interface")
		}
	})
}

// TestExistsTransfersNoValue decides that Exists is a count rather than a read
// whose value is discarded, which is the sort of claim a mapping document makes
// and nobody checks.
func TestExistsTransfersNoValue(t *testing.T) {
	t.Parallel()
	h := newHarness()
	store := h.open(t)
	ctx := t.Context()

	if err := store.Set(ctx, "k", []byte("a value long enough to notice")); err != nil {
		t.Fatal(err)
	}
	// The check is on the request rather than on the answer: a count-only range
	// asks the cluster for no keys and no values, and the client's own view of
	// what it sent is the only place that is visible without a proxy.
	resp, err := store.Client().Get(ctx, store.native("k"), clientv3.WithCountOnly())
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Kvs) != 0 {
		t.Errorf("a count-only range returned %d entries", len(resp.Kvs))
	}
	if resp.Count != 1 {
		t.Errorf("a count-only range counted %d, want 1", resp.Count)
	}
	if found, err := store.Exists(ctx, "k"); err != nil || !found {
		t.Errorf("Exists said found=%v err=%v", found, err)
	}
}

// firstError returns the error of a (bool, error) pair, for a table of calls
// whose shapes differ.
func firstError(_ bool, err error) error { return err }

// secondError returns the error of a (value, bool, error) triple.
func secondError(_ []byte, _ bool, err error) error { return err }
