package etcd

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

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

// TestADivisibleBatchSplitsOnThePublishedByteLimit decides that
// Limits.MaxBatchBytes means the same thing on both halves of the batch
// interface.
//
// Two values of exactly the published maximum are each a request this cluster
// accepts and together are a request it refuses. The divisible form must
// therefore send them as two, because it is allowed to split and the caller
// asked for both keys to be written; the indivisible form must refuse the same
// input by name, because one transaction is one request. A driver that chunked
// by count alone met the first case with the client library's own send-size
// guard, which reaches a caller as a capacity failure with a backoff on it, for
// a batch no amount of waiting would have made fit.
//
// The rule is exercised through the write path because that is where it can be
// reached: a deletion carries a key and no value, and a key this driver accepts
// is small enough that the operation limit splits such a batch long before its
// bytes do.
func TestADivisibleBatchSplitsOnThePublishedByteLimit(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	ctx := t.Context()

	limits := iqkvs.Inspect(store).Limits
	items := []iqkvs.SetItem{
		{Key: "a", Value: bytes.Repeat([]byte("x"), limits.MaxValueBytes)},
		{Key: "b", Value: bytes.Repeat([]byte("y"), limits.MaxValueBytes)},
	}

	if spans := store.writeChunks(len(items),
		func(i int) string { return items[i].Key },
		func(i int) int64 { return int64(len(items[i].Key) + len(items[i].Value)) }); len(spans) != 2 {
		t.Errorf("two items of the published maximum were put in %d chunks, want two", len(spans))
	}

	if err := store.SetMany(ctx, items); err != nil {
		t.Fatalf("a divisible batch beyond the published byte limit was refused: %v", err)
	}
	for _, item := range items {
		value, found, err := store.Get(ctx, item.Key)
		if err != nil || !found {
			t.Fatalf("%q is not in the store after the batch (found=%v err=%v)", item.Key, found, err)
		}
		if len(value) != len(item.Value) {
			t.Errorf("%q came back with %d bytes, want %d", item.Key, len(value), len(item.Value))
		}
	}

	err := store.AtomicSetMany(ctx, items)
	if !errors.Is(err, iqkvs.ErrBatchTooLarge) {
		t.Errorf("an indivisible batch beyond the published byte limit returned %v, want a refusal by name", err)
	}
	if errors.Is(err, iqkvs.ErrCapacity) {
		t.Errorf("the refusal is a capacity failure, which tells a caller to back off and try again: %v", err)
	}
}

// TestRepeatedKeysInABatch decides the cluster rule this driver has to work
// around: etcd refuses a transaction that writes one key twice.
func TestRepeatedKeysInABatch(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t)
	ctx := t.Context()

	// The divisible form splits at the repeat, so the last write stands.
	items := []iqkvs.SetItem{
		{Key: "k", Value: []byte("first")},
		{Key: "other", Value: []byte("v")},
		{Key: "k", Value: []byte("second")},
	}
	if err := store.SetMany(ctx, items); err != nil {
		t.Fatalf("a batch naming one key twice was refused: %v", err)
	}
	value, found, err := store.Get(ctx, "k")
	if err != nil || !found || string(value) != "second" {
		t.Errorf("after a batch naming one key twice the key is %q (found=%v err=%v)", value, found, err)
	}

	// The indivisible form cannot split, so it refuses and says why.
	if err := store.AtomicSetMany(ctx, items); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("an indivisible batch naming one key twice returned %v, want a refusal", err)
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

// TestBatchesWithExpiriesSharePooledLeases decides that a batch whose items
// share an expiry shares a lease under a pooled strategy, which is the case
// criterion 41's speed half is about.
func TestBatchesWithExpiriesSharePooledLeases(t *testing.T) {
	t.Parallel()
	store := newHarness().open(t, WithLeases(LeaseBucketed), func(c *Config) { c.LeaseBucket = time.Minute })
	ctx := t.Context()

	items := []iqkvs.SetItem{
		{Key: "a", Value: []byte("1"), TTL: 10 * time.Second},
		{Key: "b", Value: []byte("2"), TTL: 10 * time.Second},
		{Key: "c", Value: []byte("3"), TTL: 10 * time.Second},
	}
	if err := store.AtomicSetMany(ctx, items); err != nil {
		t.Fatalf("writing a batch with expiries: %v", err)
	}

	leases := map[int64]struct{}{}
	for _, item := range items {
		resp, err := store.Client().Get(ctx, store.native(item.Key))
		if err != nil {
			t.Fatal(err)
		}
		leases[resp.Kvs[0].Lease] = struct{}{}
	}
	if len(leases) != 1 {
		t.Errorf("a batch of three items with one expiry took %d leases", len(leases))
	}
}

// TestGetManyAppends holds the batch read to its contract: the results go
// after whatever the caller's slice already held, so that a caller collecting
// pages in one slice keeps the pages before. The positions a [iqkvs.BatchError]
// names stay the keys' own rather than the slice's.
func TestGetManyAppends(t *testing.T) {
	t.Parallel()
	for _, reads := range []BatchReadMode{BatchReadTransaction, BatchReadConcurrent} {
		for _, room := range []int{0, 8} {
			t.Run(fmt.Sprintf("%v/room%d", reads, room), func(t *testing.T) {
				t.Parallel()
				store := newHarness().open(t, WithBatchReads(reads))
				if err := store.Set(t.Context(), "a", []byte("1")); err != nil {
					t.Fatal(err)
				}
				dst := append(make([]iqkvs.GetResult, 0, 1+room), iqkvs.GetResult{Key: "before", Value: []byte("0"), Found: true})
				out, err := store.GetMany(t.Context(), []string{"a", "", "absent", "a"}, dst)
				var be *iqkvs.BatchError
				if !errors.As(err, &be) || len(be.Indexes) != 1 || be.Indexes[0] != 1 {
					t.Errorf("the error is %v, want a BatchError naming position 1", err)
				}
				if len(out) != 5 {
					t.Fatalf("GetMany returned %d results, want 5", len(out))
				}
				if out[0].Key != "before" || string(out[0].Value) != "0" || !out[0].Found {
					t.Error("the result the caller already had was lost")
				}
				for _, i := range []int{1, 4} {
					if out[i].Key != "a" || string(out[i].Value) != "1" || !out[i].Found {
						t.Errorf("result %d is not the key's that was asked for there", i)
					}
				}
				if !errors.Is(out[2].Err, iqkvs.ErrInvalidKey) || out[3].Err != nil || out[3].Found {
					t.Errorf("the refused and the absent key report %v and %v, %v", out[2].Err, out[3].Err, out[3].Found)
				}
			})
		}
	}
}
