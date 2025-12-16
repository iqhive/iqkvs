package redis

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
)

// TestNothingIsSentForARefusedCall counts the commands the server received.
//
// Three clauses of this checkpoint can be decided only by the server's own
// record of what arrived, because from the caller's side a refusal before the
// round trip and a refusal after it look the same. The record is what says the
// validation happened here: an over-long key, an over-large value and a call
// whose context was already cancelled each produce an error with nothing on the
// wire.
func TestNothingIsSentForARefusedCall(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	h.warm(t, store)
	limits := store.Descriptor().Limits

	cancelled, cancel := context.WithCancel(t.Context())
	cancel()

	for _, row := range []struct {
		name     string
		call     func() error
		sentinel error
	}{
		{
			name:     "KeyBeyondThePublishedLimit",
			call:     func() error { return store.Set(t.Context(), strings.Repeat("k", limits.MaxKeyBytes+1), []byte("v")) },
			sentinel: iqkvs.ErrKeyTooLarge,
		},
		{
			name:     "EmptyKey",
			call:     func() error { return store.Set(t.Context(), "", []byte("v")) },
			sentinel: iqkvs.ErrInvalidKey,
		},
		{
			name:     "ValueBeyondThePublishedLimit",
			call:     func() error { return store.Set(t.Context(), "k", make([]byte, limits.MaxValueBytes+1)) },
			sentinel: iqkvs.ErrValueTooLarge,
		},
		{
			name:     "ExpiryOfZero",
			call:     func() error { return store.SetTTL(t.Context(), "k", []byte("v"), 0) },
			sentinel: iqkvs.ErrInvalidTTL,
		},
		{
			name:     "ContextAlreadyCancelled",
			call:     func() error { return store.Set(cancelled, "k", []byte("v")) },
			sentinel: context.Canceled,
		},
		{
			name: "BatchWithOneBadItem",
			call: func() error {
				return store.SetMany(t.Context(), []iqkvs.SetItem{
					{Key: "good", Value: []byte("v")},
					{Key: strings.Repeat("k", limits.MaxKeyBytes+1), Value: []byte("v")},
				})
			},
			sentinel: iqkvs.ErrKeyTooLarge,
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			before := h.server.Server().TotalCommands()
			err := row.call()
			after := h.server.Server().TotalCommands()

			if !errors.Is(err, row.sentinel) {
				t.Fatalf("the call returned %v, want %v", err, row.sentinel)
			}
			if after != before {
				t.Errorf("the server received %d command(s) for a call that was refused here", after-before)
			}
		})
	}
}

// TestARefusedCommandIsIssuedOnce is the evidence that this driver adds no
// retry of its own.
//
// Nothing in this repository retries on the caller's behalf. The retry class in
// the error says whether a retry could help and the decision is the caller's,
// because a driver that retried a write nobody could tell had been applied
// would duplicate it. A counter over a value that is not a number is a refusal
// the server produces reliably, so it is what the count is taken over.
func TestARefusedCommandIsIssuedOnce(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	h.warm(t, store)
	ctx := t.Context()

	if err := store.Set(ctx, "counter", []byte("not a number")); err != nil {
		t.Fatal(err)
	}

	before := h.server.Server().TotalCommands()
	_, err := store.Increment(ctx, "counter", 1, 0)
	after := h.server.Server().TotalCommands()

	if !errors.Is(err, iqkvs.ErrNotAnInteger) {
		t.Fatalf("incrementing a value that is not a number returned %v", err)
	}
	if issued := after - before; issued != 1 {
		t.Errorf("a refused increment cost %d commands; this driver issues one and reports the refusal", issued)
	}
	if iqkvs.IsRetryable(err) {
		t.Error("the refusal is marked retryable, so middleware above will send it again")
	}
	if value, _, _ := store.Get(ctx, "counter"); string(value) != "not a number" {
		t.Errorf("the value became %q after a refused increment", value)
	}
}

// TestOperationsCostTheRequestsTheMappingStates pins what the mapping document
// says each operation becomes, at the only place the claim is checkable without
// a container.
//
// Section 3 budgets a remote adapter in round trips, so the number of
// requests an operation costs is part of its mapping rather than a detail of
// it. These are the operations whose count is part of the claim: a read is one
// command, an existence check is one command rather than a read whose value is
// thrown away, and a batch of ten keys is one request rather than ten.
//
// Two of them cost more than one, and both are here because a cost that is not
// counted is a cost that grows. Persist sends its existence check with the
// command rather than after it, so the two travel together. Increment carrying
// an expiry against a key that already exists is the one operation in this
// driver that puts two requests on the wire one after the other: what the first
// answered is what decides whether the second is needed, so they cannot be
// pipelined, and the alternative arrangement gives a permanent key an expiry.
func TestOperationsCostTheRequestsTheMappingStates(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	h.warm(t, store)
	ctx := t.Context()

	keys := []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j"}
	for _, key := range keys {
		if err := store.Set(ctx, key, []byte(key)); err != nil {
			t.Fatal(err)
		}
	}

	for _, row := range []struct {
		name string
		call func()
		want int
	}{
		{"Get", func() { _, _, _ = store.Get(ctx, "a") }, 1},
		{"Exists", func() { _, _ = store.Exists(ctx, "a") }, 1},
		{"Set", func() { _ = store.Set(ctx, "a", []byte("v")) }, 1},
		{"Delete", func() { _ = store.Delete(ctx, "zz") }, 1},
		{"Swap", func() { _, _, _ = store.Swap(ctx, "a", []byte("v"), iqkvs.WriteOptions{}) }, 1},
		{"GetManyOfTen", func() { _, _ = store.GetMany(ctx, keys, nil) }, 1},
		{"SetManyOfTen", func() {
			items := make([]iqkvs.SetItem, len(keys))
			for i, key := range keys {
				items[i] = iqkvs.SetItem{Key: key, Value: []byte(key)}
			}
			_ = store.SetMany(ctx, items)
		}, 1},
		{"DeleteManyOfTen", func() { _ = store.DeleteMany(ctx, keys) }, 1},
		// Persist answers a question PERSIST alone cannot, so it sends the
		// existence check with it rather than after it.
		{"Persist", func() { _, _ = store.Persist(ctx, "a") }, 2},
		{"IncrementWithNoExpiry", func() { _, _ = store.Increment(ctx, "counter", 1, 0) }, 1},
		// The conditional write both creates the counter and gives it its
		// expiry, so a counter this call created costs one request.
		{"IncrementCreatingWithAnExpiry", func() { _, _ = store.Increment(ctx, "fresh-counter", 1, time.Minute) }, 1},
		// And a counter that was already there costs the conditional write that
		// did not apply, and then the increment.
		{"IncrementWithAnExpiryOnAnExistingKey", func() { _, _ = store.Increment(ctx, "fresh-counter", 1, time.Minute) }, 2},
	} {
		t.Run(row.name, func(t *testing.T) {
			before := h.server.Server().TotalCommands()
			row.call()
			if issued := h.server.Server().TotalCommands() - before; issued != row.want {
				t.Errorf("%s cost %d commands, want %d", row.name, issued, row.want)
			}
		})
	}
}
