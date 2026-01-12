package goredis

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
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
			name:     "NegativeExpiry",
			call:     func() error { return store.SetTTL(t.Context(), "k", []byte("v"), -time.Second) },
			sentinel: iqkvs.ErrInvalidTTL,
		},
		{
			name:     "ContextAlreadyCancelled",
			call:     func() error { return store.Set(cancelled, "k", []byte("v")) },
			sentinel: context.Canceled,
		},
		{
			name: "ContextAlreadyCancelledOnARead",
			call: func() error {
				_, _, err := store.Get(cancelled, "k")
				return err
			},
			sentinel: context.Canceled,
		},
		{
			name: "ContextAlreadyCancelledOnABatch",
			call: func() error {
				_, err := store.GetMany(cancelled, []string{"a", "b"}, nil)
				return err
			},
			sentinel: context.Canceled,
		},
		{
			name: "OneKeyOfABatchBeyondTheLimit",
			call: func() error {
				return store.DeleteMany(t.Context(), []string{"fine", strings.Repeat("k", limits.MaxKeyBytes+1)})
			},
			sentinel: iqkvs.ErrKeyTooLarge,
		},
		{
			name: "AnEnumerationWithAnOptionThisBackendCannotHonour",
			call: func() error {
				for _, err := range store.Keys(t.Context(), iqkvs.ScanOptions{Direction: iqkvs.Reverse, Limit: 1}) {
					if err != nil {
						return err
					}
				}
				return nil
			},
			sentinel: iqkvs.ErrUnsupported,
		},
		{
			name:     "AnIndivisibleBatchThatCannotBeIndivisible",
			call:     func() error { return clusterStore(t, h).AtomicDeleteMany(t.Context(), []string{"a", "b"}) },
			sentinel: iqkvs.ErrInvalidArgument,
		},
		{
			name:     "AFlushNobodyPermitted",
			call:     func() error { return store.FlushDB(t.Context()) },
			sentinel: iqkvs.ErrInvalidArgument,
		},
		{
			name:     "APrefixDeleteOfTheWholeDatabase",
			call:     func() error { return store.DeletePrefix(t.Context(), "") },
			sentinel: iqkvs.ErrInvalidArgument,
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			rec := h.record(t)
			err := row.call()
			if err == nil {
				t.Fatal("the call was refused by nothing")
			}
			if !errors.Is(err, row.sentinel) {
				t.Errorf("the refusal is %v, which is not %v", err, row.sentinel)
			}
			if sent := rec.take(); len(sent) != 0 {
				t.Errorf("a refused call put %d command(s) on the wire: %v", len(sent), sent)
			}
		})
	}
}

// clusterStore is a store that believes it is talking to a cluster, which is
// what makes the cross-slot rule apply.
//
// The server behind it is the same single in-process Redis, because what is
// being decided is the refusal this driver makes before it builds a command
// rather than anything the server does. A real cluster decides the other half,
// and that half is owed.
func clusterStore(tb testing.TB, h *harness) *Store {
	tb.Helper()
	cfg := h.config()
	cfg.Cluster = true
	store := &Store{cfg: driverutil.KeepConfig(cfg.normalise())}
	store.desc = store.describe()
	return store
}

// TestARefusedCallLeavesTheKeyspaceAlone is the other half of the record.
//
// Counting the commands says nothing arrived. This says the call also changed
// nothing that a later reader could see, which is the property a caller
// actually depends on: a batch refused for one bad key must not have written
// the good ones.
func TestARefusedCallLeavesTheKeyspaceAlone(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	ctx := t.Context()
	limits := store.Descriptor().Limits

	items := []iqkvs.SetItem{
		{Key: "good", Value: []byte("v")},
		{Key: strings.Repeat("k", limits.MaxKeyBytes+1), Value: []byte("v")},
	}
	if err := store.SetMany(ctx, items); !errors.Is(err, iqkvs.ErrKeyTooLarge) {
		t.Fatalf("a batch with an over-long key was refused with %v", err)
	}
	if _, found, err := store.Get(ctx, "good"); err != nil || found {
		t.Errorf("a batch refused whole wrote one of its items: found=%v err=%v", found, err)
	}
}
