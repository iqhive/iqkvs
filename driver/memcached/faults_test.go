package memcached

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
)

// TestFaultClassification runs the store-surface half of the driver report's eighth
// item over every protocol.
//
// It decides the classification rather than the outcome: each row injects its
// own sentinel and states what the error model licenses, which is whether the
// failure is ambiguous, whether it is retryable, that it arrives as an
// *OpError, that errors.As still reaches the sentinel the row injected, that a
// miss is never one of these, and that nothing retried it. The shapes that can
// only happen on a wire are presented here rather than caused;
// TestIntegrationFaultsThroughTheProxy causes two of them through the stack's
// proxy, and MAPPING.md records which of the rest are still owed.
func TestFaultClassification(t *testing.T) {
	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			kvtest.Faults(t, h.factory())
		})
	}
}

// TestAMissIsNeverAnOpError decides the rule of the error-classification contract that costs the most
// when it is broken.
//
// A miss is an answer. A driver that reported one as an error would make every
// caller write a branch for a thing that is not a failure, and the branch would
// be wrong: errors.Is against an outage sentinel would match a key that was
// simply not there.
func TestAMissIsNeverAnOpError(t *testing.T) {
	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			store := h.open(t)
			ctx := t.Context()

			value, found, err := store.Get(ctx, "never-written")
			if err != nil {
				t.Fatalf("a miss returned %v", err)
			}
			if found || value != nil {
				t.Errorf("a miss reported found=%v value=%q", found, value)
			}
			if errors.As(err, new(*iqkvs.OpError)) {
				t.Error("a miss arrived as an *OpError")
			}
		})
	}
}

// TestAWriteThatNeverReachedTheSocketIsNotAmbiguous decides the half of the
// ambiguity model that can be reached without a proxy.
//
// The distinction is the whole of the model. A write that was put on the wire
// and then lost its connection may have been applied, so nothing may retry it
// on the caller's behalf; a write that was never written certainly did not
// happen, and a caller may retry it freely. A driver that could not tell the
// two apart would have to report everything as ambiguous, which is safe and
// costs a caller every retry they could have made.
//
// Both are driven here by taking the server away under a store that is already
// open. The first write goes out on the connection the pool was holding, which
// the operating system accepts into a buffer, so nobody knows whether the
// server saw it: that one is ambiguous and must be. The connection is then
// discarded, so the second write has to dial, the dial is refused, and nothing
// was written at all: that one must not be ambiguous and must be retryable.
//
// What this does not decide is a connection reset by a server that is still
// there, which is the other half of section 30's pair and needs a proxy.
// TestIntegrationFaultsThroughTheProxy decides it against the stack's.
func TestAWriteThatNeverReachedTheSocketIsNotAmbiguous(t *testing.T) {
	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			store := h.open(t)
			ctx := context.Background()

			if err := store.Set(ctx, "warm", []byte("v")); err != nil {
				t.Fatalf("warming the connection: %v", err)
			}
			h.server.Close()

			// The first failure is on the connection the pool held. Whether
			// the server saw the request is genuinely unknown, so this driver
			// must say so.
			first := store.Set(ctx, "k", []byte("v"))
			if first == nil {
				t.Fatal("a write to a server that is gone succeeded")
			}
			var firstOp *iqkvs.OpError
			if !errors.As(first, &firstOp) {
				t.Fatalf("the first failure is %T rather than an *iqkvs.OpError", first)
			}
			if !firstOp.Ambiguous {
				t.Errorf("a write that reached the socket and lost its answer is reported as certain: %v", first)
			}
			if firstOp.Retry == iqkvs.RetryBackoff {
				t.Errorf("a write that may have been applied is reported as safe to retry: %v", first)
			}

			// The second has no connection to use, so the dial is where it
			// fails and nothing was written.
			second := store.Set(ctx, "k", []byte("v"))
			if second == nil {
				t.Fatal("a write to a server that is gone succeeded")
			}
			var secondOp *iqkvs.OpError
			if !errors.As(second, &secondOp) {
				t.Fatalf("the second failure is %T rather than an *iqkvs.OpError", second)
			}
			if secondOp.Kind != iqkvs.KindNotAvailable && secondOp.Kind != iqkvs.KindTimeout {
				t.Errorf("a server that is not there is classified as %v", secondOp.Kind)
			}
			if secondOp.Ambiguous {
				t.Errorf("a write that was never put on the wire is reported as ambiguous: %v", second)
			}
			if secondOp.Retry != iqkvs.RetryBackoff {
				t.Errorf("a write that certainly did not happen is reported as %v rather than safe to retry", secondOp.Retry)
			}
		})
	}
}

// TestNoErrorCarriesAKeyOrAValue decides the rule of the error-classification contract that keeps a log
// from becoming a copy of the data.
//
// It is driven through the paths that have something to disclose: a key the
// driver refused, a value over the limit, and a failure from a server that is
// gone. Each of those has the key and the value in hand at the moment the error
// is built, which is what makes them the places to look.
func TestNoErrorCarriesAKeyOrAValue(t *testing.T) {
	const (
		key   = "secret-looking-key-do-not-log"
		value = "secret-looking-value-do-not-log"
	)

	for _, protocol := range testProtocols() {
		t.Run(string(protocol), func(t *testing.T) {
			h := newHarness(t, protocol)
			h.server.SetItemSizeMax(4)
			store := h.open(t)
			ctx := t.Context()

			oversized := []byte(value + strings.Repeat("x", 32))
			errs := make([]error, 0, 4)
			errs = append(errs, store.Set(ctx, key+" with a space", []byte(value)))
			errs = append(errs, store.Set(ctx, key, oversized))

			h.server.Close()
			errs = append(errs, store.Set(ctx, key, []byte(value)))
			_, _, getErr := store.Get(ctx, key)
			errs = append(errs, getErr)

			for i, err := range errs {
				if err == nil {
					t.Fatalf("case %d did not fail, so it decides nothing", i)
				}
				text := err.Error()
				if strings.Contains(text, key) {
					t.Errorf("case %d carries the key: %v", i, err)
				}
				if strings.Contains(text, value) {
					t.Errorf("case %d carries the value: %v", i, err)
				}
			}
		})
	}
}
