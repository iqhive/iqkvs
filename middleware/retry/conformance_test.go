package retry_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/retry"
	"github.com/iqhive/iqkvs/namespace"
)

// TestConformance runs the suite over the wrapper with nothing failing beneath
// it, which is the question the suite answers: whether a wrapper that retries
// nothing still keeps the contract.
func TestConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return retry.Wrap(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}))
	}, kvtest.WithClock(clock))
}

// TestConformanceNested is the stack the checkpoint names, and it is a
// different question: a wrapper over a wrapper over a wrapper has to forward
// what each of them offers, and no allowance is given for a capability declared
// and then refused.
func TestConformanceNested(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return retry.Wrap(
			namespace.Prefix(
				emulate.Wrap(
					kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}), kvtest.FaultConfig{Seed: 1}),
				),
				"gate",
			),
		)
	}, kvtest.WithClock(clock))
}

// TestTheDescriptorSaysWhatThisWrapperDoes holds the rebuild to what the
// checkpoint asks of it: retrying adds no capability and takes none away, and
// the note names what is retried and what bounds it.
func TestTheDescriptorSaysWhatThisWrapperDoes(t *testing.T) {
	inner := kvtest.NewFake(kvtest.FakeOptions{})
	store := retry.Wrap(inner, retry.MaxAttempts(4), retry.Budget(7, time.Minute))

	under, over := inner.Descriptor(), store.Descriptor()
	if under.Capabilities != over.Capabilities {
		t.Errorf("the capabilities changed from %v to %v", under.Capabilities, over.Capabilities)
	}
	if under.Limits != over.Limits {
		t.Errorf("the limits changed from %+v to %+v", under.Limits, over.Limits)
	}
	for c, level := range under.Support {
		if over.Support[c] != level {
			t.Errorf("the support for %v changed from %v to %v", c, level, over.Support[c])
		}
	}

	var note string
	for _, n := range over.Notes {
		if strings.Contains(n, "retry") || strings.Contains(n, "attempted") {
			note = n
		}
	}
	if note == "" {
		t.Fatalf("the descriptor says nothing about retrying: %v", over.Notes)
	}
	for _, want := range []string{"4 times", "7 retries per 1m0s", "get", "set", "delete_many"} {
		if !strings.Contains(note, want) {
			t.Errorf("the note does not mention %q: %s", want, note)
		}
	}
	for _, refused := range []string{"increment", "compare_and_swap", "create", "txn"} {
		if strings.Contains(note, refused) {
			t.Errorf("the note names %q, which this wrapper refuses to retry: %s", refused, note)
		}
	}
}

// TestUnwrapReachesTheStoreUnderneath is what a caller uses to get past this
// wrapper deliberately, and what the descriptor rebuild reads.
func TestUnwrapReachesTheStoreUnderneath(t *testing.T) {
	inner := kvtest.NewFake(kvtest.FakeOptions{})
	if got := retry.Wrap(inner).Unwrap(); got != iqkvs.Store(inner) {
		t.Errorf("Unwrap returned %T", got)
	}
}

// TestWrapRefusesAConfigurationItCannotHonour holds the panics to the moment
// they are useful, which is construction rather than the first call.
func TestWrapRefusesAConfigurationItCannotHonour(t *testing.T) {
	inner := kvtest.NewFake(kvtest.FakeOptions{})
	for name, build := range map[string]func(){
		"no store":        func() { retry.Wrap(nil) },
		"no attempts":     func() { retry.Wrap(inner, retry.MaxAttempts(0-1)) },
		"shrinking delay": func() { retry.Wrap(inner, retry.Backoff(time.Second, time.Millisecond)) },
		"negative delay":  func() { retry.Wrap(inner, retry.Backoff(-time.Second, time.Second)) },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("it was accepted")
				}
			}()
			build()
		})
	}
}

// TestOneAttemptMeansNeverRetry is the bound at its edge: a caller who wants
// this wrapper's classification and none of its retrying can have it.
func TestOneAttemptMeansNeverRetry(t *testing.T) {
	store, faulty := faultyUnder(t, kvtest.FaultConfig{
		DefaultErrorRate: 1,
		Classify: func(op iqkvs.Operation, _ bool) error {
			return &iqkvs.OpError{
				Operation: op, Driver: "fake",
				Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff,
				Err: errors.New("injected"),
			}
		},
	}, retry.MaxAttempts(1))

	if _, _, err := store.Get(context.Background(), "k"); err == nil {
		t.Fatal("the injected failure did not reach the caller")
	}
	calls, _ := faulty.Counts()
	if got := calls[iqkvs.OpGet]; got != 1 {
		t.Errorf("a bound of one attempt produced %d", got)
	}
}
