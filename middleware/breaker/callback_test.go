package breaker_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/clock"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/breaker"
)

// txFailing is a store whose transactions start and whose reads inside them
// fail.
type txFailing struct{ *kvtest.Fake }

func (f *txFailing) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(f) }

func (f *txFailing) Txn(_ context.Context, fn func(iqkvs.Tx) error) error { return fn(failingTx{}) }

type failingTx struct{ iqkvs.Tx }

func (failingTx) Get(string) ([]byte, bool, error) {
	return nil, false, &iqkvs.OpError{
		Operation: iqkvs.OpTxn, Driver: "failing", Kind: iqkvs.KindNotAvailable,
		Retry: iqkvs.RetryBackoff, Err: iqkvs.ErrUnavailable,
	}
}

// TestACallersOwnErrorDoesNotOpenTheBreaker is View's and Txn's functions
// returning errors of their own over a store that answers every call.
func TestACallersOwnErrorDoesNotOpenTheBreaker(t *testing.T) {
	ctx := t.Context()
	own := errors.New("the caller's own decode failed")
	store := breaker.Wrap(kvtest.NewFake(kvtest.FakeOptions{}))
	defer func() { _ = store.Close() }()
	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}

	for range 3 * breaker.DefaultFailures {
		if found, err := store.View(ctx, "k", func([]byte) error { return own }); !found || err != own { //nolint:errorlint // unwrapped is what is asserted
			t.Fatalf("View returned %v, %v, want the caller's own error", found, err)
		}
		if err := store.Txn(ctx, func(iqkvs.Tx) error { return own }); err != own { //nolint:errorlint // as above
			t.Fatalf("Txn returned %v, want the caller's own error", err)
		}
	}
	if got := store.State(); got != breaker.Closed {
		t.Errorf("the breaker is %s over a store that answered every call", got)
	}
}

// TestABackendFailureInsideATransactionStillCounts is the other half: fn ran
// and returned an error, and the error is about the backend even where fn
// replaced it with one of its own.
func TestABackendFailureInsideATransactionStillCounts(t *testing.T) {
	store := breaker.Wrap(&txFailing{kvtest.NewFake(kvtest.FakeOptions{})})
	defer func() { _ = store.Close() }()
	for range breaker.DefaultFailures {
		_ = store.Txn(t.Context(), func(tx iqkvs.Tx) error {
			if _, _, err := tx.Get("k"); err != nil {
				return errors.New("could not read the balance")
			}
			return nil
		})
	}
	if got := store.State(); got != breaker.Open {
		t.Errorf("the breaker is %s after the backend failed %d transactions", got, breaker.DefaultFailures)
	}
}

// TestACallersErrorAsTheProbe is the half-open breaker: a value shown to View
// is the store answering, and a transaction function may have run before the
// store asked its backend anything.
func TestACallersErrorAsTheProbe(t *testing.T) {
	ctx := t.Context()
	own := errors.New("the caller's own error")
	for name, c := range map[string]struct {
		probe func(*breaker.Store) error
		want  breaker.State
	}{
		"View": {func(s *breaker.Store) error {
			_, err := s.View(ctx, "k", func([]byte) error { return own })
			return err
		}, breaker.Closed},
		"Txn": {func(s *breaker.Store) error {
			return s.Txn(ctx, func(iqkvs.Tx) error { return own })
		}, breaker.HalfOpen},
	} {
		t.Run(name, func(t *testing.T) {
			fake := kvtest.NewFake(kvtest.FakeOptions{})
			if err := fake.Set(ctx, "k", []byte("v")); err != nil {
				t.Fatal(err)
			}
			faulty := kvtest.NewFaulty(fake, kvtest.FaultConfig{})
			now := clock.NewFake(time.Now())
			store := breaker.Wrap(faulty, breaker.WithClock(now))
			defer func() { _ = store.Close() }()
			faulty.Partition()
			for range breaker.DefaultFailures {
				_, _, _ = store.Get(ctx, "k")
			}
			faulty.Heal()
			now.Advance(breaker.DefaultCooldown)
			if err := c.probe(store); !errors.Is(err, own) {
				t.Fatalf("the probe returned %v", err)
			}
			if got := store.State(); got != c.want {
				t.Errorf("the breaker is %s after the probe, want %s", got, c.want)
			}
		})
	}
}
