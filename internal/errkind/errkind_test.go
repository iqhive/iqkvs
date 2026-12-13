package errkind_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/errkind"
)

var (
	errRetryable = &iqkvs.OpError{Operation: iqkvs.OpSet, Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff, Err: iqkvs.ErrUnavailable}
	errAmbiguous = &iqkvs.OpError{Operation: iqkvs.OpSet, Kind: iqkvs.KindTimeout, Retry: iqkvs.RetryUnsafe, Ambiguous: true, Err: iqkvs.ErrTimeout}
)

func TestAnAmbiguousFailureIsNotHiddenByOneBeforeIt(t *testing.T) {
	for name, err := range map[string]error{
		"Join":  errkind.Join(errRetryable, errAmbiguous),
		"Batch": errkind.Batch([]error{errRetryable, nil, errAmbiguous}, false),
	} {
		if !iqkvs.IsAmbiguous(err) || iqkvs.IsRetryable(err) {
			t.Errorf("%s: ambiguous=%v retryable=%v", name, iqkvs.IsAmbiguous(err), iqkvs.IsRetryable(err))
		}
	}
	if err := errkind.Join(errRetryable, errAmbiguous); !errors.Is(err, iqkvs.ErrUnavailable) {
		t.Errorf("the other failure was dropped: %v", err)
	}
	if err := errkind.Join(nil, nil); err != nil {
		t.Errorf("joining nothing is %v", err)
	}
	if err := errkind.Batch(make([]error, 2), false); err != nil {
		t.Errorf("a batch with no failure is %v", err)
	}
}

func TestSpreadPutsAPartsFailureWhereItsItemsAre(t *testing.T) {
	positions := []int{4, 1, 3}
	for name, c := range map[string]struct {
		err     error
		failed  []int
		applied bool
	}{
		"named":        {&iqkvs.BatchError{Indexes: []int{0, 2}, Partial: true, Err: errRetryable}, []int{3, 4}, true},
		"whole":        {&iqkvs.BatchError{Indexes: []int{0, 1, 2}, Err: errRetryable}, []int{1, 3, 4}, false},
		"unnamed":      {errRetryable, []int{1, 3, 4}, false},
		"out of range": {&iqkvs.BatchError{Indexes: []int{7}, Partial: true, Err: errRetryable}, []int{1, 3, 4}, true},
	} {
		errs := make([]error, 5)
		applied := errkind.Spread(errs, positions, c.err)
		var failed []int
		for i, err := range errs {
			if err != nil {
				failed = append(failed, i)
			}
		}
		if !slices.Equal(failed, c.failed) || applied != c.applied {
			t.Errorf("%s: failed=%v applied=%v, want %v and %v", name, failed, applied, c.failed, c.applied)
		}
	}
}

// uncomparable is an error that errors.Is cannot match with itself, as a slice
// of validation failures is.
type uncomparable []string

func (uncomparable) Error() string { return "two fields are invalid" }

type contextualTx struct{ iqkvs.Tx }

func (contextualTx) Context() context.Context { return context.Background() }

func (contextualTx) Get(string) ([]byte, bool, error) { return nil, false, errRetryable }

func TestACallersErrorIsToldFromTheBackends(t *testing.T) {
	own := uncomparable{"a", "b"}
	err := errkind.View(func([]byte) error { return own })(nil)
	if !errkind.Callers(err) {
		t.Error("the caller's error was taken for the backend's")
	}
	if _, same := errkind.Unmark(err).(uncomparable); !same { //nolint:errorlint // the caller's error itself is what is asserted
		t.Errorf("the caller got back %T", errkind.Unmark(err))
	}

	err = errkind.Txn(func(tx iqkvs.Tx) error {
		if _, ok := tx.(interface{ Context() context.Context }); !ok {
			t.Error("the transaction's context can no longer be reached")
		}
		return own
	}, errkind.Backend)(contextualTx{})
	if !errkind.Callers(err) {
		t.Error("the caller's error was taken for the backend's")
	}

	err = errkind.Txn(func(tx iqkvs.Tx) error {
		_, _, _ = tx.Get("k")
		return own
	}, errkind.Backend)(contextualTx{})
	if errkind.Callers(err) {
		t.Error("a transaction the backend failed was taken for the caller's failure")
	}
}
