package iqkvs_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/errutil"
)

// A miss is not a failure. This is the single most consequential decision in
// the interface, and the thing most likely to be quietly undone by a later
// change, so it is asserted directly.
func TestMissIsNeverAnOperationalError(t *testing.T) {
	if errors.Is(iqkvs.ErrNotFound, iqkvs.ErrInvalidArgument) {
		t.Error("ErrNotFound wraps a failure sentinel")
	}
	if _, ok := errutil.AsType[*iqkvs.OpError](iqkvs.ErrNotFound); ok {
		t.Error("ErrNotFound is an *OpError; a miss must not carry operational failure classification")
	}
	if iqkvs.IsRetryable(iqkvs.ErrNotFound) {
		t.Error("a miss is reported as retryable")
	}
	if iqkvs.IsAmbiguous(iqkvs.ErrNotFound) {
		t.Error("a miss is reported as ambiguous")
	}
}

func TestValidationSentinelsWrapInvalidArgument(t *testing.T) {
	for name, err := range map[string]error{
		"ErrInvalidKey":    iqkvs.ErrInvalidKey,
		"ErrKeyTooLarge":   iqkvs.ErrKeyTooLarge,
		"ErrValueTooLarge": iqkvs.ErrValueTooLarge,
		"ErrInvalidTTL":    iqkvs.ErrInvalidTTL,
		"ErrBatchTooLarge": iqkvs.ErrBatchTooLarge,
		"ErrOverflow":      iqkvs.ErrOverflow,
		"ErrNotAnInteger":  iqkvs.ErrNotAnInteger,
	} {
		if !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s does not wrap ErrInvalidArgument, so a caller cannot catch caller mistakes as a class", name)
		}
	}
}

func TestOpErrorPreservesTheBackendError(t *testing.T) {
	type backendError struct{ error }
	native := backendError{errors.New("WRONGTYPE Operation against a key")}

	err := error(&iqkvs.OpError{
		Operation: iqkvs.OpSet,
		Driver:    "redis",
		Kind:      iqkvs.KindInvalid,
		Err:       fmt.Errorf("%w: %w", iqkvs.ErrInvalidArgument, native),
	})

	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Error("the sentinel is not reachable through errors.Is")
	}
	if _, ok := errutil.AsType[backendError](err); !ok {
		t.Error("the backend's own error is not reachable through errors.As")
	}
}

// An error message travels into logs, traces and bug reports. Stored data must
// not travel with it.
func TestOpErrorNeverContainsKeysOrValues(t *testing.T) {
	err := &iqkvs.OpError{
		Operation: iqkvs.OpGet,
		Driver:    "memory",
		Kind:      iqkvs.KindNotAvailable,
		Err:       errors.New("connection reset"),
	}
	msg := err.Error()
	for _, secret := range []string{"session:abc123", "hunter2"} {
		if strings.Contains(msg, secret) {
			t.Errorf("the message contains %q", secret)
		}
	}
	for _, want := range []string{"memory", "get", "unavailable", "connection reset"} {
		if !strings.Contains(msg, want) {
			t.Errorf("the message omits %q: %s", want, msg)
		}
	}
}

func TestAmbiguousWritesAreNotRetryable(t *testing.T) {
	// An ambiguous write may already have been applied. Reporting it as
	// retryable would invite middleware to duplicate the effect.
	ambiguous := &iqkvs.OpError{
		Operation: iqkvs.OpSet,
		Kind:      iqkvs.KindTimeout,
		Retry:     iqkvs.RetryBackoff,
		Ambiguous: true,
		Err:       iqkvs.ErrTimeout,
	}
	if iqkvs.IsRetryable(ambiguous) {
		t.Error("an ambiguous write is reported as retryable")
	}
	if !iqkvs.IsAmbiguous(ambiguous) {
		t.Error("IsAmbiguous did not recognise it")
	}
	if !strings.Contains(ambiguous.Error(), "ambiguous") {
		t.Error("the message does not say the write may have been applied")
	}

	clear := &iqkvs.OpError{Operation: iqkvs.OpGet, Kind: iqkvs.KindTimeout, Retry: iqkvs.RetryBackoff}
	if !iqkvs.IsRetryable(clear) {
		t.Error("an unambiguous retryable error is not reported as retryable")
	}
}

func TestRetryHelpersIgnoreUnclassifiedErrors(t *testing.T) {
	plain := errors.New("something happened")
	if iqkvs.IsRetryable(plain) || iqkvs.IsAmbiguous(plain) {
		t.Error("an unclassified error was given a classification")
	}
	if iqkvs.IsRetryable(nil) || iqkvs.IsAmbiguous(nil) {
		t.Error("nil was given a classification")
	}
	if iqkvs.IsRetryable(context.Canceled) {
		t.Error("a context error was reported as retryable")
	}
}

func TestBatchErrorNamesPositionsNotKeys(t *testing.T) {
	err := &iqkvs.BatchError{
		Indexes: []int{1, 4},
		Partial: true,
		Err:     iqkvs.ErrUnavailable,
	}
	msg := err.Error()
	if !strings.Contains(msg, "2 item") {
		t.Errorf("the message does not say how many failed: %s", msg)
	}
	if !strings.Contains(msg, "partially applied") {
		t.Errorf("the message does not warn that the batch was partially applied: %s", msg)
	}
	if !errors.Is(err, iqkvs.ErrUnavailable) {
		t.Error("the underlying error is not reachable")
	}
}

func TestOperationAndKindNamesAreStable(t *testing.T) {
	// These strings become metric labels, so changing one silently breaks
	// dashboards and alerts downstream.
	for op, want := range map[iqkvs.Operation]string{
		iqkvs.OpGet:            "get",
		iqkvs.OpSet:            "set",
		iqkvs.OpDelete:         "delete",
		iqkvs.OpGetMany:        "get_many",
		iqkvs.OpCompareAndSwap: "compare_and_swap",
		iqkvs.OpUnknown:        "unknown",
	} {
		if got := op.String(); got != want {
			t.Errorf("operation name changed: got %q, want %q", got, want)
		}
	}
	for kind, want := range map[iqkvs.ErrorKind]string{
		iqkvs.KindInvalid:      "invalid",
		iqkvs.KindNotAvailable: "unavailable",
		iqkvs.KindTimeout:      "timeout",
	} {
		if got := kind.String(); got != want {
			t.Errorf("kind name changed: got %q, want %q", got, want)
		}
	}
	// An unnamed value must be visible rather than blank, or a forgotten name
	// looks like an empty label.
	if got := iqkvs.Operation(200).String(); got != "operation(200)" {
		t.Errorf("unnamed operation rendered as %q", got)
	}
}

func TestErrorClassificationIsAllocationFree(t *testing.T) {
	err := error(&iqkvs.OpError{Operation: iqkvs.OpGet, Kind: iqkvs.KindTimeout, Retry: iqkvs.RetryBackoff})
	if n := testing.AllocsPerRun(100, func() {
		boolSink = iqkvs.IsRetryable(err) || iqkvs.IsAmbiguous(err)
	}); n != 0 {
		t.Errorf("classifying an error allocated %.1f times; middleware does this on every failure", n)
	}
}

var boolSink bool
