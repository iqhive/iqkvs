package redis

import (
	"context"
	"errors"
	"io"
	"math"
	"net"
	"strconv"
	"strings"
	"testing"

	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/errutil"
)

// TestTheServersOwnErrorSurvives checks the half of the driver report's eighth item a
// store surface can decide without a fault injector.
//
// A caller who needs to know exactly what the server said reaches for
// errors.As. A driver that turned every failure into a message of its own would
// leave them parsing text, so the portable error wraps the client library's
// rather than replacing it.
func TestTheServersOwnErrorSurvives(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	ctx := t.Context()

	if err := store.Set(ctx, "counter", []byte("not a number")); err != nil {
		t.Fatal(err)
	}
	_, err := store.Increment(ctx, "counter", 1, 0)
	if err == nil {
		t.Fatal("incrementing a value that is not a number succeeded")
	}

	// The portable shape first: a caller branching on the sentinel gets the
	// same answer from every driver.
	if !errors.Is(err, iqkvs.ErrNotAnInteger) {
		t.Errorf("the error does not carry the portable sentinel: %v", err)
	}
	var opErr *iqkvs.OpError
	if !errors.As(err, &opErr) {
		t.Fatalf("the error is not an *OpError: %v", err)
	}
	if opErr.Operation != iqkvs.OpIncrement {
		t.Errorf("the error names the operation %v", opErr.Operation)
	}
	if opErr.Ambiguous {
		t.Error("a refusal the server sent is marked ambiguous; the server answered, so nothing is in doubt")
	}

	// Then the half this test is named for, and the half it used to leave out.
	// A caller who has to know exactly what the server said reaches for
	// errors.As, and a refusal that carried only the portable sentinel left
	// them with nothing to reach.
	native, ok := errutil.AsType[*rueidis.RedisError](err)
	if !ok {
		t.Fatalf("the server's own error did not survive the portable one: %v", err)
	}
	if !strings.Contains(err.Error(), native.Error()) {
		t.Errorf("the rendered error drops what the server said: %v", err)
	}

	// And the other refusal, which means something different and which a
	// caller acts on differently: a counter at the end of its range still
	// holds its old value.
	if err := store.Set(ctx, "big", []byte(strconv.FormatInt(math.MaxInt64, 10))); err != nil {
		t.Fatal(err)
	}
	_, overflow := store.Increment(ctx, "big", 1, 0)
	if !errors.Is(overflow, iqkvs.ErrOverflow) {
		t.Fatalf("incrementing past the end of the range returned %v", overflow)
	}
	if _, ok := errutil.AsType[*rueidis.RedisError](overflow); !ok {
		t.Errorf("the server's own error did not survive an overflow: %v", overflow)
	}

	// Neither refusal carries the value, which is the error-classification contract's rule and the one
	// that otherwise puts a caller's data in a log. The value here is a string
	// nothing else in either message could be.
	for _, refusal := range []error{err, overflow} {
		if strings.Contains(refusal.Error(), "not a number") {
			t.Errorf("the error carries the value: %v", refusal)
		}
	}
}

// TestANativeErrorReachesTheCaller checks the same rule on the path where the
// server's own error is what the caller wants.
func TestANativeErrorReachesTheCaller(t *testing.T) {
	h := newHarness(t, configAnswers, defaultSettings())
	store := h.open(t)
	ctx := t.Context()

	// A key holding a Redis type this store does not manage is somebody else's
	// data in this store's key space, and the server says which type.
	h.server.Lpush("a-list", "item")
	_, _, err := store.Get(ctx, "a-list")
	if err == nil {
		t.Fatal("reading a key of another type succeeded")
	}
	if _, ok := errutil.AsType[*rueidis.RedisError](err); !ok {
		t.Errorf("the client library's own error did not survive: %v", err)
	}
	var opErr *iqkvs.OpError
	if !errors.As(err, &opErr) || opErr.Kind != iqkvs.KindCorrupt {
		t.Errorf("a key of another type arrived as %v", err)
	}
}

// TestClassifyDecidesAmbiguity is the rule the whole error model turns on,
// stated over the two shapes a wire fault comes in.
//
// A connection refused before the request left means the write certainly did
// not happen and may be retried freely. A connection lost after the request was
// sent means nobody knows, and retrying a write then duplicates its effect.
// Drivers that do not make this distinction retry everything and corrupt data
// occasionally, which is worse than retrying nothing.
//
// The faults themselves are driven through a proxy by the integration harness,
// which needs a server this checkpoint cannot start. What is decided here is
// the mapping from a transport failure and what this driver knows about it to
// the judgement a caller acts on.
func TestClassifyDecidesAmbiguity(t *testing.T) {
	lost := &net.OpError{Op: "read", Err: io.ErrUnexpectedEOF}

	for _, row := range []struct {
		name      string
		err       error
		isWrite   bool
		sent      bool
		ambiguous bool
		retry     iqkvs.RetryClass
	}{
		{
			name: "AWriteCutBeforeItWasSent", err: lost, isWrite: true, sent: false,
			ambiguous: false, retry: iqkvs.RetryBackoff,
		},
		{
			name: "AWriteCutAfterItWasSent", err: lost, isWrite: true, sent: true,
			ambiguous: true, retry: iqkvs.RetryUnsafe,
		},
		{
			name: "AReadIsNeverAmbiguous", err: lost, isWrite: false, sent: true,
			ambiguous: false, retry: iqkvs.RetryBackoff,
		},
		{
			name: "ACancelledCallIsNotRetried", err: context.Canceled, isWrite: true, sent: false,
			ambiguous: false, retry: iqkvs.RetryNever,
		},
		{
			name: "TheClientShuttingDownAppliedNothing", err: rueidis.ErrClosing, isWrite: true, sent: true,
			ambiguous: false, retry: iqkvs.RetryBackoff,
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			got := classify(row.err, row.isWrite, row.sent)
			if got.Ambiguous != row.ambiguous {
				t.Errorf("ambiguous is %v, want %v", got.Ambiguous, row.ambiguous)
			}
			if got.Retry != row.retry {
				t.Errorf("the retry class is %v, want %v", got.Retry, row.retry)
			}
		})
	}

	if got := classify(nil, true, true); got.Kind != iqkvs.KindUnknown || got.Ambiguous || got.Retry != iqkvs.RetryNever {
		t.Errorf("a nil error was classified as %+v", got)
	}
}
