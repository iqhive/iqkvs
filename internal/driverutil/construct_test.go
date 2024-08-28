package driverutil_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// The rule is the portable API contract item 7, and the mistake it guards against is a
// driver closing a connection the rest of the program is still using.
func TestCloseReleasesOnlyWhatWasOwned(t *testing.T) {
	closed := 0
	closeClient := func() error { closed++; return nil }

	if err := driverutil.Owned.Release(closeClient); err != nil {
		t.Errorf("releasing an owned client gave %v", err)
	}
	if closed != 1 {
		t.Errorf("an owned client was closed %d times", closed)
	}

	if err := driverutil.Borrowed.Release(closeClient); err != nil {
		t.Errorf("releasing a borrowed client gave %v", err)
	}
	if closed != 1 {
		t.Error("a borrowed client was closed; the caller still owns it")
	}

	// The zero value is the safe one: a driver that records nothing leaks a
	// client rather than closing somebody else's.
	var unset driverutil.Ownership
	if unset.OwnsClient() {
		t.Error("the zero ownership claims to own the client")
	}
	if unset != driverutil.Borrowed {
		t.Errorf("the zero ownership is %v, not borrowed", unset)
	}

	// The two names are what a report and a log line print, and they have to
	// tell the two apart: a single name for both would satisfy every other
	// assertion here and tell a reader nothing.
	switch owned, borrowed := driverutil.Owned.String(), driverutil.Borrowed.String(); owned {
	case borrowed:
		t.Errorf("both ownerships are named %q", owned)
	default:
		if owned != "owned" || borrowed != "borrowed" {
			t.Errorf("the ownerships are named %q and %q", owned, borrowed)
		}
	}
}

// Release returns what the client's Close returned, because a driver's Close
// has nothing better to report and swallowing it would hide a flush that
// failed.
func TestReleasePassesTheClientsErrorBack(t *testing.T) {
	want := errors.New("the client would not close")
	if got := driverutil.Owned.Release(func() error { return want }); !errors.Is(got, want) {
		t.Errorf("Release gave %v", got)
	}
	if got := driverutil.Owned.Release(nil); got != nil {
		t.Errorf("releasing with no close function gave %v", got)
	}
}

// hatchStore is a store with the escape hatch, and errStore is one whose only
// Unwrap is the error chain's, which is the confusion the declared interface
// exists to prevent.
type hatchStore struct {
	iqkvs.Store
	client any
}

func (s hatchStore) NativeClient() any { return s.client }

func (s hatchStore) Unwrap() error { return errors.New("the error chain's meaning") }

type errStore struct {
	iqkvs.Store
}

func (s errStore) Unwrap() error { return errors.New("the error chain's meaning") }

// A check that searched for the name Unwrap would find the error chain's
// method on a store that has no escape hatch at all.
func TestTheEscapeHatchIsFoundByTypeRatherThanByName(t *testing.T) {
	client := new(int)

	got, ok := driverutil.NativeClientOf(hatchStore{client: client})
	if !ok || got != any(client) {
		t.Errorf("the declared hatch was not found: %v %v", got, ok)
	}
	if _, ok := driverutil.NativeClientOf(errStore{}); ok {
		t.Error("a store whose only Unwrap is the error chain's was reported as having a hatch")
	}
	if _, ok := driverutil.NativeClientOf(hatchStore{client: nil}); ok {
		t.Error("a hatch that returns nothing was reported as usable")
	}
}

// the driver report item 1 asks for a structured error, and the wrapper contract asks that it
// carry no secret. The signature is the whole of the second: there is nowhere
// to put a value.
func TestInvalidConfigIsStructuredAndCarriesNoValue(t *testing.T) {
	err := driverutil.InvalidConfig("redis", "Addrs", "names no address")
	if err == nil {
		t.Fatal("no error")
	}
	if !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("the error does not reach ErrInvalidArgument: %v", err)
	}

	var opErr *iqkvs.OpError
	if !errors.As(err, &opErr) {
		t.Fatalf("the error is not an *OpError: %v", err)
	}
	switch {
	case opErr.Operation != iqkvs.OpOpen:
		t.Errorf("the operation is %v", opErr.Operation)
	case opErr.Kind != iqkvs.KindInvalid:
		t.Errorf("the kind is %v, which a caller cannot tell from a backend being down", opErr.Kind)
	case opErr.Retry != iqkvs.RetryNever:
		t.Errorf("a configuration mistake is marked retryable as %v", opErr.Retry)
	case opErr.Ambiguous:
		t.Error("a configuration mistake is marked ambiguous")
	}
	if !strings.Contains(err.Error(), "Addrs") {
		t.Errorf("the error does not name the field: %v", err)
	}
}
