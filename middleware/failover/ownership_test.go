package failover_test

import (
	"context"
	"errors"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/failover"
)

// TestClosingThePairLeavesBothStoresOpen is the ownership rule: the pair opened
// neither store. The pair itself is closed, and has to say so for both, which
// no longer do.
func TestClosingThePairLeavesBothStoresOpen(t *testing.T) {
	ctx := t.Context()
	primary := kvtest.NewFake(kvtest.FakeOptions{})
	secondary := kvtest.NewFake(kvtest.FakeOptions{})
	store := failover.Wrap(primary, secondary)
	if err := store.Close(); err != nil {
		t.Fatalf("closing: %v", err)
	}

	for name, s := range map[string]iqkvs.Store{"primary": primary, "secondary": secondary} {
		if err := s.Set(ctx, "k", []byte("v")); err != nil {
			t.Errorf("the %s was closed with the pair: %v", name, err)
		}
	}

	_, _, getErr := store.Get(ctx, "k")
	_, viewErr := store.View(ctx, "k", func([]byte) error { return nil })
	_, manyErr := store.GetMany(ctx, []string{"k"}, nil)
	_, countErr := store.Increment(ctx, "n", 1, 0)
	for name, err := range map[string]error{
		"Get": getErr, "View": viewErr, "GetMany": manyErr, "Increment": countErr,
		"Set": store.Set(ctx, "k", nil), "Delete": store.Delete(ctx, "k"), "Ping": store.Ping(ctx),
	} {
		if !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("%s after Close returned %v, want it closed", name, err)
		}
	}
}

// TestACallersViewErrorDoesNotMoveThePair is a healthy primary and a View
// function that returned an error of its own.
func TestACallersViewErrorDoesNotMoveThePair(t *testing.T) {
	ctx := t.Context()
	store, primary, _, _ := pair(t)
	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	own := errors.New("the caller's own decode failed")
	if found, err := store.View(ctx, "k", func([]byte) error { return own }); !found || err != own { //nolint:errorlint // unwrapped is what is asserted
		t.Errorf("View returned %v, %v, want the caller's own error", found, err)
	}
	if store.OnSecondary() {
		t.Error("a healthy primary was abandoned over the caller's own error")
	}

	primary.Partition()
	if _, err := store.View(ctx, "k", func([]byte) error { return nil }); err == nil {
		t.Fatal("the partitioned primary answered")
	}
	if !store.OnSecondary() {
		t.Error("the primary's own failure no longer moves the pair")
	}
}

// failing answers every Set and GetMany with one error, and GetMany with no
// results, as a driver that failed before it read anything does.
type failing struct {
	*kvtest.Fake
	err error
}

func (f *failing) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(f) }

func (f *failing) Set(context.Context, string, []byte) error { return f.err }

func (f *failing) GetMany(context.Context, []string, []iqkvs.GetResult) ([]iqkvs.GetResult, error) {
	return nil, f.err
}

func TestAnAmbiguousWriteToTheSecondaryIsNotHidden(t *testing.T) {
	refused := &iqkvs.OpError{Operation: iqkvs.OpSet, Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff, Err: iqkvs.ErrUnavailable}
	lost := &iqkvs.OpError{Operation: iqkvs.OpSet, Kind: iqkvs.KindTimeout, Retry: iqkvs.RetryUnsafe, Ambiguous: true, Err: iqkvs.ErrTimeout}
	store := failover.Wrap(
		&failing{kvtest.NewFake(kvtest.FakeOptions{}), refused},
		&failing{kvtest.NewFake(kvtest.FakeOptions{}), lost},
	)
	err := store.Set(t.Context(), "k", []byte("v"))
	if !iqkvs.IsAmbiguous(err) || iqkvs.IsRetryable(err) {
		t.Errorf("a write the secondary may have applied says ambiguous=%v retryable=%v: %v",
			iqkvs.IsAmbiguous(err), iqkvs.IsRetryable(err), err)
	}
}

// TestFallingBackKeepsWhatTheCallerHad is a first store that returned no slice
// with its failure: the second attempt sliced that nil, and panicked.
func TestFallingBackKeepsWhatTheCallerHad(t *testing.T) {
	ctx := t.Context()
	secondary := kvtest.NewFake(kvtest.FakeOptions{})
	if err := secondary.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	down := &iqkvs.OpError{Operation: iqkvs.OpGetMany, Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff, Err: iqkvs.ErrUnavailable}
	store := failover.Wrap(&failing{kvtest.NewFake(kvtest.FakeOptions{}), down}, secondary)

	got, err := store.GetMany(ctx, []string{"k"}, []iqkvs.GetResult{{Key: "earlier"}})
	if err != nil || len(got) != 2 || got[0].Key != "earlier" || string(got[1].Value) != "v" {
		t.Errorf("GetMany returned %v, %v", got, err)
	}
}
