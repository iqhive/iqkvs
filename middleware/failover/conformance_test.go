package failover_test

import (
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/failover"
)

// TestConformance runs the suite over a healthy pair, which is the question the
// suite answers here: whether a wrapper that never fails over still keeps the
// contract it publishes.
func TestConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return failover.Wrap(
			kvtest.NewFake(kvtest.FakeOptions{Clock: clock}),
			kvtest.NewFake(kvtest.FakeOptions{Clock: clock}),
		)
	}, kvtest.WithClock(clock))
}

// TestConformanceOverAMixedPair asks it of two stores that are not the same
// shape, which is the case a pair is most likely to be in.
func TestConformanceOverAMixedPair(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return failover.Wrap(
			kvtest.NewFake(kvtest.FakeOptions{Clock: clock}),
			kvtest.NewFake(kvtest.FakeOptions{Clock: clock, Withhold: iqkvs.CapCounter | iqkvs.CapSwap}),
		)
	}, kvtest.WithClock(clock))
}

// TestNoErrorNamesACredential is the credential rule pointed at this wrapper,
// which has more to leak than the breaker: it composes a failure out of two
// stores' errors when neither answers.
func TestNoErrorNamesACredential(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	const password = "hunter2-and-then-some"
	const primaryAddress = "redis://app:" + password + "@primary.internal:6379/0"
	const secondaryAddress = "redis://app:" + password + "@secondary.internal:6379/0"

	primary := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{})
	secondary := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{})
	store := failover.Wrap(primary, secondary)
	defer closePair(t, store)

	primary.Partition()
	secondary.Partition()

	// The composed failure, which is the one that carries both stores' errors.
	_, _, err := store.Get(ctx, "k")
	kvtest.AssertNoSecret(t, err, password, primaryAddress, secondaryAddress)

	for _, err := range []error{
		store.Set(ctx, "k", []byte("v")),
		store.Delete(ctx, "k"),
		store.Ping(ctx),
		func() error { _, e := store.Len(ctx); return e }(),
		store.Clear(ctx),
		func() error { _, e := store.Create(ctx, "k", nil, iqkvs.WriteOptions{}); return e }(),
	} {
		kvtest.AssertNoSecret(t, err, password, primaryAddress, secondaryAddress)
	}
}

// TestStoresReachesBothBackends is what a caller uses to reach past the
// wrapper deliberately, and what a test uses to assert where a value landed.
func TestStoresReachesBothBackends(t *testing.T) {
	primary := kvtest.NewFake(kvtest.FakeOptions{})
	secondary := kvtest.NewFake(kvtest.FakeOptions{})
	store := failover.Wrap(primary, secondary)
	defer closePair(t, store)

	gotPrimary, gotSecondary := store.Stores()
	if gotPrimary != iqkvs.Store(primary) || gotSecondary != iqkvs.Store(secondary) {
		t.Errorf("Stores returned %T and %T", gotPrimary, gotSecondary)
	}
	if store.Unwrap() != iqkvs.Store(primary) {
		t.Errorf("Unwrap returned %T, and the primary is what a caller means by the store underneath",
			store.Unwrap())
	}
}
