package kvtest_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
)

// With no faults configured, the wrapper must be invisible: a test that wants
// occasional failures should not have to accept behavioural changes as well.
func TestFaultyWithNoFaultsConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}), kvtest.FaultConfig{})
	}, kvtest.WithClock(clock))
}

func TestFaultyForwardsTheInnerDescriptor(t *testing.T) {
	inner := kvtest.NewFake(kvtest.FakeOptions{Withhold: iqkvs.CapWatch})
	f := kvtest.NewFaulty(inner, kvtest.FaultConfig{})
	t.Cleanup(func() { _ = f.Close() })

	// A store that fails intermittently has the same capabilities as one that
	// does not; changing them would mean testing against a store that does not
	// exist.
	if got, want := iqkvs.Inspect(f).Capabilities, iqkvs.Inspect(inner).Capabilities; got != want {
		t.Errorf("capabilities changed from %v to %v", want, got)
	}
	if err := iqkvs.CheckDescriptorConsistency(f); err != nil {
		t.Error(err)
	}
	if f.Unwrap() != iqkvs.Store(inner) {
		t.Error("Unwrap did not return the wrapped store")
	}
}

func TestFaultyInjectsFailuresReproducibly(t *testing.T) {
	ctx := testutil.CleanupContext(t)

	run := func(seed uint64) []bool {
		f := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{
			Seed:             seed,
			DefaultErrorRate: 0.5,
		})
		t.Cleanup(func() { _ = f.Close() })

		outcomes := make([]bool, 0, 40)
		for i := range 40 {
			_ = i
			outcomes = append(outcomes, f.Set(ctx, "k", []byte("v")) == nil)
		}
		return outcomes
	}

	// A failure that cannot be reproduced cannot be debugged.
	first, second := run(42), run(42)
	for i := range first {
		if first[i] != second[i] {
			t.Fatalf("the same seed produced different outcomes at operation %d", i)
		}
	}

	different := run(43)
	same := true
	for i := range first {
		if first[i] != different[i] {
			same = false
			break
		}
	}
	if same {
		t.Error("two different seeds produced identical outcomes")
	}
}

func TestFaultyPartitionAndHeal(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	f := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{})
	t.Cleanup(func() { _ = f.Close() })

	if err := f.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}

	f.Partition()
	err := f.Set(ctx, "k", []byte("v2"))
	if !errors.Is(err, iqkvs.ErrUnavailable) {
		t.Fatalf("a partitioned store returned %v", err)
	}
	if !iqkvs.IsRetryable(err) {
		t.Error("an unreachable backend should be retryable: the write certainly did not happen")
	}
	if iqkvs.IsAmbiguous(err) {
		t.Error("a request that was never sent is not ambiguous")
	}

	f.Heal()
	if err := f.Set(ctx, "k", []byte("v3")); err != nil {
		t.Fatalf("healing did not restore the store: %v", err)
	}
}

// The case worth testing above all others: the write happened, the caller does
// not know, and retrying would apply it twice.
func TestFaultyAmbiguousWriteAppliesAndReportsFailure(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	inner := kvtest.NewFake(kvtest.FakeOptions{})
	f := kvtest.NewFaulty(inner, kvtest.FaultConfig{Seed: 7, AmbiguousWriteRate: 1})
	t.Cleanup(func() { _ = f.Close() })

	err := f.Set(ctx, "k", []byte("applied"))
	if err == nil {
		t.Fatal("an ambiguous write reported success")
	}
	if !iqkvs.IsAmbiguous(err) {
		t.Fatalf("the error is not marked ambiguous: %v", err)
	}
	// Never retryable: a retry would apply it a second time.
	if iqkvs.IsRetryable(err) {
		t.Error("an ambiguous write was reported as retryable")
	}

	// The write did in fact happen, which is what makes it ambiguous rather
	// than simply failed.
	value, found, gerr := inner.Get(ctx, "k")
	if gerr != nil {
		t.Fatal(gerr)
	}
	if !found || string(value) != "applied" {
		t.Errorf("the write was not applied: %q found=%v", value, found)
	}
}

func TestFaultyPerOperationRates(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	f := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{
		Seed:      1,
		ErrorRate: map[iqkvs.Operation]float64{iqkvs.OpSet: 1},
	})
	t.Cleanup(func() { _ = f.Close() })

	if err := f.Set(ctx, "k", []byte("v")); err == nil {
		t.Error("a write with a failure rate of one succeeded")
	}
	if _, _, err := f.Get(ctx, "k"); err != nil {
		t.Errorf("a read failed although only writes were configured to fail: %v", err)
	}

	calls, failed := f.Counts()
	if calls[iqkvs.OpSet] != 1 || failed[iqkvs.OpSet] != 1 {
		t.Errorf("write counts: calls=%d failed=%d", calls[iqkvs.OpSet], failed[iqkvs.OpSet])
	}
	if failed[iqkvs.OpGet] != 0 {
		t.Errorf("reads were failed %d times", failed[iqkvs.OpGet])
	}
}

func TestFaultyLatencyRespectsTheContext(t *testing.T) {
	f := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{
		Latency: time.Hour,
	})
	t.Cleanup(func() { _ = f.Close() })

	deadline, cancelDeadline := context.WithTimeout(testutil.CleanupContext(t), 20*time.Millisecond)
	defer cancelDeadline()

	start := time.Now()
	err := f.Set(deadline, "k", []byte("v"))
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("injected latency ignored the deadline: waited %v", elapsed)
	}
	if err == nil {
		t.Error("an operation that outlived its deadline reported success")
	}
}
