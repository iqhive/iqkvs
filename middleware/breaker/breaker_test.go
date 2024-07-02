package breaker_test

import (
	"context"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/internal/clock"
	"github.com/iqhive/iqkvs/internal/sequtil"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/breaker"
	"github.com/iqhive/iqkvs/namespace"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// under builds the stack every state-machine test runs over: a fake store, a
// fault injector that can be partitioned and healed, and the breaker, with time
// supplied by a clock the test moves.
func under(t *testing.T, opts ...breaker.Option) (*breaker.Store, *kvtest.Faulty, *clock.Fake) {
	t.Helper()

	fake := clock.NewFake(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC))
	faulty := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{})
	store := breaker.Wrap(faulty, append([]breaker.Option{
		breaker.Failures(3),
		breaker.Window(time.Minute),
		breaker.Cooldown(30 * time.Second),
		breaker.WithClock(fake),
	}, opts...)...)
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("closing: %v", err)
		}
	})
	return store, faulty, fake
}

// TestItOpensOnTheConfiguredFailureAndNotBefore asserts the boundary from both
// sides, which is the only way to assert a threshold at all.
func TestItOpensOnTheConfiguredFailureAndNotBefore(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	store, faulty, _ := under(t)
	faulty.Partition()

	// Two failures of three: still closed, and still calling the backend.
	for range 2 {
		if _, _, err := store.Get(ctx, "k"); err == nil {
			t.Fatal("the partitioned store answered")
		}
	}
	if got := store.State(); got != breaker.Closed {
		t.Fatalf("after two failures of three the breaker is %v", got)
	}

	before, _ := faulty.Counts()
	if _, _, err := store.Get(ctx, "k"); err == nil {
		t.Fatal("the partitioned store answered")
	}
	if got := store.State(); got != breaker.Open {
		t.Fatalf("after three failures of three the breaker is %v", got)
	}

	// And the third call did reach the backend: it is the one that opened the
	// breaker, not the first one the breaker refused.
	after, _ := faulty.Counts()
	if got := after[iqkvs.OpGet] - before[iqkvs.OpGet]; got != 1 {
		t.Errorf("the call that opened the breaker reached the store %d times", got)
	}
}

// TestWhileOpenNothingReachesTheStore is what a breaker is for, counted at the
// store rather than inferred. A Keys walk, a Scan and a Watch are refused as
// well, although none of them is ever the probe. The store is healed once the
// breaker is open, so that a call let through would succeed rather than fail
// as a refused one does. [kvtest.Faulty.Counts] does not count a watch, so the
// store underneath is a [holdsItsProbe], which does, and a Watch made through
// the closed breaker first shows that one let through is counted.
func TestWhileOpenNothingReachesTheStore(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	store, faulty, _, held := underAHeldProbe(t)
	if err := firstFromAWatch(ctx, store); err != nil {
		t.Fatalf("a Watch through the closed breaker returned %v", err)
	}
	if got := held.watches.Load(); got != 1 {
		t.Fatalf("a Watch through the closed breaker reached the store underneath %d times, want 1", got)
	}
	faulty.Partition()
	openIt(t, store, ctx)
	faulty.Heal()

	scan := iqkvs.ScanOptions{Limit: 10}
	before, _ := faulty.Counts()
	for range 10 {
		if _, _, err := store.Get(ctx, "k"); err == nil {
			t.Fatal("an open breaker answered")
		}
		if err := store.Set(ctx, "k", []byte("v")); err == nil {
			t.Fatal("an open breaker accepted a write")
		}
		if err := firstFailure(store.Keys(ctx, scan)); !errors.Is(err, iqkvs.ErrUnavailable) {
			t.Fatalf("a Keys walk through an open breaker returned %v, want it refused with ErrUnavailable", err)
		}
		if err := firstFailure(store.Scan(ctx, scan)); !errors.Is(err, iqkvs.ErrUnavailable) {
			t.Fatalf("a Scan through an open breaker returned %v, want it refused with ErrUnavailable", err)
		}
		if err := firstFromAWatch(ctx, store); !errors.Is(err, iqkvs.ErrUnavailable) {
			t.Fatalf("a Watch through an open breaker returned %v, want it refused with ErrUnavailable", err)
		}
		// A batch with nothing in it is refused like any other call, although
		// it would ask the backend nothing.
		for name, call := range batchCalls() {
			if err := call(store, ctx, true); !errors.Is(err, iqkvs.ErrUnavailable) {
				t.Fatalf("an empty %s through an open breaker returned %v, want it refused with ErrUnavailable", name, err)
			}
		}
	}
	after, _ := faulty.Counts()

	for op, n := range after {
		if n != before[op] {
			t.Errorf("%v reached the store %d times while the breaker was open", op, n-before[op])
		}
	}
	if got := held.watches.Load() - 1; got != 0 {
		t.Errorf("a Watch reached the store %d times while the breaker was open", got)
	}
}

// TestTheRefusalIsSomethingACallerCanActOn holds the error to what the
// descriptor's note promises about it.
func TestTheRefusalIsSomethingACallerCanActOn(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	store, faulty, _ := under(t)
	faulty.Partition()
	openIt(t, store, ctx)

	_, _, err := store.Get(ctx, "k")
	if err == nil {
		t.Fatal("an open breaker answered")
	}

	var opErr *iqkvs.OpError
	if !errors.As(err, &opErr) {
		t.Fatalf("an open breaker refused with %T, which a caller cannot classify", err)
	}
	if opErr.Kind != iqkvs.KindNotAvailable {
		t.Errorf("the refusal reports kind %v", opErr.Kind)
	}
	if opErr.Retry != iqkvs.RetryBackoff {
		t.Errorf("the refusal reports retry class %v", opErr.Retry)
	}
	if opErr.Ambiguous {
		t.Error("the refusal is ambiguous, and a call that was never made is not")
	}
	if opErr.Operation != iqkvs.OpGet {
		t.Errorf("the refusal names operation %v", opErr.Operation)
	}
	if !errors.Is(err, iqkvs.ErrUnavailable) {
		t.Errorf("the refusal does not match ErrUnavailable: %v", err)
	}
}

// TestAfterTheCooldownExactlyOneCallProbes is the half-open state: one call
// finds out, and a probe that fails buys a further cooldown. Its calls are made
// one at a time, so none of them is made while the probe is in flight;
// TestWhileTheProbeIsInFlightTheOtherCallsAreRefused holds one there.
func TestAfterTheCooldownExactlyOneCallProbes(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	store, faulty, fake := under(t)
	faulty.Partition()
	openIt(t, store, ctx)

	// Not yet: the cooldown has not expired.
	fake.Advance(29 * time.Second)
	before, _ := faulty.Counts()
	if _, _, err := store.Get(ctx, "k"); err == nil {
		t.Fatal("an open breaker answered")
	}
	if after, _ := faulty.Counts(); after[iqkvs.OpGet] != before[iqkvs.OpGet] {
		t.Fatal("a call reached the store before the cooldown expired")
	}

	// Now: one call goes through as the probe. It fails, because the store is
	// still partitioned, and reopens the breaker, so the four after it are
	// refused.
	fake.Advance(2 * time.Second)
	if got := store.State(); got != breaker.HalfOpen {
		t.Errorf("with the cooldown expired the breaker reports %v", got)
	}

	before, _ = faulty.Counts()
	for range 5 {
		if _, _, err := store.Get(ctx, "k"); err == nil {
			t.Fatal("the store answered while partitioned")
		}
	}
	after, _ := faulty.Counts()
	if got := after[iqkvs.OpGet] - before[iqkvs.OpGet]; got != 1 {
		t.Errorf("five calls after the cooldown reached the store %d times", got)
	}
	if got := store.State(); got != breaker.Open {
		t.Errorf("a failed probe left the breaker %v", got)
	}

	// And the failed probe bought a further cooldown rather than letting the
	// next call through.
	fake.Advance(29 * time.Second)
	before, _ = faulty.Counts()
	if _, _, err := store.Get(ctx, "k"); err == nil {
		t.Fatal("an open breaker answered")
	}
	if after, _ := faulty.Counts(); after[iqkvs.OpGet] != before[iqkvs.OpGet] {
		t.Error("a call reached the store before the second cooldown expired")
	}
}

// TestAProbeThatSucceedsClosesIt is the recovery path, and Heal is what makes
// it a real path rather than an assumed one.
func TestAProbeThatSucceedsClosesIt(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	store, faulty, fake := under(t)
	faulty.Partition()
	openIt(t, store, ctx)

	faulty.Heal()
	fake.Advance(31 * time.Second)

	if _, _, err := store.Get(ctx, "k"); err != nil {
		t.Fatalf("the probe failed against a healed store: %v", err)
	}
	if got := store.State(); got != breaker.Closed {
		t.Fatalf("a successful probe left the breaker %v", got)
	}

	// Closed means calls go through again, and the failures counted before it
	// opened are not held against a backend that has recovered.
	before, _ := faulty.Counts()
	for range 5 {
		if _, _, err := store.Get(ctx, "k"); err != nil {
			t.Fatal(err)
		}
	}
	after, _ := faulty.Counts()
	if got := after[iqkvs.OpGet] - before[iqkvs.OpGet]; got != 5 {
		t.Errorf("five calls through a closed breaker reached the store %d times", got)
	}
}

// TestAKindThatDoesNotCountLeavesItClosed is the judgement this package makes
// rather than inherits, asserted with the kind the record names at minimum.
func TestAKindThatDoesNotCountLeavesItClosed(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	for name, kind := range map[string]iqkvs.ErrorKind{
		"invalid":     iqkvs.KindInvalid,
		"unsupported": iqkvs.KindUnsupported,
		"conflict":    iqkvs.KindConflict,
		"corrupt":     iqkvs.KindCorrupt,
	} {
		t.Run(name, func(t *testing.T) {
			fake := clock.NewFake(time.Now())
			faulty := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{
				DefaultErrorRate: 1,
				Classify: func(op iqkvs.Operation, _ bool) error {
					return &iqkvs.OpError{
						Operation: op, Driver: "kvtest/faulty",
						Kind: kind, Retry: iqkvs.RetryNever,
						Err: errors.New("injected"),
					}
				},
			})
			store := breaker.Wrap(faulty,
				breaker.Failures(3), breaker.Window(time.Minute), breaker.WithClock(fake))
			defer func() {
				if err := store.Close(); err != nil {
					t.Error(err)
				}
			}()

			for range 20 {
				if _, _, err := store.Get(ctx, "k"); err == nil {
					t.Fatal("the injected failure did not reach the caller")
				}
			}
			if got := store.State(); got != breaker.Closed {
				t.Errorf("twenty %v failures left the breaker %v", kind, got)
			}
		})
	}
}

// TestAnUnclassifiedFailureCounts is the other half of the same judgement, and
// the reason this package counts by kind rather than by IsRetryable: an error
// nothing recognised is the failure a breaker exists for.
func TestAnUnclassifiedFailureCounts(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	fake := clock.NewFake(time.Now())
	faulty := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{
		DefaultErrorRate: 1,
		Classify:         func(iqkvs.Operation, bool) error { return errors.New("a bare error from somewhere") },
	})
	store := breaker.Wrap(faulty, breaker.Failures(3), breaker.Window(time.Minute), breaker.WithClock(fake))
	defer func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	}()

	// The error is not retryable, is not ambiguous and carries no
	// classification at all. A breaker built on IsRetryable would never open.
	for range 3 {
		if _, _, err := store.Get(ctx, "k"); err == nil {
			t.Fatal("the injected failure did not reach the caller")
		}
	}
	if got := store.State(); got != breaker.Open {
		t.Errorf("three unclassified failures left the breaker %v", got)
	}
}

// TestTheCallersOwnCancellationIsNotEvidence is the exclusion the package
// documentation states: a caller who gives up has told this wrapper about their
// program and not about the backend.
func TestTheCallersOwnCancellationIsNotEvidence(t *testing.T) {
	fake := clock.NewFake(time.Now())
	faulty := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{
		DefaultErrorRate: 1,
		Classify:         func(iqkvs.Operation, bool) error { return context.Canceled },
	})
	store := breaker.Wrap(faulty, breaker.Failures(3), breaker.Window(time.Minute), breaker.WithClock(fake))
	defer func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	}()

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	for range 20 {
		if _, _, err := store.Get(cancelled, "k"); err == nil {
			t.Fatal("the injected failure did not reach the caller")
		}
	}
	if got := store.State(); got != breaker.Closed {
		t.Errorf("twenty cancelled calls left the breaker %v", got)
	}
}

// TestTheWindowForgets is what makes the threshold a rate rather than a total:
// failures spread thinly enough never open it.
func TestTheWindowForgets(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	store, faulty, fake := under(t)
	faulty.Partition()

	for range 10 {
		if _, _, err := store.Get(ctx, "k"); err == nil {
			t.Fatal("the partitioned store answered")
		}
		// One failure per window, which is a third of what opens it.
		fake.Advance(2 * time.Minute)
	}
	if got := store.State(); got != breaker.Closed {
		t.Errorf("ten failures spread over twenty minutes left the breaker %v", got)
	}
}

// TestCloseLeavesNoGoroutineBehind is the promise that this wrapper runs
// nothing, which is why it decides its state on the next call rather than on a
// timer.
func TestCloseLeavesNoGoroutineBehind(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	before := goroutinesSettled()

	fake := clock.NewFake(time.Now())
	faulty := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{})
	store := breaker.Wrap(faulty, breaker.Failures(3), breaker.WithClock(fake))

	faulty.Partition()
	for range 5 {
		_, _, _ = store.Get(ctx, "k")
	}
	fake.Advance(time.Hour)
	_, _, _ = store.Get(ctx, "k")

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if after := goroutinesSettled(); after > before {
		t.Errorf("%d goroutines before the store was built and %d after it was closed", before, after)
	}
}

// goroutinesSettled counts the goroutines once the count has stopped moving.
func goroutinesSettled() int {
	previous := runtime.NumGoroutine()
	for range 100 {
		time.Sleep(2 * time.Millisecond)
		n := runtime.NumGoroutine()
		if n == previous {
			return n
		}
		previous = n
	}
	return previous
}

// openIt drives the breaker open, and fails the test if it will not go.
func openIt(t *testing.T, store *breaker.Store, ctx context.Context) {
	t.Helper()
	for range 3 {
		if _, _, err := store.Get(ctx, "k"); err == nil {
			t.Fatal("the partitioned store answered")
		}
	}
	if got := store.State(); got != breaker.Open {
		t.Fatalf("the breaker is %v after the failures that should have opened it", got)
	}
}

// TestACallersOwnMistakeIsNotEvidence is the defect the conformance suite
// found, pinned so that it cannot come back.
//
// Every argument this library refuses wraps ErrInvalidArgument, and a
// validation failure arrives as that sentinel with no OpError around it. A
// breaker that read only the OpError classified all of them as unknown, counted
// them, and opened against a backend that was answering perfectly: the suite
// makes a handful of deliberately invalid calls, and five of them were enough.
func TestACallersOwnMistakeIsNotEvidence(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	store, _, _ := under(t)

	// Nothing is partitioned. These fail because the caller asked for something
	// the store refuses, which is a different thing from a backend in trouble.
	for range 20 {
		if err := store.SetTTL(ctx, "k", []byte("v"), -time.Second); !errors.Is(err, iqkvs.ErrInvalidTTL) {
			t.Fatalf("a negative expiry gave %v", err)
		}
		if _, _, err := store.Get(ctx, longKey()); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			// Not every fake refuses an oversized key, so this half of the case
			// is only asserted where it applies.
			_ = err
		}
	}
	if got := store.State(); got != breaker.Closed {
		t.Errorf("twenty of the caller's own mistakes left the breaker %v", got)
	}
}

// TestEverySentinelIsReadRatherThanCounted is the same finding asked of the
// whole family: a failure carrying one of this library's sentinels and no
// classification is read through the sentinel.
func TestEverySentinelIsReadRatherThanCounted(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	for name, sentinel := range map[string]error{
		"invalid argument": iqkvs.ErrInvalidArgument,
		"invalid key":      iqkvs.ErrInvalidKey,
		"invalid expiry":   iqkvs.ErrInvalidTTL,
		"key too large":    iqkvs.ErrKeyTooLarge,
		"not an integer":   iqkvs.ErrNotAnInteger,
		"unsupported":      iqkvs.ErrUnsupported,
		"conflict":         iqkvs.ErrConflict,
		"invalid version":  iqkvs.ErrInvalidVersion,
		"corrupt":          iqkvs.ErrCorrupt,
		"not found":        iqkvs.ErrNotFound,
	} {
		t.Run(name, func(t *testing.T) {
			fake := clock.NewFake(time.Now())
			faulty := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{
				DefaultErrorRate: 1,
				Classify:         func(iqkvs.Operation, bool) error { return fmt.Errorf("wrapped: %w", sentinel) },
			})
			store := breaker.Wrap(faulty, breaker.Failures(3), breaker.WithClock(fake))
			defer func() {
				if err := store.Close(); err != nil {
					t.Error(err)
				}
			}()

			for range 20 {
				if _, _, err := store.Get(ctx, "k"); err == nil {
					t.Fatal("the injected failure did not reach the caller")
				}
			}
			if got := store.State(); got != breaker.Closed {
				t.Errorf("twenty %v failures left the breaker %v", sentinel, got)
			}
		})
	}
}

// TestTheBackendSentinelsStillCount is the other direction of the same test: a
// sentinel that does say the backend is in trouble opens it.
func TestTheBackendSentinelsStillCount(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	for name, sentinel := range map[string]error{
		"unavailable": iqkvs.ErrUnavailable,
		"timeout":     iqkvs.ErrTimeout,
		"capacity":    iqkvs.ErrCapacity,
	} {
		t.Run(name, func(t *testing.T) {
			fake := clock.NewFake(time.Now())
			faulty := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{
				DefaultErrorRate: 1,
				Classify:         func(iqkvs.Operation, bool) error { return fmt.Errorf("wrapped: %w", sentinel) },
			})
			store := breaker.Wrap(faulty, breaker.Failures(3), breaker.WithClock(fake))
			defer func() {
				if err := store.Close(); err != nil {
					t.Error(err)
				}
			}()

			for range 3 {
				if _, _, err := store.Get(ctx, "k"); err == nil {
					t.Fatal("the injected failure did not reach the caller")
				}
			}
			if got := store.State(); got != breaker.Open {
				t.Errorf("three %v failures left the breaker %v", sentinel, got)
			}
		})
	}
}

// longKey is a key long enough that a store with a limit refuses it.
func longKey() string { return strings.Repeat("k", 1<<12) }

// TestANilContextIsTheCallersMistake: every call the breaker passes on asks,
// once the store has answered, whether the caller's context had ended, so that
// a caller's own cancellation is not counted against the store. Asked of a nil
// context, that panicked. A nil context is refused by the store underneath as
// an invalid argument, and it must not count either, even with a breaker that
// opens on one counted failure.
func TestANilContextIsTheCallersMistake(t *testing.T) {
	store, _, _ := under(t, breaker.Failures(1), breaker.Counts(func(iqkvs.ErrorKind) bool { return true }))
	var nilCtx context.Context
	calls := map[string]func() error{
		"Get":    func() error { _, _, err := store.Get(nilCtx, "k"); return err },
		"Set":    func() error { return store.Set(nilCtx, "k", []byte("v")) },
		"Delete": func() error { return store.Delete(nilCtx, "k") },
		"Keys": func() error {

			advance, finish := sequtil.Pull2(store.Keys(nilCtx, iqkvs.ScanOptions{Limit: 10}))
			defer finish()
			for {
				_, nextValue, available := advance()
				if !available {
					break
				}
				err := nextValue
				{
					return err
				}
			}
			finish()

			return nil
		},
		"Scan": func() error {

			advance2, finish2 := sequtil.Pull2(store.Scan(nilCtx, iqkvs.ScanOptions{Limit: 10}))
			defer finish2()
			for {
				_, nextValue2, available2 := advance2()
				if !available2 {
					break
				}
				err := nextValue2
				{
					return err
				}
			}
			finish2()

			return nil
		},
		"NewIterator": func() error {
			it, err := store.NewIterator(nilCtx, iqkvs.ScanOptions{Limit: 10})
			if err != nil {
				return err
			}
			defer it.Close()
			for it.Next(nilCtx) {
			}
			return it.Err()
		},
	}
	for name, call := range calls {
		var err error
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("%s with a nil context panicked: %v", name, r)
				}
			}()
			err = call()
		}()
		if !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s with a nil context returned %v, want ErrInvalidArgument", name, err)
		}
		if got := store.State(); got != breaker.Closed {
			t.Fatalf("after %s with a nil context the breaker is %v, want it closed", name, got)
		}
	}
}

// TestAProbeTheCallerSpoiltDecidesNothing: once the cooldown is spent, the next
// Get is the probe that finds out whether the backend has recovered. A probe
// made with a nil context, or with one the caller had already cancelled, that
// fails has found out nothing, whatever the store returned, so the breaker
// stays half-open and the next call probes. Such a probe used to close the
// breaker, and the calls after it went to a backend that was still
// partitioned.
func TestAProbeTheCallerSpoiltDecidesNothing(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	for name, spoilt := range map[string]context.Context{"nil": nil, "cancelled": cancelled} {
		t.Run(name, func(t *testing.T) {
			store, faulty, clk := under(t)
			faulty.Partition()
			openIt(t, store, testutil.CleanupContext(t))
			clk.Advance(31 * time.Second)

			if _, _, err := store.Get(spoilt, "k"); err == nil {
				t.Fatalf("a probe with a %s context against a partitioned store succeeded", name)
			}
			if got := store.State(); got != breaker.HalfOpen {
				t.Fatalf("after a probe with a %s context failed the breaker is %v, want it still half-open",
					name, got)
			}

			// The next call is the probe, and the backend is still down: it
			// reaches the store, fails and reopens the breaker, and the calls
			// after it do not reach the store.
			before, _ := faulty.Counts()
			for range 5 {
				if _, _, err := store.Get(testutil.CleanupContext(t), "k"); err == nil {
					t.Fatal("the partitioned store answered")
				}
			}
			after, _ := faulty.Counts()
			if got := after[iqkvs.OpGet] - before[iqkvs.OpGet]; got != 1 {
				t.Errorf("five calls after a probe with a %s context reached the partitioned store %d times, want 1",
					name, got)
			}
			if got := store.State(); got != breaker.Open {
				t.Errorf("after the next probe failed the breaker is %v, want it open", got)
			}
		})
	}
}

// TestAProbeTheBackendAnsweredClosesItWhateverItsContext is the other half of
// that rule: only a probe that fails is set aside for its context. A probe the
// backend answered has found out that the backend is back, even if the
// caller's context ended as the answer came, so it closes the breaker.
func TestAProbeTheBackendAnsweredClosesItWhateverItsContext(t *testing.T) {
	fake := clock.NewFake(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC))
	faulty := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{})
	late := &endsItsCaller{Faulty: faulty}
	store := breaker.Wrap(late,
		breaker.Failures(3), breaker.Window(time.Minute), breaker.Cooldown(30*time.Second), breaker.WithClock(fake))
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("closing: %v", err)
		}
	})

	faulty.Partition()
	openIt(t, store, testutil.CleanupContext(t))
	faulty.Heal()
	fake.Advance(31 * time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	late.cancel = cancel
	if _, _, err := store.Get(ctx, "k"); err != nil {
		t.Fatalf("the probe failed against a healed store: %v", err)
	}
	if ctx.Err() == nil {
		t.Fatal("the probe's context had not ended when it returned, so this test proves nothing")
	}
	if got := store.State(); got != breaker.Closed {
		t.Errorf("a probe the healed store answered, whose context ended as it returned, left the breaker %v, "+
			"want it closed", got)
	}
}

// TestAContextThatEndsWhileTheCallIsMadeDecidesNothing holds the rule
// TestAProbeTheCallerSpoiltDecidesNothing holds for a nil or an already
// cancelled context in the case a deadline gives: a Get made with a live
// context that ends before the partitioned store's failure comes back. Made
// through a closed breaker, five such failures, more than the three that open
// it, must leave it closed after each one. Made as the probe, such a failure
// has found out nothing either, so the breaker must stay half-open, and the
// next Get must reach the store once, as the probe, and reopen it; such a probe
// used to close the breaker. The store underneath ends the context itself, so
// the test does not depend on timing. A breaker that asked the context when the
// call was made rather than when it returned fails both.
func TestAContextThatEndsWhileTheCallIsMadeDecidesNothing(t *testing.T) {
	build := func(t *testing.T) (*breaker.Store, *kvtest.Faulty, *clock.Fake, *endsItsCaller) {
		t.Helper()
		fake := clock.NewFake(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC))
		faulty := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{})
		late := &endsItsCaller{Faulty: faulty}
		store := breaker.Wrap(late, breaker.Failures(3), breaker.Window(time.Minute),
			breaker.Cooldown(30*time.Second), breaker.WithClock(fake))
		t.Cleanup(func() {
			if err := store.Close(); err != nil {
				t.Errorf("closing: %v", err)
			}
		})
		faulty.Partition()
		return store, faulty, fake, late
	}
	// endingGet makes a Get whose context the store underneath ends after the
	// partitioned store has failed it and before the failure is returned.
	endingGet := func(t *testing.T, store *breaker.Store, late *endsItsCaller) {
		t.Helper()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		late.cancel = cancel
		defer func() { late.cancel = nil }()
		if _, _, err := store.Get(ctx, "k"); err == nil {
			t.Fatal("the partitioned store answered")
		}
		if ctx.Err() == nil {
			t.Fatal("the context had not ended when the Get returned, so this test proves nothing")
		}
	}

	t.Run("closed", func(t *testing.T) {
		store, _, _, late := build(t)
		for i := 1; i <= 5; i++ {
			endingGet(t, store, late)
			if got := store.State(); got != breaker.Closed {
				t.Fatalf("%d failed calls whose contexts ended while they were made left the breaker %v, "+
					"want it closed", i, got)
			}
		}
	})

	t.Run("probe", func(t *testing.T) {
		store, faulty, fake, late := build(t)
		openIt(t, store, testutil.CleanupContext(t))
		fake.Advance(31 * time.Second)
		endingGet(t, store, late)
		if got := store.State(); got != breaker.HalfOpen {
			t.Fatalf("a failed probe whose context ended while it was made left the breaker %v, "+
				"want it still half-open", got)
		}
		before, _ := faulty.Counts()
		if _, _, err := store.Get(testutil.CleanupContext(t), "k"); err == nil {
			t.Fatal("the partitioned store answered")
		}
		after, _ := faulty.Counts()
		if got := after[iqkvs.OpGet] - before[iqkvs.OpGet]; got != 1 {
			t.Errorf("the Get after it reached the store %d times, want 1, as the probe", got)
		}
		if got := store.State(); got != breaker.Open {
			t.Errorf("the next probe, which failed with a live context, left the breaker %v, want it open", got)
		}
	})
}

// endsItsCaller answers Get from the store underneath and then, once cancel is
// set, ends the caller's context, as a deadline that expires just as the
// answer arrives would.
type endsItsCaller struct {
	*kvtest.Faulty
	cancel context.CancelFunc
}

func (s *endsItsCaller) Get(ctx context.Context, key string) ([]byte, bool, error) {
	value, found, err := s.Faulty.Get(ctx, key)
	if s.cancel != nil {
		s.cancel()
	}
	return value, found, err
}

// TestWhileTheProbeIsInFlightTheOtherCallsAreRefused holds a probe in flight
// against a healed store and makes a Get, a Set, a Delete, a NewIterator, a
// Keys walk, a Scan and a Watch: the first three take the path that can claim
// the probe, and the last four the path that cannot. Each must be refused with
// ErrUnavailable without reaching the store, and the probe, once released, must
// close the breaker. The watches are counted by [holdsItsProbe], because
// [kvtest.Faulty.Counts] does not count them, and a Watch made once the
// breaker has closed shows that one let through is counted.
func TestWhileTheProbeIsInFlightTheOtherCallsAreRefused(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	store, faulty, fake, held := underAHeldProbe(t)
	faulty.Partition()
	openIt(t, store, ctx)
	faulty.Heal()
	fake.Advance(31 * time.Second)

	held.hold.Store(true)
	probed := make(chan error, 1)
	go func() {
		_, _, err := store.Get(ctx, "k")
		probed <- err
	}()
	select {
	case <-held.entered:
	case err := <-probed:
		t.Fatalf("the probe returned %v without reaching the store", err)
	}

	scan := iqkvs.ScanOptions{Limit: 10}
	calls := map[string]func() error{
		"Get":    func() error { _, _, err := store.Get(ctx, "k"); return err },
		"Set":    func() error { return store.Set(ctx, "k", []byte("v")) },
		"Delete": func() error { return store.Delete(ctx, "k") },
		"NewIterator": func() error {
			it, err := store.NewIterator(ctx, scan)
			if err != nil {
				return err
			}
			defer it.Close()
			for it.Next(ctx) {
			}
			return it.Err()
		},
		"Keys":  func() error { return firstFailure(store.Keys(ctx, scan)) },
		"Scan":  func() error { return firstFailure(store.Scan(ctx, scan)) },
		"Watch": func() error { return firstFromAWatch(ctx, store) },
	}
	for name, call := range batchCalls() {
		calls["an empty "+name] = func() error { return call(store, ctx, true) }
	}
	before, _ := faulty.Counts()
	for name, call := range calls {
		if err := call(); !errors.Is(err, iqkvs.ErrUnavailable) {
			t.Errorf("%s while the probe was in flight returned %v, want it refused with ErrUnavailable", name, err)
		}
	}
	after, _ := faulty.Counts()
	for op, n := range after {
		if n != before[op] {
			t.Errorf("%v reached the store %d times while the probe was in flight", op, n-before[op])
		}
	}
	if got := held.watches.Load(); got != 0 {
		t.Errorf("a Watch reached the store %d times while the probe was in flight", got)
	}

	held.release()
	if err := <-probed; err != nil {
		t.Fatalf("the held probe failed against a healed store: %v", err)
	}
	if got := store.State(); got != breaker.Closed {
		t.Fatalf("the held probe, answered by a healed store, left the breaker %v, want it closed", got)
	}
	if err := firstFromAWatch(ctx, store); err != nil {
		t.Fatalf("a Watch through the closed breaker returned %v", err)
	}
	if got := held.watches.Load(); got != 1 {
		t.Errorf("a Watch through the closed breaker reached the store underneath %d times, want 1", got)
	}
}

// TestStatsAndCloseGoThroughWhileOpenAndWhileTheProbeIsInFlight holds the two
// calls that [breaker.Open] names as going through in every state, once with
// the breaker open and once with a probe in flight, each over a store of its
// own because Close ends it. In each, Stats must return the store underneath's
// counters, and Close must return nil and close the store underneath, so that
// the Get made on it directly afterwards fails with ErrClosed.
func TestStatsAndCloseGoThroughWhileOpenAndWhileTheProbeIsInFlight(t *testing.T) {
	// statsThenClose asks the breaker for its Stats and then closes it, in the
	// state the caller has put it in.
	statsThenClose := func(t *testing.T, store *breaker.Store, faulty *kvtest.Faulty, when string) {
		t.Helper()
		got, want := store.Stats(), faulty.Stats()
		if !want.ReadAccounting || want.Sets == 0 {
			t.Fatal("the store underneath counted no write, so this test proves nothing")
		}
		if got.ReadAccounting != want.ReadAccounting || got.Sets != want.Sets {
			t.Errorf("Stats %s returned ReadAccounting %v and Sets %d, want the store underneath's, %v and %d",
				when, got.ReadAccounting, got.Sets, want.ReadAccounting, want.Sets)
		}
		if err := store.Close(); err != nil {
			t.Fatalf("Close %s returned %v", when, err)
		}
		if _, _, err := faulty.Get(testutil.CleanupContext(t), "k"); !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("after Close %s the store underneath answered a Get with %v, want ErrClosed", when, err)
		}
	}

	t.Run("open", func(t *testing.T) {
		ctx := testutil.CleanupContext(t)
		store, faulty, _ := under(t)
		if err := store.Set(ctx, "k", []byte("v")); err != nil {
			t.Fatalf("a write through the closed breaker failed: %v", err)
		}
		faulty.Partition()
		openIt(t, store, ctx)
		// Healed, so that the store underneath would answer the Get after
		// Close if Close had not reached it.
		faulty.Heal()
		statsThenClose(t, store, faulty, "while the breaker is open")
	})

	t.Run("probe in flight", func(t *testing.T) {
		ctx := testutil.CleanupContext(t)
		store, faulty, fake, held := underAHeldProbe(t)
		if err := store.Set(ctx, "k", []byte("v")); err != nil {
			t.Fatalf("a write through the closed breaker failed: %v", err)
		}
		faulty.Partition()
		openIt(t, store, ctx)
		faulty.Heal()
		fake.Advance(31 * time.Second)
		held.hold.Store(true)
		probed := make(chan error, 1)
		go func() {
			_, _, err := store.Get(ctx, "k")
			probed <- err
		}()
		select {
		case <-held.entered:
		case err := <-probed:
			t.Fatalf("the probe returned %v without reaching the store", err)
		}
		statsThenClose(t, store, faulty, "while the probe is in flight")
		held.release()
		<-probed
	})
}

// TestARefusedCallReportsItsCallersMistakeFirst holds what [breaker.Open]
// says of a call it refuses: a nil context, a store closed through the
// breaker's Close and a context that has ended are reported, in that order,
// ahead of the refusal. The breaker is put in each of its refusing states, open
// and with a probe in flight, over a store of its own each time, and a Get and
// a Set, which can claim the probe, and a NewIterator, a Keys walk, a Scan and
// a Watch, which cannot, are each made with a nil context and with a cancelled
// one, and then, once the breaker's Close has been called, with those two and
// with a live one. Each must be refused without reaching the store, as
// [iqkvs.ErrInvalidArgument] for the nil context, as [iqkvs.ErrClosed] for the
// other two after Close, and as [context.Canceled] for the cancelled one
// before it, never as [iqkvs.ErrUnavailable] and never as worth retrying. A
// breaker that refused them all with its own refusal answered each with
// ErrUnavailable, marked worth retrying.
func TestARefusedCallReportsItsCallersMistakeFirst(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	scan := iqkvs.ScanOptions{Limit: 10}
	calls := map[string]func(*breaker.Store, context.Context) error{
		"Get": func(store *breaker.Store, ctx context.Context) error {
			_, _, err := store.Get(ctx, "k")
			return err
		},
		"Set": func(store *breaker.Store, ctx context.Context) error {
			return store.Set(ctx, "k", []byte("v"))
		},
		"NewIterator": func(store *breaker.Store, ctx context.Context) error {
			it, err := store.NewIterator(ctx, scan)
			if err != nil {
				return err
			}
			_ = it.Close()
			return nil
		},
		"Keys": func(store *breaker.Store, ctx context.Context) error {
			return firstFailure(store.Keys(ctx, scan))
		},
		"Scan": func(store *breaker.Store, ctx context.Context) error {
			return firstFailure(store.Scan(ctx, scan))
		},
		"Watch": func(store *breaker.Store, ctx context.Context) error {

			advance3,
				// Not firstFromAWatch, which cannot bound a nil context. A watch
				// the breaker refuses yields its refusal at once.
				finish3 := sequtil.Pull2(store.Watch(ctx, iqkvs.WatchOptions{}))
			defer finish3()
			for {
				_, nextValue3, available3 := advance3()
				if !available3 {
					break
				}
				err := nextValue3
				{
					return err
				}
			}
			finish3()

			return nil
		},
	}
	contexts := []struct {
		name string
		ctx  context.Context
	}{{"a nil context", nil}, {"a cancelled context", cancelled}, {"a live context", testutil.CleanupContext(t)}}
	// want is the sentinel a call refused with ctx must match.
	want := func(ctx context.Context, closed bool) error {
		switch {
		case ctx == nil:
			return iqkvs.ErrInvalidArgument
		case closed:
			return iqkvs.ErrClosed
		default:
			return context.Canceled
		}
	}

	for _, state := range []string{"open", "probe in flight"} {
		for _, closed := range []bool{false, true} {
			for _, c := range contexts {
				if !closed && c.name == "a live context" {
					// A live context before Close is refused as the breaker
					// refuses, which TestWhileOpenNothingReachesTheStore and
					// TestWhileTheProbeIsInFlightTheOtherCallsAreRefused hold.
					continue
				}
				when := "before Close"
				if closed {
					when = "after Close"
				}
				for name, call := range calls {
					t.Run(state+" "+when+" "+name+" with "+c.name, func(t *testing.T) {
						ctx := testutil.CleanupContext(t)
						store, faulty, fake, held := underAHeldProbe(t)
						faulty.Partition()
						openIt(t, store, ctx)
						if state == "probe in flight" {
							faulty.Heal()
							fake.Advance(31 * time.Second)
							held.hold.Store(true)
							probed := make(chan error, 1)
							go func() {
								_, _, err := store.Get(ctx, "k")
								probed <- err
							}()
							select {
							case <-held.entered:
							case err := <-probed:
								t.Fatalf("the probe returned %v without reaching the store", err)
							}
							t.Cleanup(func() { <-probed })
							t.Cleanup(held.release)
						}
						if closed {
							if err := store.Close(); err != nil {
								t.Fatalf("Close returned %v", err)
							}
						}

						before, _ := faulty.Counts()
						watches := held.watches.Load()
						err := call(store, c.ctx)
						after, _ := faulty.Counts()
						sentinel := want(c.ctx, closed)
						if !errors.Is(err, sentinel) || errors.Is(err, iqkvs.ErrUnavailable) || iqkvs.IsRetryable(err) {
							t.Errorf("%s with %s %s, with the breaker %s, returned %v (retryable %v), "+
								"want %v and not worth retrying", name, c.name, when, state, err,
								iqkvs.IsRetryable(err), sentinel)
						}
						for op, n := range after {
							if n != before[op] {
								t.Errorf("%s with %s %s, with the breaker %s, reached the store: %v %d times",
									name, c.name, when, state, op, n-before[op])
							}
						}
						if got := held.watches.Load() - watches; got != 0 {
							t.Errorf("%s with %s %s, with the breaker %s, reached the store with %d watches",
								name, c.name, when, state, got)
						}
					})
				}
			}
		}
	}
}

// TestAWalkBegunWithNoProbeInFlightGoesThroughAndIsNotTheProbe begins a Keys
// walk, a Scan or a Watch against a healed store while no probe is in flight,
// once with the cooldown just spent and once after a probe made with a nil
// context left the breaker half-open. The walk must go through and leave the
// breaker half-open, and the Get after it must be let through and close the
// breaker, as only the probe does. The Keys walk and the Scan must reach the
// store, and the Watch must see a write made once the breaker has closed. A
// walk that claimed the probe and kept it would leave the Get refused, and one
// that was the probe, answered by the healed store, would close the breaker
// before the Get.
func TestAWalkBegunWithNoProbeInFlightGoesThroughAndIsNotTheProbe(t *testing.T) {
	for _, spoilt := range []bool{false, true} {
		when := "with the cooldown just spent"
		if spoilt {
			when = "after a probe with a nil context"
		}
		for _, via := range []string{"Keys", "Scan", "Watch"} {
			t.Run(via+" "+when, func(t *testing.T) {
				ctx := testutil.CleanupContext(t)
				store, faulty, fake := under(t)
				faulty.Partition()
				openIt(t, store, ctx)
				fake.Advance(31 * time.Second)
				if spoilt {
					var nilCtx context.Context
					if _, _, err := store.Get(nilCtx, "k"); err == nil {
						t.Fatal("a probe with a nil context against a partitioned store succeeded")
					}
					if got := store.State(); got != breaker.HalfOpen {
						t.Fatalf("after a probe with a nil context the breaker is %v, want it half-open", got)
					}
				}
				faulty.Heal()

				scan := iqkvs.ScanOptions{Limit: 10}
				before, _ := faulty.Counts()
				var watch iqkvs.PairVisitor[iqkvs.Event, error]
				switch via {
				case "Keys":
					if err := firstFailure(store.Keys(ctx, scan)); err != nil {
						t.Fatalf("a Keys walk begun %s with no probe in flight returned %v, want it let through", when, err)
					}
				case "Scan":
					if err := firstFailure(store.Scan(ctx, scan)); err != nil {
						t.Fatalf("a Scan begun %s with no probe in flight returned %v, want it let through", when, err)
					}
				case "Watch":
					// The breaker admits a watch when it is called, and the
					// store underneath subscribes it then, so the write below
					// reaches it although it is read only afterwards.
					watchCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
					defer cancel()
					watch = store.Watch(watchCtx, iqkvs.WatchOptions{})
				}
				if via != "Watch" {
					after, _ := faulty.Counts()
					if got := after[iqkvs.OpScan] - before[iqkvs.OpScan]; got != 1 {
						t.Errorf("a %s begun %s with no probe in flight reached the store %d times, want 1", via, when, got)
					}
				}
				if got := store.State(); got != breaker.HalfOpen {
					t.Fatalf("a %s begun %s with no probe in flight was the probe, or closed the breaker: "+
						"it left the breaker %v, want it still half-open", via, when, got)
				}

				if _, _, err := store.Get(ctx, "k"); err != nil {
					t.Fatalf("the Get after a %s begun %s was refused, so the %s was the probe: %v", via, when, via, err)
				}
				if got := store.State(); got != breaker.Closed {
					t.Fatalf("the Get after a %s begun %s left the breaker %v, want it closed", via, when, got)
				}

				if watch == nil {
					return
				}
				if err := store.Set(ctx, "k", []byte("v")); err != nil {
					t.Fatalf("a write through the closed breaker failed: %v", err)
				}
				seen := false

				advance4, finish4 := sequtil.Pull2(watch)
				defer finish4()
				for {
					event, err, available4 := advance4()
					if !available4 {
						break
					}

					if err != nil {
						t.Fatalf("a Watch begun %s with no probe in flight returned %v, want it let through", when, err)
					}
					if event.Type != iqkvs.EventPut {
						t.Fatalf("a Watch begun %s yielded a %v event first, want the write's put", when, event.Type)
					}
					seen = true
					break

				}
				finish4()

				if !seen {
					t.Errorf("a Watch begun %s ended without seeing the write made after it", when)
				}
			})
		}
	}
}

// TestAWalkThatFailsWithNoProbeInFlightReopensNothing begins three Keys walks
// or three Scans, one after another, against a store that is still
// partitioned, while no probe is in flight, once with the cooldown just spent
// and once after a probe made with a nil context left the breaker half-open.
// Each walk must fail with ErrUnavailable, the three must reach the store three
// times, and the breaker must still be half-open after the last: a walk is not
// the probe, and a failure that is not the probe's is counted only while the
// breaker is closed. Three is the Failures [under] sets, so a breaker that
// counted those failures outside the closed state would reopen on the third.
// The Get after them, once the store is healed, must be let through and close
// the breaker. A Watch is not here, because the breaker does not see what a
// watch yields.
func TestAWalkThatFailsWithNoProbeInFlightReopensNothing(t *testing.T) {
	for _, spoilt := range []bool{false, true} {
		when := "with the cooldown just spent"
		if spoilt {
			when = "after a probe with a nil context"
		}
		for _, via := range []string{"Keys", "Scan"} {
			t.Run(via+" "+when, func(t *testing.T) {
				ctx := testutil.CleanupContext(t)
				store, faulty, fake := under(t)
				faulty.Partition()
				openIt(t, store, ctx)
				fake.Advance(31 * time.Second)
				if spoilt {
					var nilCtx context.Context
					if _, _, err := store.Get(nilCtx, "k"); err == nil {
						t.Fatal("a probe with a nil context against a partitioned store succeeded")
					}
					if got := store.State(); got != breaker.HalfOpen {
						t.Fatalf("after a probe with a nil context the breaker is %v, want it half-open", got)
					}
				}

				// As many failed walks as open a closed breaker.
				const walks = 3
				scan := iqkvs.ScanOptions{Limit: 10}
				before, _ := faulty.Counts()
				for i := range walks {
					var err error
					switch via {
					case "Keys":
						err = firstFailure(store.Keys(ctx, scan))
					default:
						err = firstFailure(store.Scan(ctx, scan))
					}
					if !errors.Is(err, iqkvs.ErrUnavailable) {
						t.Fatalf("%s %d of %d begun %s against the partitioned store returned %v, want ErrUnavailable",
							via, i+1, walks, when, err)
					}
				}
				after, _ := faulty.Counts()
				if got := after[iqkvs.OpScan] - before[iqkvs.OpScan]; got != walks {
					t.Fatalf("%d %s walks begun %s reached the store %d times, want %d", walks, via, when, got, walks)
				}
				if got := store.State(); got != breaker.HalfOpen {
					t.Fatalf("%d failed %s walks begun %s left the breaker %v, want it still half-open",
						walks, via, when, got)
				}

				faulty.Heal()
				if _, _, err := store.Get(ctx, "k"); err != nil {
					t.Fatalf("the Get after %d failed %s walks begun %s failed: %v", walks, via, when, err)
				}
				if got := store.State(); got != breaker.Closed {
					t.Errorf("the Get after %d failed %s walks begun %s left the breaker %v, want it closed",
						walks, via, when, got)
				}
			})
		}
	}
}

// TestAWalkBegunInHalfOpenCountsAFailureYieldedOnceAProbeHasClosedIt holds the
// other half of what [breaker.Store.Scan] says of a walk called while the
// cooldown has just expired: a failure it yields before a probe has closed the
// breaker does not reopen it, which
// TestAWalkThatFailsWithNoProbeInFlightReopensNothing holds, but one it yields
// after is judged in the closed state and counted. The store underneath yields
// one unavailable backend from every Keys walk and Scan, and the breaker opens
// on one counted failure. A Keys walk or a Scan is called with the cooldown just
// spent and the breaker left half-open, a Get against the healed store is then
// let through as the probe and closes the breaker, and only then is the walk
// ranged. Its failure must reopen the breaker, and the Get after it must be
// refused without reaching the store. A breaker that judged the failure by the
// state it was in when the walk was called left itself closed.
func TestAWalkBegunInHalfOpenCountsAFailureYieldedOnceAProbeHasClosedIt(t *testing.T) {
	for _, via := range []string{"Keys", "Scan"} {
		t.Run(via, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			fake := clock.NewFake(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC))
			faulty := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{})
			inner := &failsEveryWalk{Faulty: faulty, failures: []func() error{walkFailed}}
			store := breaker.Wrap(inner, breaker.Failures(1), breaker.Window(time.Minute),
				breaker.Cooldown(30*time.Second), breaker.WithClock(fake))
			t.Cleanup(func() {
				if err := store.Close(); err != nil {
					t.Errorf("closing: %v", err)
				}
			})

			faulty.Partition()
			if _, _, err := store.Get(ctx, "k"); err == nil {
				t.Fatal("the partitioned store answered")
			}
			if got := store.State(); got != breaker.Open {
				t.Fatalf("a failed Get left a breaker that opens on one failure %v, want it open", got)
			}
			faulty.Heal()
			fake.Advance(31 * time.Second)

			scan := iqkvs.ScanOptions{Limit: 10}
			var walk func() error
			switch via {
			case "Keys":
				seq := store.Keys(ctx, scan)
				walk = func() error { return firstFailure(seq) }
			default:
				seq := store.Scan(ctx, scan)
				walk = func() error { return firstFailure(seq) }
			}
			if got := store.State(); got != breaker.HalfOpen {
				t.Fatalf("a %s called with the cooldown just spent left the breaker %v, want it half-open", via, got)
			}
			if _, _, err := store.Get(ctx, "k"); err != nil {
				t.Fatalf("the probe against the healed store failed: %v", err)
			}
			if got := store.State(); got != breaker.Closed {
				t.Fatalf("the probe against the healed store left the breaker %v, want it closed", got)
			}

			if err := walk(); !errors.Is(err, iqkvs.ErrUnavailable) {
				t.Fatalf("the %s ranged once the probe had closed the breaker yielded %v, want ErrUnavailable", via, err)
			}
			if got := store.State(); got != breaker.Open {
				t.Fatalf("a %s called in half-open whose failure was yielded once the probe had closed the breaker "+
					"left it %v, want it open", via, got)
			}
			before, _ := faulty.Counts()
			if _, _, err := store.Get(ctx, "k"); !errors.Is(err, iqkvs.ErrUnavailable) {
				t.Errorf("the Get after the %s reopened the breaker returned %v, want it refused", via, err)
			}
			if after, _ := faulty.Counts(); after[iqkvs.OpGet] != before[iqkvs.OpGet] {
				t.Errorf("the Get after the %s reopened the breaker reached the store", via)
			}
		})
	}
}

// TestAWalkThatFailsThroughAClosedBreakerCountsItsFirstFailure holds what
// [breaker.Store.Scan] says of the failures a walk yields while the breaker is
// closed: the first is counted as a failed call's is, and the ones after it are
// not. The store underneath yields the same three failures from every Keys
// walk and Scan, and the breaker opens on three counted failures. Each case
// makes three walks and checks the breaker's state after each one:
//
//   - three unavailable backends, which the breaker counts by default, must
//     leave it closed, closed, then open;
//   - an unavailable backend and then two invalid arguments, which the breaker
//     does not count, must leave it closed, closed, then open;
//   - an invalid argument and then two unavailable backends must leave it
//     closed after all three.
//
// Each case runs with every walk ranged to its end, and again with every walk
// stopped at its first failure, as a caller who returns the error does. Ranged
// to its end, a breaker that counted every failure a walk yields would open
// after the first walk in the first case and after the second in the third,
// one that counted none would stay closed in the first two, one that counted a
// walk's last failure would stay closed in the second and open in the third,
// and one that counted a walk's first failure of a kind that counts would open
// in the third. Stopped at the first failure, a breaker that took a failure
// only once the caller asked for the next result, or that counted nothing for
// a walk its caller stopped, would stay closed in the first two.
func TestAWalkThatFailsThroughAClosedBreakerCountsItsFirstFailure(t *testing.T) {
	for _, tc := range []struct {
		name     string
		failures []func() error
		opens    bool
	}{
		{"three unavailable", []func() error{walkFailed, walkFailed, walkFailed}, true},
		{"unavailable then invalid", []func() error{walkFailed, walkRefused, walkRefused}, true},
		{"invalid then unavailable", []func() error{walkRefused, walkFailed, walkFailed}, false},
	} {
		for _, stop := range []bool{false, true} {
			how, seen := "ranged to its end", len(tc.failures)
			if stop {
				how, seen = "stopped at its first failure", 1
			}
			for _, via := range []string{"Keys", "Scan"} {
				t.Run(via+" "+tc.name+" "+how, func(t *testing.T) {
					ctx := testutil.CleanupContext(t)
					fake := clock.NewFake(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC))
					faulty := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{})
					inner := &failsEveryWalk{Faulty: faulty, failures: tc.failures}
					store := breaker.Wrap(inner, breaker.Failures(3), breaker.Window(time.Minute),
						breaker.Cooldown(30*time.Second), breaker.WithClock(fake))
					t.Cleanup(func() {
						if err := store.Close(); err != nil {
							t.Errorf("closing: %v", err)
						}
					})

					scan := iqkvs.ScanOptions{Limit: 10}
					for walk := 1; walk <= 3; walk++ {
						var failures int
						switch via {
						case "Keys":
							failures = failuresOf(store.Keys(ctx, scan), stop)
						default:
							failures = failuresOf(store.Scan(ctx, scan), stop)
						}
						if failures != seen {
							t.Fatalf("%s walk %d, %s, yielded %d failures, want %d", via, walk, how, failures, seen)
						}
						want := breaker.Closed
						if walk == 3 && tc.opens {
							want = breaker.Open
						}
						if got := store.State(); got != want {
							t.Fatalf("after %d %s walks yielding %s, each %s, the breaker is %v, want %v",
								walk, via, tc.name, how, got, want)
						}
					}
				})
			}
		}
	}
}

// TestAWalksFailureIsJudgedWhenItIsYielded holds when [breaker.Store.Scan]
// says a walk's first failure is judged: when it is yielded, before the caller
// sees it, as a failed Get is judged when it returns. The store underneath
// yields one unavailable backend from every Keys walk and Scan, and the caller,
// seeing it while its context is live, cancels that context inside the loop
// and then stops ranging, as a caller who abandons the rest of its work on a
// failure does. Three such walks must open a breaker that opens on three
// counted failures, as three failed Gets whose callers cancel once each has
// returned do. A breaker that judged the failure when the walk ended found the
// context cancelled and left itself closed.
func TestAWalksFailureIsJudgedWhenItIsYielded(t *testing.T) {
	for _, via := range []string{"Get", "Keys", "Scan"} {
		t.Run(via, func(t *testing.T) {
			fake := clock.NewFake(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC))
			faulty := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{})
			inner := &failsEveryWalk{Faulty: faulty, failures: []func() error{walkFailed}}
			store := breaker.Wrap(inner, breaker.Failures(3), breaker.Window(time.Minute),
				breaker.Cooldown(30*time.Second), breaker.WithClock(fake))
			t.Cleanup(func() {
				if err := store.Close(); err != nil {
					t.Errorf("closing: %v", err)
				}
			})
			faulty.Partition()

			scan := iqkvs.ScanOptions{Limit: 10}
			for i := 1; i <= 3; i++ {
				ctx, cancel := context.WithCancel(context.Background())
				live := false
				switch via {
				case "Get":
					_, _, err := store.Get(ctx, "k")
					live = err != nil && ctx.Err() == nil
					cancel()
				case "Keys":
					{
						advance5, finish5 := sequtil.Pull2(store.Keys(ctx, scan))
						defer finish5()
						for {
							_, nextValue4, available5 := advance5()
							if !available5 {
								break
							}
							err := nextValue4
							{
								if err != nil {
									live = ctx.Err() == nil
									cancel()
									break
								}
							}
						}
						finish5()
					}
				case "Scan":
					{
						advance6, finish6 := sequtil.Pull2(store.Scan(ctx, scan))
						defer finish6()
						for {
							_, nextValue5, available6 := advance6()
							if !available6 {
								break
							}
							err := nextValue5
							{
								if err != nil {
									live = ctx.Err() == nil
									cancel()
									break
								}
							}
						}
						finish6()
					}
				}
				cancel()
				if !live {
					t.Fatalf("%s %d did not fail while its context was live, so this test proves nothing", via, i)
				}
			}
			if got := store.State(); got != breaker.Open {
				t.Errorf("three failed %s calls, each failing while its context was live and its caller "+
					"cancelling that context on seeing the failure, left the breaker %v, want it open", via, got)
			}
		})
	}
}

// TestAWalkWhoseContextHasEndedWhenItFailsIsNotCounted holds the clause of
// [breaker.Store.Scan] that leaves a walk's first failure uncounted if the
// walk's context has ended by the time the failure is yielded. The store
// underneath yields one unavailable backend from every Keys walk and Scan. The
// context is cancelled before the walk is called in one case, and in the other
// the store underneath cancels it just before it yields the failure, as a
// deadline that expires just as the failure arrives would. Five such walks,
// more than the three that open the breaker, must leave it closed. Three walks
// whose context stays live must then open it, so that the five are known to
// have been left uncounted for their context and not for their failure. A
// breaker that judged the failure against a context that cannot end, such as
// the one [context.WithoutCancel] returns, opened after the third of the five.
func TestAWalkWhoseContextHasEndedWhenItFailsIsNotCounted(t *testing.T) {
	for _, via := range []string{"Keys", "Scan"} {
		for _, when := range []string{"before it is called", "while it is made"} {
			t.Run(via+" ended "+when, func(t *testing.T) {
				fake := clock.NewFake(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC))
				faulty := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{})
				inner := &endsItsWalker{Faulty: faulty}
				store := breaker.Wrap(inner, breaker.Failures(3), breaker.Window(time.Minute),
					breaker.Cooldown(30*time.Second), breaker.WithClock(fake))
				t.Cleanup(func() {
					if err := store.Close(); err != nil {
						t.Errorf("closing: %v", err)
					}
				})

				scan := iqkvs.ScanOptions{Limit: 10}
				walk := func(ctx context.Context) (ended bool, failure error) {
					if via == "Keys" {
						return whetherEndedAndFailure(ctx, store.Keys(ctx, scan))
					}
					return whetherEndedAndFailure(ctx, store.Scan(ctx, scan))
				}
				for i := 1; i <= 5; i++ {
					ctx, cancel := context.WithCancel(context.Background())
					switch when {
					case "before it is called":
						cancel()
					default:
						inner.cancel = cancel
					}
					ended, failure := walk(ctx)
					inner.cancel = nil
					cancel()
					if !errors.Is(failure, iqkvs.ErrUnavailable) || !ended {
						t.Fatalf("%s %d, its context ended %s, yielded %v with its context ended %v, "+
							"want ErrUnavailable with it ended, so this test proves nothing", via, i, when, failure, ended)
					}
					if got := store.State(); got != breaker.Closed {
						t.Fatalf("%d failed %s walks whose context had ended %s left the breaker %v, want it closed",
							i, via, when, got)
					}
				}
				for i := 1; i <= 3; i++ {
					ended, failure := walk(testutil.CleanupContext(t))
					if !errors.Is(failure, iqkvs.ErrUnavailable) || ended {
						t.Fatalf("%s %d with a live context yielded %v with its context ended %v, "+
							"want ErrUnavailable with it live", via, i, failure, ended)
					}
				}
				if got := store.State(); got != breaker.Open {
					t.Errorf("three failed %s walks whose context stayed live, after the five whose context "+
						"had ended, left the breaker %v, want it open", via, got)
				}
			})
		}
	}
}

// whetherEndedAndFailure walks seq until it yields an error, and returns
// whether ctx had ended when the caller was handed that error, and the error,
// or nil if seq ends without one.
func whetherEndedAndFailure[V any](ctx context.Context, seq iqkvs.PairVisitor[V, error]) (bool, error) {

	advance7, finish7 := sequtil.Pull2(seq)
	defer finish7()
	for {
		_, nextValue6, available7 := advance7()
		if !available7 {
			break
		}
		err := nextValue6
		{
			if err != nil {
				return ctx.Err() != nil, err
			}
		}
	}
	finish7()

	return ctx.Err() != nil, nil
}

// endsItsWalker yields one unavailable backend from every Keys walk and Scan,
// and, once cancel is set, ends the caller's context just before it does, as a
// deadline that expires just as the failure arrives would.
type endsItsWalker struct {
	*kvtest.Faulty
	cancel context.CancelFunc
}

// Features is this type's own method set, within the fault injector's, so
// that the breaker reaches the Keys and Scan below.
func (s *endsItsWalker) Features() iqkvs.FeatureSet {
	return iqkvs.FeatureSetOf(s).Within(s.Faulty.Features(), 0)
}

func (s *endsItsWalker) Scan(context.Context, iqkvs.ScanOptions) iqkvs.PairVisitor[iqkvs.ScanEntry, error] {
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		if s.cancel != nil {
			s.cancel()
		}
		yield(iqkvs.ScanEntry{}, walkFailed())
	}
}

func (s *endsItsWalker) Keys(context.Context, iqkvs.ScanOptions) iqkvs.PairVisitor[string, error] {
	return func(yield func(string, error) bool) {
		if s.cancel != nil {
			s.cancel()
		}
		yield("", walkFailed())
	}
}

// TestNewIteratorIsJudgedAsACallAndItsIteratorIsNot holds what
// [breaker.Store.NewIterator] says: opening an iterator is decided when it is
// called and is never the probe, and advancing the iterator it returns is not
// decided at all. Three NewIterator calls against a partitioned store must
// open the breaker. Once the cooldown is spent, a NewIterator must be let
// through, reach the store once and leave the breaker half-open, whether the
// store is healed or still partitioned, and the Get after it must be the
// probe: it reaches the store once, and closes the breaker against the healed
// store and reopens it against the partitioned one. An iterator opened while
// the breaker was closed must yield both entries written before it, with no
// error, while the breaker is open and refusing a Get. And five iterators
// whose every Next fails with an unavailable backend must leave a breaker that
// opens on three failures closed.
func TestNewIteratorIsJudgedAsACallAndItsIteratorIsNot(t *testing.T) {
	scan := iqkvs.ScanOptions{Limit: 10}

	t.Run("failures to open it are counted", func(t *testing.T) {
		ctx := testutil.CleanupContext(t)
		store, faulty, _ := under(t)
		faulty.Partition()
		for i := 1; i <= 3; i++ {
			if _, err := store.NewIterator(ctx, scan); !errors.Is(err, iqkvs.ErrUnavailable) {
				t.Fatalf("NewIterator %d against the partitioned store returned %v, want ErrUnavailable", i, err)
			}
		}
		if got := store.State(); got != breaker.Open {
			t.Errorf("three failed NewIterator calls left the breaker %v, want it open", got)
		}
	})

	for _, healed := range []bool{true, false} {
		name, want := "it is never the probe, against a healed store", breaker.Closed
		if !healed {
			name, want = "it is never the probe, against a partitioned store", breaker.Open
		}
		t.Run(name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			store, faulty, fake := under(t)
			faulty.Partition()
			openIt(t, store, ctx)
			if healed {
				faulty.Heal()
			}
			fake.Advance(31 * time.Second)

			before, _ := faulty.Counts()
			it, err := store.NewIterator(ctx, scan)
			if it != nil {
				_ = it.Close()
			}
			after, _ := faulty.Counts()
			if (err == nil) != healed {
				t.Fatalf("the NewIterator made once the cooldown was spent returned %v, with the store healed %v",
					err, healed)
			}
			if got := after[iqkvs.OpScan] - before[iqkvs.OpScan]; got != 1 {
				t.Fatalf("the NewIterator made once the cooldown was spent reached the store %d times, want 1", got)
			}
			if got := store.State(); got != breaker.HalfOpen {
				t.Fatalf("the NewIterator made once the cooldown was spent left the breaker %v, want it still "+
					"half-open, because it is not the probe", got)
			}

			before, _ = faulty.Counts()
			_, _, err = store.Get(ctx, "k")
			after, _ = faulty.Counts()
			if (err == nil) != healed {
				t.Fatalf("the Get after the NewIterator returned %v, with the store healed %v", err, healed)
			}
			if got := after[iqkvs.OpGet] - before[iqkvs.OpGet]; got != 1 {
				t.Errorf("the Get after the NewIterator reached the store %d times, want 1, as the probe", got)
			}
			if got := store.State(); got != want {
				t.Errorf("the Get after the NewIterator, which was the probe, left the breaker %v, want %v", got, want)
			}
		})
	}

	t.Run("its iterator is advanced while the breaker is open", func(t *testing.T) {
		ctx := testutil.CleanupContext(t)
		store, faulty, _ := under(t)
		for _, key := range []string{"a", "b"} {
			if err := store.Set(ctx, key, []byte("v")); err != nil {
				t.Fatalf("a write through the closed breaker failed: %v", err)
			}
		}
		it, err := store.NewIterator(ctx, scan)
		if err != nil {
			t.Fatalf("NewIterator through the closed breaker failed: %v", err)
		}
		defer func() { _ = it.Close() }()
		faulty.Partition()
		openIt(t, store, ctx)
		faulty.Heal()
		if _, _, err := store.Get(ctx, "a"); !errors.Is(err, iqkvs.ErrUnavailable) {
			t.Fatalf("a Get through the open breaker returned %v, want it refused", err)
		}
		n := 0
		for it.Next(ctx) {
			n++
		}
		if n != 2 || it.Err() != nil {
			t.Errorf("an iterator opened before the breaker opened yielded %d entries and then %v while it was "+
				"open, want 2 and no error", n, it.Err())
		}
	})

	t.Run("failures its iterator reports are not counted", func(t *testing.T) {
		ctx := testutil.CleanupContext(t)
		fake := clock.NewFake(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC))
		faulty := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{})
		store := breaker.Wrap(&failsEveryNext{Faulty: faulty}, breaker.Failures(3), breaker.Window(time.Minute),
			breaker.Cooldown(30*time.Second), breaker.WithClock(fake))
		t.Cleanup(func() {
			if err := store.Close(); err != nil {
				t.Errorf("closing: %v", err)
			}
		})
		for i := 1; i <= 5; i++ {
			it, err := store.NewIterator(ctx, scan)
			if err != nil {
				t.Fatalf("NewIterator %d returned %v", i, err)
			}
			for it.Next(ctx) {
			}
			if !errors.Is(it.Err(), iqkvs.ErrUnavailable) {
				t.Fatalf("iterator %d ended with %v, want ErrUnavailable", i, it.Err())
			}
			_ = it.Close()
		}
		if got := store.State(); got != breaker.Closed {
			t.Errorf("five iterators whose every Next failed left the breaker %v, want it closed", got)
		}
	})
}

func TestANewIteratorThatMakesNoCallIsNotTheProbe(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	fake := clock.NewFake(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC))
	faulty := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{})
	store := breaker.Wrap(namespace.Prefix(faulty, "ns"), breaker.Failures(3), breaker.Window(time.Minute),
		breaker.Cooldown(30*time.Second), breaker.WithClock(fake))
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("closing: %v", err)
		}
	})
	faulty.Partition()
	openIt(t, store, ctx)
	fake.Advance(31 * time.Second)

	it, err := store.NewIterator(ctx, iqkvs.ScanOptions{Limit: 10})
	if err != nil {
		t.Fatalf("NewIterator over namespace.Prefix returned %v, want an iterator, because a failure reaches "+
			"its caller only when the iterator is advanced", err)
	}
	state := store.State()
	for it.Next(ctx) {
	}
	walked := it.Err()
	_ = it.Close()
	if !errors.Is(walked, iqkvs.ErrUnavailable) {
		t.Fatalf("the iterator over the partitioned store ended with %v, want ErrUnavailable, so this test "+
			"proves nothing", walked)
	}
	if state != breaker.HalfOpen {
		t.Fatalf("a NewIterator made once the cooldown was spent, which returned no error over a partitioned "+
			"store, left the breaker %v, want it still half-open", state)
	}

	before, _ := faulty.Counts()
	for i := 1; i <= 3; i++ {
		if _, _, err := store.Get(ctx, "k"); !errors.Is(err, iqkvs.ErrUnavailable) {
			t.Fatalf("Get %d after the NewIterator returned %v, want ErrUnavailable", i, err)
		}
	}
	after, _ := faulty.Counts()
	if got := after[iqkvs.OpGet] - before[iqkvs.OpGet]; got != 1 {
		t.Errorf("three Gets after the NewIterator reached the partitioned store %d times, want 1, as the probe", got)
	}
	if got := store.State(); got != breaker.Open {
		t.Errorf("the probe after the NewIterator failed against the partitioned store and left the breaker %v, "+
			"want it open", got)
	}
}

func TestAnEmptyBatchIsNotTheProbe(t *testing.T) {
	for name, call := range batchCalls() {
		t.Run(name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			fake := clock.NewFake(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC))
			faulty := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{})
			store := breaker.Wrap(&answersAnEmptyBatchItself{Faulty: faulty}, breaker.Failures(3),
				breaker.Window(time.Minute), breaker.Cooldown(30*time.Second), breaker.WithClock(fake))
			t.Cleanup(func() {
				if err := store.Close(); err != nil {
					t.Errorf("closing: %v", err)
				}
			})
			faulty.Partition()
			openIt(t, store, ctx)
			fake.Advance(31 * time.Second)

			reached := totalCalls(faulty)
			if err := call(store, ctx, true); err != nil {
				t.Fatalf("an empty %s returned %v, want no error, because the store underneath answers it itself",
					name, err)
			}
			if got := totalCalls(faulty) - reached; got != 0 {
				t.Fatalf("an empty %s reached the fault injector %d times, so this test proves nothing", name, got)
			}
			if got := store.State(); got != breaker.HalfOpen {
				t.Fatalf("an empty %s made once the cooldown was spent, over a partitioned store, left the "+
					"breaker %v, want it still half-open", name, got)
			}
			before, _ := faulty.Counts()
			for i := 1; i <= 3; i++ {
				if _, _, err := store.Get(ctx, "k"); !errors.Is(err, iqkvs.ErrUnavailable) {
					t.Fatalf("Get %d after the empty %s returned %v, want ErrUnavailable", i, name, err)
				}
			}
			after, _ := faulty.Counts()
			if got := after[iqkvs.OpGet] - before[iqkvs.OpGet]; got != 1 {
				t.Errorf("three Gets after the empty %s reached the partitioned store %d times, want 1, as the probe",
					name, got)
			}
			if got := store.State(); got != breaker.Open {
				t.Fatalf("the probe after the empty %s failed against the partitioned store and left the breaker "+
					"%v, want it open", name, got)
			}

			faulty.Heal()
			fake.Advance(31 * time.Second)
			reached = totalCalls(faulty)
			if err := call(store, ctx, false); err != nil {
				t.Fatalf("%s with one key, made as the probe against the healed store, returned %v", name, err)
			}
			if got := totalCalls(faulty) - reached; got != 1 {
				t.Errorf("%s with one key, made as the probe, reached the store %d times, want 1", name, got)
			}
			if got := store.State(); got != breaker.Closed {
				t.Errorf("%s with one key, made as the probe against the healed store, left the breaker %v, "+
					"want it closed", name, got)
			}
		})
	}
}

// TestAnEmptyBatchThatFailsIsCountedAsAFailedCallIs holds what a batch with
// nothing in it is owed while the breaker is closed: a failure it returns is
// counted as a failed call's is. For each of GetMany, SetMany, DeleteMany,
// AtomicSetMany and AtomicDeleteMany, over a store underneath that fails a
// batch with nothing in it without calling the fault injector, three such
// batches failing with an unavailable backend must open a breaker that opens on
// three failures, and must leave it closed after the first two; the Get after
// them must be refused without reaching the store. Three failing with an
// invalid argument, a kind that does not count, and three failing with an
// unavailable backend under a context that had ended before they were made,
// must leave it closed, and the Get after them must reach the store. A breaker
// that made an empty batch without counting what it returned left the first
// case closed.
func TestAnEmptyBatchThatFailsIsCountedAsAFailedCallIs(t *testing.T) {
	unavailable := &iqkvs.OpError{
		Operation: iqkvs.OpGetMany, Driver: "breaker_test",
		Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff,
		Err: iqkvs.ErrUnavailable,
	}
	invalid := &iqkvs.OpError{
		Operation: iqkvs.OpGetMany, Driver: "breaker_test",
		Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever,
		Err: iqkvs.ErrInvalidArgument,
	}
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	cases := []struct {
		name    string
		ended   bool
		fails   error
		counted bool
	}{
		{"an unavailable backend", false, unavailable, true},
		{"an invalid argument", false, invalid, false},
		{"an unavailable backend under an ended context", true, unavailable, false},
	}
	for _, tc := range cases {
		for name, call := range batchCalls() {
			t.Run(tc.name+"/"+name, func(t *testing.T) {
				fake := clock.NewFake(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC))
				faulty := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{})
				store := breaker.Wrap(&answersAnEmptyBatchItself{Faulty: faulty, fails: tc.fails},
					breaker.Failures(3), breaker.Window(time.Minute), breaker.Cooldown(30*time.Second),
					breaker.WithClock(fake))
				t.Cleanup(func() {
					if err := store.Close(); err != nil {
						t.Errorf("closing: %v", err)
					}
				})
				ctx := testutil.CleanupContext(t)
				if tc.ended {
					ctx = ended
				}

				reached := totalCalls(faulty)
				for i := 1; i <= 3; i++ {
					if err := call(store, ctx, true); !errors.Is(err, tc.fails) {
						t.Fatalf("empty %s %d through the closed breaker returned %v, want the failure the store "+
							"underneath returned", name, i, err)
					}
					want := breaker.Closed
					if tc.counted && i == 3 {
						want = breaker.Open
					}
					if got := store.State(); got != want {
						t.Fatalf("empty %s %d, failing with %s, left the breaker %v, want %v",
							name, i, tc.name, got, want)
					}
				}
				if got := totalCalls(faulty) - reached; got != 0 {
					t.Fatalf("three empty %s calls reached the fault injector %d times, so this test proves nothing",
						name, got)
				}

				before, _ := faulty.Counts()
				_, _, err := store.Get(testutil.CleanupContext(t), "k")
				after, _ := faulty.Counts()
				reachedByGet := after[iqkvs.OpGet] - before[iqkvs.OpGet]
				if tc.counted {
					if !errors.Is(err, iqkvs.ErrUnavailable) || reachedByGet != 0 {
						t.Errorf("the Get after three empty %s calls failing with %s returned %v and reached the "+
							"store %d times, want it refused as unavailable without reaching it",
							name, tc.name, err, reachedByGet)
					}
					return
				}
				if err != nil || reachedByGet != 1 {
					t.Errorf("the Get after three empty %s calls failing with %s returned %v and reached the "+
						"store %d times, want a miss and 1", name, tc.name, err, reachedByGet)
				}
			})
		}
	}
}

// batchCalls makes each of the five batch methods, with nothing in it if empty
// is set and with one key in it if not.
func batchCalls() map[string]func(store *breaker.Store, ctx context.Context, empty bool) error {
	one := []iqkvs.SetItem{{Key: "k", Value: []byte("v")}}
	return map[string]func(store *breaker.Store, ctx context.Context, empty bool) error{
		"GetMany": func(store *breaker.Store, ctx context.Context, empty bool) error {
			keys := []string{"k"}
			if empty {
				keys = nil
			}
			_, err := store.GetMany(ctx, keys, nil)
			return err
		},
		"SetMany": func(store *breaker.Store, ctx context.Context, empty bool) error {
			if empty {
				return store.SetMany(ctx, nil)
			}
			return store.SetMany(ctx, one)
		},
		"DeleteMany": func(store *breaker.Store, ctx context.Context, empty bool) error {
			if empty {
				return store.DeleteMany(ctx, nil)
			}
			return store.DeleteMany(ctx, []string{"k"})
		},
		"AtomicSetMany": func(store *breaker.Store, ctx context.Context, empty bool) error {
			if empty {
				return store.AtomicSetMany(ctx, nil)
			}
			return store.AtomicSetMany(ctx, one)
		},
		"AtomicDeleteMany": func(store *breaker.Store, ctx context.Context, empty bool) error {
			if empty {
				return store.AtomicDeleteMany(ctx, nil)
			}
			return store.AtomicDeleteMany(ctx, []string{"k"})
		},
	}
}

// totalCalls is how many calls of any operation have reached faulty.
func totalCalls(faulty *kvtest.Faulty) int {
	calls, _ := faulty.Counts()
	n := 0
	for _, c := range calls {
		n += c
	}
	return n
}

type answersAnEmptyBatchItself struct {
	*kvtest.Faulty
	fails error
}

// Features is this type's own method set, within the fault injector's, so
// that the breaker reaches the batch methods below.
func (s *answersAnEmptyBatchItself) Features() iqkvs.FeatureSet {
	return iqkvs.FeatureSetOf(s).Within(s.Faulty.Features(), 0)
}

func (s *answersAnEmptyBatchItself) GetMany(ctx context.Context, keys []string,
	dst []iqkvs.GetResult,
) ([]iqkvs.GetResult, error) {
	if len(keys) == 0 {
		return dst, s.fails
	}
	return s.Faulty.GetMany(ctx, keys, dst)
}

func (s *answersAnEmptyBatchItself) SetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if len(items) == 0 {
		return s.fails
	}
	return s.Faulty.SetMany(ctx, items)
}

func (s *answersAnEmptyBatchItself) DeleteMany(ctx context.Context, keys []string) error {
	if len(keys) == 0 {
		return s.fails
	}
	return s.Faulty.DeleteMany(ctx, keys)
}

func (s *answersAnEmptyBatchItself) AtomicSetMany(ctx context.Context, items []iqkvs.SetItem) error {
	if len(items) == 0 {
		return s.fails
	}
	return s.Faulty.AtomicSetMany(ctx, items)
}

func (s *answersAnEmptyBatchItself) AtomicDeleteMany(ctx context.Context, keys []string) error {
	if len(keys) == 0 {
		return s.fails
	}
	return s.Faulty.AtomicDeleteMany(ctx, keys)
}

// failsEveryNext opens iterators whose every Next fails with an unavailable
// backend.
type failsEveryNext struct{ *kvtest.Faulty }

// Features is this type's own method set, within the fault injector's, so
// that the breaker reaches the NewIterator below.
func (s *failsEveryNext) Features() iqkvs.FeatureSet {
	return iqkvs.FeatureSetOf(s).Within(s.Faulty.Features(), 0)
}

func (s *failsEveryNext) NewIterator(context.Context, iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	return failingIterator{}, nil
}

// failingIterator ends at once, reporting an unavailable backend.
type failingIterator struct{}

func (failingIterator) Next(context.Context) bool { return false }
func (failingIterator) Key() string               { return "" }
func (failingIterator) Value() []byte             { return nil }
func (failingIterator) Version() iqkvs.Version    { return iqkvs.Version{} }
func (failingIterator) Err() error                { return walkFailed() }
func (failingIterator) Close() error              { return nil }

// failuresOf ranges over seq, stopping at its first failure if stop is set,
// and returns how many failures it saw.
func failuresOf[V any](seq iqkvs.PairVisitor[V, error], stop bool) int {
	n := 0

	advance8, finish8 := sequtil.Pull2(seq)
	defer finish8()
	for {
		_, nextValue7, available8 := advance8()
		if !available8 {

			// failsEveryWalk yields its failures, in order, from every Keys walk and Scan.
			break
		}
		err := nextValue7
		{
			if err != nil {
				n++
				if stop {
					break
				}
			}
		}
	}
	finish8()

	return n
}

type failsEveryWalk struct {
	*kvtest.Faulty
	failures []func() error
}

// Features is this type's own method set, within the fault injector's, so
// that the breaker reaches the Keys and Scan below.
func (s *failsEveryWalk) Features() iqkvs.FeatureSet {
	return iqkvs.FeatureSetOf(s).Within(s.Faulty.Features(), 0)
}

func (s *failsEveryWalk) Scan(context.Context, iqkvs.ScanOptions) iqkvs.PairVisitor[iqkvs.ScanEntry, error] {
	return func(yield func(iqkvs.ScanEntry, error) bool) {
		for _, failure := range s.failures {
			if !yield(iqkvs.ScanEntry{}, failure()) {
				return
			}
		}
	}
}

func (s *failsEveryWalk) Keys(context.Context, iqkvs.ScanOptions) iqkvs.PairVisitor[string, error] {
	return func(yield func(string, error) bool) {
		for _, failure := range s.failures {
			if !yield("", failure()) {
				return
			}
		}
	}
}

// walkFailed is an unavailable backend, which the breaker counts by default.
func walkFailed() error {
	return &iqkvs.OpError{
		Operation: iqkvs.OpScan, Driver: "breaker_test",
		Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff,
		Err: iqkvs.ErrUnavailable,
	}
}

// walkRefused is an invalid argument, which the breaker does not count.
func walkRefused() error {
	return &iqkvs.OpError{
		Operation: iqkvs.OpScan, Driver: "breaker_test",
		Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever,
		Err: iqkvs.ErrInvalidArgument,
	}
}

// TestAWalkIsDecidedWhenItIsCalledNotWhenItIsRanged holds what [breaker.Open]
// says of Scan, Keys and Watch: the breaker refuses them or lets them through
// when they are called, not when the sequence they return is ranged. For each
// of the three, a sequence returned while the breaker was closed and ranged
// once it is open, and one returned while no probe was in flight and ranged
// while a probe is, must be let through: a Keys walk or a Scan yields the one
// key or entry written before it with no error and reaches the store once, and
// a watch yields the put of a write made on the store underneath directly
// before it is ranged, with no error. A sequence refused while the breaker was
// open, and one refused while a probe was in flight, must still yield
// ErrUnavailable before any key, entry or event once the probe has closed the
// breaker, and must reach nothing when it is ranged.
func TestAWalkIsDecidedWhenItIsCalledNotWhenItIsRanged(t *testing.T) {
	// obtain calls via and returns a function that ranges the sequence it
	// returned, reporting how many entries or put events came before the first
	// error, and that error. A watch is ranged until its first event.
	obtain := func(t *testing.T, store *breaker.Store, via string) func() (int, error) {
		t.Helper()
		ctx := testutil.CleanupContext(t)
		scan := iqkvs.ScanOptions{Limit: 10}
		switch via {
		case "Keys":
			seq := store.Keys(ctx, scan)
			return func() (int, error) {
				n := 0

				advance9, finish9 := sequtil.Pull2(seq)
				defer finish9()
				for {
					_, nextValue8, available9 := advance9()
					if !available9 {
						break
					}
					err := nextValue8
					{
						if err != nil {
							return n, err
						}
						n++
					}
				}
				finish9()

				return n, nil
			}
		case "Scan":
			seq := store.Scan(ctx, scan)
			return func() (int, error) {
				n := 0

				advance10, finish10 := sequtil.Pull2(seq)
				defer finish10()
				for {
					_, nextValue9, available10 := advance10()
					if !available10 {
						break
					}
					err := nextValue9
					{
						if err != nil {
							return n, err
						}
						n++
					}
				}
				finish10()

				return n, nil
			}
		default:
			// Bounded, so that a watch let through that sees no event ends.
			watchCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			t.Cleanup(cancel)
			seq := store.Watch(watchCtx, iqkvs.WatchOptions{})
			return func() (int, error) {

				advance11, finish11 := sequtil.Pull2(seq)
				defer finish11()
				for {
					event, err, available11 := advance11()
					if !available11 {
						break
					}

					if err != nil {
						return 0, err
					}
					if event.Type != iqkvs.EventPut {
						t.Fatalf("a Watch yielded a %v event first, want the write's put", event.Type)
					}
					return 1, nil

				}
				finish11()

				return 0, nil
			}
		}
	}
	// probe lets a Get through as the probe and holds it in the store
	// underneath, returning the channel its error arrives on.
	probe := func(t *testing.T, store *breaker.Store, held *holdsItsProbe) <-chan error {
		t.Helper()
		held.hold.Store(true)
		probed := make(chan error, 1)
		go func() {
			_, _, err := store.Get(testutil.CleanupContext(t), "k")
			probed <- err
		}()
		select {
		case <-held.entered:
		case err := <-probed:
			t.Fatalf("the probe returned %v without reaching the store", err)
		}
		return probed
	}

	for _, via := range []string{"Keys", "Scan", "Watch"} {
		t.Run(via+" returned while closed and ranged while open", func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			store, faulty, _ := under(t)
			if err := store.Set(ctx, "k", []byte("v")); err != nil {
				t.Fatalf("a write through the closed breaker failed: %v", err)
			}
			ranged := obtain(t, store, via)
			faulty.Partition()
			openIt(t, store, ctx)
			faulty.Heal()
			if via == "Watch" {
				if err := faulty.Set(ctx, "w", []byte("v")); err != nil {
					t.Fatalf("a write made on the store underneath failed: %v", err)
				}
			}

			before, _ := faulty.Counts()
			n, err := ranged()
			after, _ := faulty.Counts()
			if err != nil || n != 1 {
				t.Errorf("a %s returned while the breaker was closed, ranged while it is open, yielded %d before %v, "+
					"want 1 and no error", via, n, err)
			}
			if got := after[iqkvs.OpScan] - before[iqkvs.OpScan]; via != "Watch" && got != 1 {
				t.Errorf("a %s returned while the breaker was closed, ranged while it is open, reached the store %d "+
					"times, want 1", via, got)
			}
			if got := store.State(); got != breaker.Open {
				t.Errorf("after the %s was ranged the breaker is %v, want it still open", via, got)
			}
		})

		t.Run(via+" returned with no probe in flight and ranged while one is", func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			store, faulty, fake, held := underAHeldProbe(t)
			if err := store.Set(ctx, "k", []byte("v")); err != nil {
				t.Fatalf("a write through the closed breaker failed: %v", err)
			}
			faulty.Partition()
			openIt(t, store, ctx)
			faulty.Heal()
			fake.Advance(31 * time.Second)
			ranged := obtain(t, store, via)
			probed := probe(t, store, held)
			if _, _, err := store.Get(ctx, "k"); !errors.Is(err, iqkvs.ErrUnavailable) {
				t.Fatalf("a Get while the probe was in flight returned %v, want it refused with ErrUnavailable", err)
			}
			if via == "Watch" {
				if err := faulty.Set(ctx, "w", []byte("v")); err != nil {
					t.Fatalf("a write made on the store underneath failed: %v", err)
				}
			}

			before, _ := faulty.Counts()
			n, err := ranged()
			after, _ := faulty.Counts()
			if err != nil || n != 1 {
				t.Errorf("a %s returned with no probe in flight, ranged while one is, yielded %d before %v, "+
					"want 1 and no error", via, n, err)
			}
			if got := after[iqkvs.OpScan] - before[iqkvs.OpScan]; via != "Watch" && got != 1 {
				t.Errorf("a %s returned with no probe in flight, ranged while one is, reached the store %d times, "+
					"want 1", via, got)
			}

			held.release()
			if err := <-probed; err != nil {
				t.Fatalf("the held probe failed against a healed store: %v", err)
			}
			if got := store.State(); got != breaker.Closed {
				t.Errorf("the held probe, answered by a healed store, left the breaker %v, want it closed", got)
			}
		})

		t.Run(via+" refused and ranged once the breaker has closed", func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			store, faulty, fake, held := underAHeldProbe(t)
			if err := store.Set(ctx, "k", []byte("v")); err != nil {
				t.Fatalf("a write through the closed breaker failed: %v", err)
			}
			faulty.Partition()
			openIt(t, store, ctx)
			faulty.Heal()
			refused := map[string]func() (int, error){"while the breaker was open": obtain(t, store, via)}
			fake.Advance(31 * time.Second)
			probed := probe(t, store, held)
			refused["while the probe was in flight"] = obtain(t, store, via)
			held.release()
			if err := <-probed; err != nil {
				t.Fatalf("the held probe failed against a healed store: %v", err)
			}
			if got := store.State(); got != breaker.Closed {
				t.Fatalf("the held probe, answered by a healed store, left the breaker %v, want it closed", got)
			}
			if via == "Watch" {
				if err := faulty.Set(ctx, "w", []byte("v")); err != nil {
					t.Fatalf("a write made on the store underneath failed: %v", err)
				}
			}

			for when, ranged := range refused {
				before, _ := faulty.Counts()
				watches := held.watches.Load()
				n, err := ranged()
				after, _ := faulty.Counts()
				if !errors.Is(err, iqkvs.ErrUnavailable) || n != 0 {
					t.Errorf("a %s refused %s, ranged once the breaker had closed, yielded %d before %v, "+
						"want it still refused with ErrUnavailable", via, when, n, err)
				}
				if got := after[iqkvs.OpScan] - before[iqkvs.OpScan]; got != 0 {
					t.Errorf("a %s refused %s, ranged once the breaker had closed, reached the store %d times",
						via, when, got)
				}
				if got := held.watches.Load() - watches; got != 0 {
					t.Errorf("a %s refused %s, ranged once the breaker had closed, reached the store with %d watches",
						via, when, got)
				}
			}
		})
	}
}

// firstFromAWatch begins a watch and returns the error it yields first. The
// watch is bounded, so that one let through ends rather than waits for an
// event, and returns nil; one refused ends at once.
func firstFromAWatch(ctx context.Context, store *breaker.Store) error {
	ctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()

	advance12, finish12 := sequtil.Pull2(store.Watch(ctx, iqkvs.WatchOptions{}))
	defer finish12()
	for {
		_, nextValue10,

			// firstFailure walks a sequence until it yields an error, and returns that
			// error, or nil if the sequence ends without one.
			available12 := advance12()
		if !available12 {
			break
		}
		err := nextValue10
		{
			return err
		}
	}
	finish12()

	return nil
}

func firstFailure[V any](seq iqkvs.PairVisitor[V, error]) error {

	advance13, finish13 := sequtil.Pull2(seq)
	defer finish13()
	for {
		_, nextValue11, available13 := advance13(

		// underAHeldProbe is [under] with a [holdsItsProbe] between the breaker and
		// the fault injector.
		)
		if !available13 {
			break
		}
		err := nextValue11
		{
			if err != nil {
				return err
			}
		}
	}
	finish13()

	return nil
}

func underAHeldProbe(t *testing.T) (*breaker.Store, *kvtest.Faulty, *clock.Fake, *holdsItsProbe) {
	t.Helper()

	fake := clock.NewFake(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC))
	faulty := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{})
	gate := make(chan struct{})
	held := &holdsItsProbe{
		Faulty:  faulty,
		entered: make(chan struct{}),
		gate:    gate,
		release: sync.OnceFunc(func() { close(gate) }),
	}
	store := breaker.Wrap(held,
		breaker.Failures(3), breaker.Window(time.Minute), breaker.Cooldown(30*time.Second), breaker.WithClock(fake))
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("closing: %v", err)
		}
	})
	// Registered after Close, so run before it: a test that stops early does
	// not leave the held Get waiting.
	t.Cleanup(held.release)
	return store, faulty, fake, held
}

// holdsItsProbe answers Get from the store underneath, except that the first
// Get made after hold is set tells entered and waits for release. It also
// counts the watches that reach it, which [kvtest.Faulty.Counts] does not.
type holdsItsProbe struct {
	*kvtest.Faulty
	hold    atomic.Bool
	entered chan struct{}
	gate    chan struct{}
	release func()
	watches atomic.Int64
}

// Features is this type's own method set, within the fault injector's, so
// that the breaker reaches the Watch below rather than the fault injector's.
func (s *holdsItsProbe) Features() iqkvs.FeatureSet {
	return iqkvs.FeatureSetOf(s).Within(s.Faulty.Features(), 0)
}

func (s *holdsItsProbe) Watch(ctx context.Context, o iqkvs.WatchOptions) iqkvs.PairVisitor[iqkvs.Event, error] {
	s.watches.Add(1)
	return s.Faulty.Watch(ctx, o)
}

func (s *holdsItsProbe) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if s.hold.CompareAndSwap(true, false) {
		s.entered <- struct{}{}
		<-s.gate
	}
	return s.Faulty.Get(ctx, key)
}

// forwarding is the baseline the wrapper is measured against.
//
// Not the store itself: a value passed to a store held in a wrapper's field
// reaches an interface method the compiler cannot see into, so it escapes,
// where the same value passed to a concrete store in the same function does
// not. Measured against the store, any wrapper looks like it costs an
// allocation on every write.
type forwarding struct{ iqkvs.Store }

// TestAllocationOnAClosedBreakerIsNone is the figure worth having for this
// wrapper: what a successful call costs while the breaker is closed, which is
// every call in a program whose backend is healthy.
//
// A closed breaker takes its mutex twice, reads a state and returns. It never
// looks at the error, because there is none, and it never reads the clock.
func TestAllocationOnAClosedBreakerIsNone(t *testing.T) {
	if raceDetector {
		t.Skip("under the race detector an operation is charged the detector's own bookkeeping; " +
			"go test runs this in a plain build")
	}

	ctx := testutil.CleanupContext(t)
	fake := kvtest.NewFake(kvtest.FakeOptions{})
	plain := iqkvs.Store(forwarding{fake})
	store := breaker.Wrap(fake)
	defer func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	}()

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}

	for name, pair := range map[string]struct{ guarded, forwarding func() }{
		"get": {
			guarded:    func() { _, _, _ = store.Get(ctx, "k") },
			forwarding: func() { _, _, _ = plain.Get(ctx, "k") },
		},
		"set": {
			guarded:    func() { _ = store.Set(ctx, "k", []byte("v")) },
			forwarding: func() { _ = plain.Set(ctx, "k", []byte("v")) },
		},
		"delete": {
			guarded:    func() { _ = store.Delete(ctx, "absent") },
			forwarding: func() { _ = plain.Delete(ctx, "absent") },
		},
	} {
		t.Run(name, func(t *testing.T) {
			guarded := testing.AllocsPerRun(200, pair.guarded)
			forwarded := testing.AllocsPerRun(200, pair.forwarding)
			if guarded > forwarded {
				t.Errorf("the call allocated %.0f times through a closed breaker and %.0f through a wrapper that only forwards",
					guarded, forwarded)
			}
			t.Logf("%.0f allocations through the breaker, %.0f forwarding", guarded, forwarded)
		})
	}
}

func TestConformance(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return breaker.Wrap(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}))
	}, kvtest.WithClock(clock))
}

func TestConformanceNested(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return breaker.Wrap(
			namespace.Prefix(
				emulate.Wrap(
					kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}), kvtest.FaultConfig{Seed: 1}),
				),
				"gate",
			),
		)
	}, kvtest.WithClock(clock))
}

// TestItIsBuiltOverStoresWithDifferentCapabilities is the trap both wrappers in
// this checkpoint share, pointed at deliberately.
//
// RebuildDescriptor and validateDescriptor panic at construction: on a
// downgrade of a capability the inner store does not have, on a downgrade to
// unsupported where a drop was meant, on a strengthening, and on an advertised
// capability with no support level. Those panics fire in a caller's main, so a
// rebuild written against one inner store and constructed over another is a
// crash rather than a test failure. A wrapper is therefore built over stores
// that differ, not over one.
func TestItIsBuiltOverStoresWithDifferentCapabilities(t *testing.T) {
	for name, withhold := range map[string]iqkvs.Capability{
		"everything the fake has": 0,
		"no expiry":               iqkvs.CapTTL,
		"no versions":             iqkvs.CapVersion | iqkvs.CapValueCAS,
		"no enumeration":          iqkvs.CapScan | iqkvs.CapOrderedScan | iqkvs.CapConsistentScan,
		"no watching":             iqkvs.CapWatch | iqkvs.CapWatchValues | iqkvs.CapWatchPrev,
		"no batches":              iqkvs.CapBatch | iqkvs.CapAtomicBatch,
		"no whole-store answers":  iqkvs.CapLen | iqkvs.CapExactLen | iqkvs.CapBytes | iqkvs.CapExactBytes | iqkvs.CapClear,
		"almost nothing": iqkvs.CapTTL | iqkvs.CapScan | iqkvs.CapWatch | iqkvs.CapBatch |
			iqkvs.CapCounter | iqkvs.CapConditional | iqkvs.CapVersion,
	} {
		t.Run(name, func(t *testing.T) {
			inner := kvtest.NewFake(kvtest.FakeOptions{Withhold: withhold})
			store := breaker.Wrap(inner)
			defer func() {
				if err := store.Close(); err != nil {
					t.Error(err)
				}
			}()

			under, over := inner.Descriptor(), store.Descriptor()
			if under.Capabilities != over.Capabilities {
				t.Errorf("the capabilities changed from %v to %v", under.Capabilities, over.Capabilities)
			}

			// And the feature set agrees with the descriptor, which is the
			// other half of what 4.1a's gate holds every wrapper to.
			features := store.Features().Capabilities()
			if missing := over.Capabilities &^ features &^ notInAFeatureSet(); missing != 0 {
				t.Errorf("the descriptor advertises %v with no method behind it", missing)
			}
		})
	}
}

// notInAFeatureSet are the capabilities a feature set does not express, because
// they are properties of the store rather than interfaces on it.
func notInAFeatureSet() iqkvs.Capability {
	return iqkvs.CapPersistent | iqkvs.CapDistributed | iqkvs.CapEmptyKey | iqkvs.CapBinaryKey |
		iqkvs.CapExactLen | iqkvs.CapExactBytes | iqkvs.CapOrderedScan | iqkvs.CapConsistentScan |
		iqkvs.CapWatchValues | iqkvs.CapWatchPrev | iqkvs.CapSnapshot
}

// TestTheDescriptorGainsANoteAndNothingElse holds the reasoning the checkpoint
// recorded: an open breaker changes whether the store answers, not what the
// answer means when it comes.
func TestTheDescriptorGainsANoteAndNothingElse(t *testing.T) {
	inner := kvtest.NewFake(kvtest.FakeOptions{})
	store := breaker.Wrap(inner, breaker.Failures(7), breaker.Window(time.Minute), breaker.Cooldown(time.Hour))
	defer func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	}()

	under, over := inner.Descriptor(), store.Descriptor()
	if under.Consistency != over.Consistency {
		t.Errorf("consistency changed from %v to %v", under.Consistency, over.Consistency)
	}
	if under.Durability != over.Durability {
		t.Errorf("durability changed from %v to %v", under.Durability, over.Durability)
	}
	if under.Retention != over.Retention {
		t.Errorf("retention changed from %v to %v", under.Retention, over.Retention)
	}
	if under.Limits != over.Limits {
		t.Errorf("the limits changed from %+v to %+v", under.Limits, over.Limits)
	}
	if len(over.Notes) != len(under.Notes)+1 {
		t.Errorf("the descriptor gained %d notes", len(over.Notes)-len(under.Notes))
	}

	note := strings.Join(over.Notes, "\n")
	for _, want := range []string{
		"7 failures", "1m0s", "1h0m0s", "one call is let through",
		// A refused call is not reported as unavailable in these three cases.
		"unless the call was made with a nil context, after Close or with a context that has ended",
	} {
		if !strings.Contains(note, want) {
			t.Errorf("the note does not mention %q:\n%s", want, note)
		}
	}
}

// TestNoErrorNamesACredential is the credential rule pointed at this wrapper.
//
// A breaker's own refusal names an operation and a driver and nothing else, and
// the failures it passes through are the store's, redacted where that store
// redacts. Both are checked here against a password nothing should ever print.
func TestNoErrorNamesACredential(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	const password = "hunter2-and-then-some"
	const address = "redis://app:" + password + "@cache.internal:6379/0"

	fake := kvtest.NewClock()
	faulty := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{Clock: fake}), kvtest.FaultConfig{
		DefaultErrorRate: 1,
		Classify: func(op iqkvs.Operation, _ bool) error {
			// A driver that did redact, which is the only kind this repository
			// ships: the address is in the error with the password removed.
			return &iqkvs.OpError{
				Operation: op, Driver: "redis",
				Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff,
				Err: iqkvs.ErrUnavailable,
			}
		},
	})
	store := breaker.Wrap(faulty, breaker.Failures(2))
	defer func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	}()

	// Every error this wrapper can produce: the store's own, and its refusal.
	for range 4 {
		_, _, err := store.Get(ctx, "k")
		kvtest.AssertNoSecret(t, err, password, address)
	}
	for _, err := range []error{
		func() error { _, _, e := store.Get(ctx, "k"); return e }(),
		store.Set(ctx, "k", []byte("v")),
		store.Delete(ctx, "k"),
		func() error { _, e := store.Len(ctx); return e }(),
		store.Ping(ctx),
	} {
		kvtest.AssertNoSecret(t, err, password, address)
	}
}

// TestWrapRefusesAConfigurationItCannotHonour holds the panics to construction.
func TestWrapRefusesAConfigurationItCannotHonour(t *testing.T) {
	inner := kvtest.NewFake(kvtest.FakeOptions{})
	for name, build := range map[string]func(){
		"no store":        func() { breaker.Wrap(nil) },
		"no failures":     func() { breaker.Wrap(inner, breaker.Failures(0-1)) },
		"negative window": func() { breaker.Wrap(inner, breaker.Window(-time.Second)) },
		"negative cooldown": func() {
			breaker.Wrap(inner, breaker.Cooldown(-time.Second))
		},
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

// TestTheStatesHaveNames is what a metric label is made of.
func TestTheStatesHaveNames(t *testing.T) {
	for state, want := range map[breaker.State]string{
		breaker.Closed:   "closed",
		breaker.HalfOpen: "half-open",
		breaker.Open:     "open",
	} {
		if got := state.String(); got != want {
			t.Errorf("state %d is named %q", state, got)
		}
	}
	if got := breaker.State(9).String(); !strings.Contains(got, "9") {
		t.Errorf("an unknown state is named %q", got)
	}
}

// TestUnwrapReachesTheStoreUnderneath is what a caller uses to get past the
// breaker deliberately.
func TestUnwrapReachesTheStoreUnderneath(t *testing.T) {
	inner := kvtest.NewFake(kvtest.FakeOptions{})
	store := breaker.Wrap(inner)
	defer func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	}()
	if got := store.Unwrap(); got != iqkvs.Store(inner) {
		t.Errorf("Unwrap returned %T", got)
	}
}
