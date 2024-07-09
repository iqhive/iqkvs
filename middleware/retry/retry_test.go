package retry_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/retry"
)

// fast is the option set the behaviour tests use: the schedule is what is being
// tested, not how long it takes, so the waits are short enough to be free and
// long enough to be real.
func fast(extra ...retry.Option) []retry.Option {
	return append([]retry.Option{
		retry.MaxAttempts(3),
		retry.Backoff(time.Microsecond, 10*time.Microsecond),
	}, extra...)
}

// faultyUnder builds the stack the fault tests run over: a fake store, a fault
// injector that classifies as one shape of failure does, and this wrapper.
func faultyUnder(tb testing.TB, cfg kvtest.FaultConfig, opts ...retry.Option) (*retry.Store, *kvtest.Faulty) {
	tb.Helper()
	faulty := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), cfg)
	return retry.Wrap(faulty, opts...), faulty
}

// TestEveryFaultShapeIsRetriedExactlyWhenTheTableSaysItIs is the checkpoint's
// central assertion, and it is the error model's own table asking the question
// rather than a list written beside this wrapper.
//
// Each of the eight rows is injected as the failure the store returns, and the
// wrapper's answer must be the row's own Retryable field: one attempt where it
// is false, more than one where it is true. A row's Licence says why it
// classifies as it does, and it is printed on failure because the person
// reading that failure needs the reasoning.
func TestEveryFaultShapeIsRetriedExactlyWhenTheTableSaysItIs(t *testing.T) {
	for _, shape := range kvtest.FaultShapes() {
		t.Run(shape.Name, func(t *testing.T) {
			store, faulty := faultyUnder(t, kvtest.FaultConfig{
				DefaultErrorRate: 1,
				Classify: func(op iqkvs.Operation, _ bool) error {
					return shape.Classify(op, "fake", shape.Sentinel())
				},
			}, fast()...)

			// A read, because every row is injected for every operation and a
			// read is the one this wrapper is least equivocal about.
			if _, _, err := store.Get(context.Background(), "k"); err == nil {
				t.Fatal("the injected failure did not reach the caller")
			}

			calls, _ := faulty.Counts()
			got := calls[iqkvs.OpGet]
			switch {
			case shape.Retryable && got < 2:
				t.Errorf("the row is retryable and the wrapper attempted it %d time(s)\n%s", got, shape.Licence)
			case !shape.Retryable && got != 1:
				t.Errorf("the row is not retryable and the wrapper attempted it %d time(s)\n%s", got, shape.Licence)
			}
		})
	}
}

// TestAnAmbiguousWriteIsAppliedOnceAndAttemptedOnce is the error and retry model made concrete.
//
// The injector applies the write and then reports an ambiguous failure, which
// is the case almost no test suite covers and the one the accepted record
// exists for. The counter must have moved by one, and the wrapper must not have
// asked for a second.
func TestAnAmbiguousWriteIsAppliedOnceAndAttemptedOnce(t *testing.T) {
	ctx := context.Background()
	fake := kvtest.NewFake(kvtest.FakeOptions{})
	if !fake.Descriptor().Capabilities.Has(iqkvs.CapCounter) {
		t.Skip("the fake does not advertise counters, so this case cannot be built")
	}

	faulty := kvtest.NewFaulty(fake, kvtest.FaultConfig{AmbiguousWriteRate: 1})
	store := retry.Wrap(faulty, fast()...)

	_, err := store.Increment(ctx, "hits", 1, 0)
	if err == nil {
		t.Fatal("the ambiguous write reported success")
	}
	if !iqkvs.IsAmbiguous(err) {
		t.Fatalf("the failure is not ambiguous: %v", err)
	}
	if iqkvs.IsRetryable(err) {
		t.Fatalf("an ambiguous failure reported itself retryable: %v", err)
	}

	calls, _ := faulty.Counts()
	if got := calls[iqkvs.OpIncrement]; got != 1 {
		t.Errorf("the wrapper attempted an ambiguous increment %d times", got)
	}

	// The write happened, whatever the caller was told. Reading it back through
	// the fake rather than through the injector, so that the read is not
	// itself subject to the injected ambiguity.
	value, found, err := fake.Get(ctx, "hits")
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		t.Fatal("the ambiguous increment left no value at all, so this case is not what it claims to be")
	}
	if string(value) != "1" {
		t.Errorf("the counter is %q after one ambiguous increment", value)
	}
}

// TestTheRefusedOperationsAreNeverRetried holds the operation gate, which is
// the judgement [iqkvs.IsRetryable] cannot make: the failure injected here is
// retryable and unambiguous, so only the gate stands between these operations
// and a second attempt.
func TestTheRefusedOperationsAreNeverRetried(t *testing.T) {
	ctx := context.Background()

	// The failure every case is given: retryable, not ambiguous, the one the
	// wrapper would repeat if the operation permitted it.
	retryable := func(op iqkvs.Operation, _ bool) error {
		return &iqkvs.OpError{
			Operation: op,
			Driver:    "fake",
			Kind:      iqkvs.KindNotAvailable,
			Retry:     iqkvs.RetryBackoff,
			Err:       errors.New("injected"),
		}
	}

	cases := []struct {
		op    iqkvs.Operation
		again bool
		call  func(s *retry.Store) error
	}{
		{iqkvs.OpGet, true, func(s *retry.Store) error { _, _, err := s.Get(ctx, "k"); return err }},
		{iqkvs.OpExists, true, func(s *retry.Store) error { _, err := s.Exists(ctx, "k"); return err }},
		{iqkvs.OpSet, true, func(s *retry.Store) error { return s.Set(ctx, "k", []byte("v")) }},
		{iqkvs.OpDelete, true, func(s *retry.Store) error { return s.Delete(ctx, "k") }},
		{iqkvs.OpTouch, true, func(s *retry.Store) error { _, err := s.Touch(ctx, "k", time.Minute); return err }},
		{iqkvs.OpPersist, true, func(s *retry.Store) error { _, err := s.Persist(ctx, "k"); return err }},
		{iqkvs.OpExpiration, true, func(s *retry.Store) error { _, err := s.Expiration(ctx, "k"); return err }},
		{iqkvs.OpLen, true, func(s *retry.Store) error { _, err := s.Len(ctx); return err }},
		{iqkvs.OpBytes, true, func(s *retry.Store) error { _, err := s.Bytes(ctx); return err }},
		{iqkvs.OpGetMany, true, func(s *retry.Store) error { _, err := s.GetMany(ctx, []string{"k"}, nil); return err }},
		{iqkvs.OpSetMany, true, func(s *retry.Store) error {
			return s.SetMany(ctx, []iqkvs.SetItem{{Key: "k", Value: []byte("v")}})
		}},
		{iqkvs.OpDeleteMany, true, func(s *retry.Store) error { return s.DeleteMany(ctx, []string{"k"}) }},
		{iqkvs.OpPing, true, func(s *retry.Store) error { return s.Ping(ctx) }},

		{iqkvs.OpCreate, false, func(s *retry.Store) error {
			_, err := s.Create(ctx, "k", []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
		{iqkvs.OpReplace, false, func(s *retry.Store) error {
			_, err := s.Replace(ctx, "k", []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
		{iqkvs.OpCompareAndSwap, false, func(s *retry.Store) error {
			_, _, err := s.CompareAndSwap(ctx, "k", iqkvs.Version{}, []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
		{iqkvs.OpCompareAndDelete, false, func(s *retry.Store) error {
			_, err := s.CompareAndDelete(ctx, "k", iqkvs.Version{})
			return err
		}},
		{iqkvs.OpIncrement, false, func(s *retry.Store) error { _, err := s.Increment(ctx, "k", 1, 0); return err }},
		{iqkvs.OpSwap, false, func(s *retry.Store) error {
			_, _, err := s.Swap(ctx, "k", []byte("v"), iqkvs.WriteOptions{})
			return err
		}},
		{iqkvs.OpGetAndTouch, false, func(s *retry.Store) error {
			_, _, err := s.GetAndTouch(ctx, "k", time.Minute)
			return err
		}},
		{iqkvs.OpTxn, false, func(s *retry.Store) error { return s.Txn(ctx, func(iqkvs.Tx) error { return nil }) }},
		{iqkvs.OpClear, false, func(s *retry.Store) error { return s.Clear(ctx) }},
		{iqkvs.OpFlush, false, func(s *retry.Store) error { return s.Flush(ctx) }},
	}

	for _, c := range cases {
		t.Run(c.op.String(), func(t *testing.T) {
			store, faulty := faultyUnder(t, kvtest.FaultConfig{
				DefaultErrorRate: 1,
				Classify:         retryable,
			}, fast()...)

			if err := c.call(store); err == nil {
				t.Fatal("the injected failure did not reach the caller")
			}
			got := 0
			calls, _ := faulty.Counts()
			for _, n := range calls {
				got += n
			}
			switch {
			case c.again && got < 2:
				t.Errorf("a retried operation was attempted %d time(s)", got)
			case !c.again && got != 1:
				t.Errorf("a refused operation was attempted %d time(s)", got)
			}
		})
	}
}

// TestPrefixDeletionIsNotRetried is the one place the gate's answer for an
// operation and the wrapper's answer for a call differ, so it is tested rather
// than left to the reader of DeletePrefix's comment.
func TestPrefixDeletionIsNotRetried(t *testing.T) {
	store, faulty := faultyUnder(t, kvtest.FaultConfig{
		DefaultErrorRate: 1,
		Classify: func(op iqkvs.Operation, _ bool) error {
			return &iqkvs.OpError{
				Operation: op, Driver: "fake",
				Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff,
				Err: errors.New("injected"),
			}
		},
	}, fast()...)

	if err := store.DeletePrefix(context.Background(), "p:"); err == nil {
		t.Fatal("the injected failure did not reach the caller")
	}
	calls, _ := faulty.Counts()
	total := 0
	for _, n := range calls {
		total += n
	}
	if total != 1 {
		t.Errorf("a prefix delete was attempted %d times", total)
	}
}

// TestAPartialBatchIsHandedBack is the third trap the checkpoint names.
// Retrying the whole of a partly applied batch repeats the items that
// succeeded, and retrying part of one needs a call this interface does not
// have, so the wrapper refuses and the indexes survive for the caller.
func TestAPartialBatchIsHandedBack(t *testing.T) {
	store, faulty := faultyUnder(t, kvtest.FaultConfig{
		DefaultErrorRate: 1,
		Classify: func(op iqkvs.Operation, _ bool) error {
			return &iqkvs.BatchError{
				Indexes: []int{1},
				Partial: true,
				Err: &iqkvs.OpError{
					Operation: op, Driver: "fake",
					Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff,
					Err: errors.New("injected"),
				},
			}
		},
	}, fast()...)

	err := store.SetMany(context.Background(), []iqkvs.SetItem{
		{Key: "a", Value: []byte("1")}, {Key: "b", Value: []byte("2")},
	})
	var batch *iqkvs.BatchError
	if !errors.As(err, &batch) {
		t.Fatalf("the caller did not get a batch error back: %v", err)
	}
	if len(batch.Indexes) != 1 || batch.Indexes[0] != 1 {
		t.Errorf("the indexes came back as %v", batch.Indexes)
	}

	calls, _ := faulty.Counts()
	if got := calls[iqkvs.OpSetMany]; got != 1 {
		t.Errorf("a partly applied batch was attempted %d times", got)
	}
}

// TestACompleteBatchFailureIsRetried is the other half: a batch that applied
// nothing is a batch that may be sent again.
func TestACompleteBatchFailureIsRetried(t *testing.T) {
	store, faulty := faultyUnder(t, kvtest.FaultConfig{
		DefaultErrorRate: 1,
		Classify: func(op iqkvs.Operation, _ bool) error {
			return &iqkvs.BatchError{
				Indexes: []int{0, 1},
				Partial: false,
				Err: &iqkvs.OpError{
					Operation: op, Driver: "fake",
					Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff,
					Err: errors.New("injected"),
				},
			}
		},
	}, fast()...)

	err := store.SetMany(context.Background(), []iqkvs.SetItem{
		{Key: "a", Value: []byte("1")}, {Key: "b", Value: []byte("2")},
	})
	if err == nil {
		t.Fatal("the injected failure did not reach the caller")
	}
	calls, _ := faulty.Counts()
	if got := calls[iqkvs.OpSetMany]; got < 2 {
		t.Errorf("a batch that applied nothing was attempted %d time(s)", got)
	}
}

// TestAnUnclassifiedFailureIsNotRetried states the first trap rather than
// leaving it to be discovered. An error carrying no classification tells this
// wrapper nothing about whether it reached the backend, and false is the only
// direction that cannot corrupt anything.
func TestAnUnclassifiedFailureIsNotRetried(t *testing.T) {
	store, faulty := faultyUnder(t, kvtest.FaultConfig{
		DefaultErrorRate: 1,
		Classify:         func(iqkvs.Operation, bool) error { return errors.New("a bare error from somewhere") },
	}, fast()...)

	if _, _, err := store.Get(context.Background(), "k"); err == nil {
		t.Fatal("the injected failure did not reach the caller")
	}
	calls, _ := faulty.Counts()
	if got := calls[iqkvs.OpGet]; got != 1 {
		t.Errorf("an unclassified failure was attempted %d times", got)
	}
}

// TestTheAttemptBoundIsTheCallersNumber checks the bound rather than assuming
// the default: a failure that never stops being retryable stops when the count
// says so.
func TestTheAttemptBoundIsTheCallersNumber(t *testing.T) {
	for _, attempts := range []int{1, 2, 5} {
		t.Run(strings.Repeat("x", attempts), func(t *testing.T) {
			store, faulty := faultyUnder(t, kvtest.FaultConfig{
				DefaultErrorRate: 1,
				Classify: func(op iqkvs.Operation, _ bool) error {
					return &iqkvs.OpError{
						Operation: op, Driver: "fake",
						Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff,
						Err: errors.New("injected"),
					}
				},
			}, retry.MaxAttempts(attempts), retry.Backoff(time.Microsecond, 10*time.Microsecond))

			if _, _, err := store.Get(context.Background(), "k"); err == nil {
				t.Fatal("the injected failure did not reach the caller")
			}
			calls, _ := faulty.Counts()
			if got := calls[iqkvs.OpGet]; got != attempts {
				t.Errorf("a bound of %d attempts produced %d", attempts, got)
			}
		})
	}
}

// TestAnExhaustedBudgetRefusesWithSomethingClassifiable holds the budget to
// what the checkpoint asks of it: it bounds retries across callers rather than
// per call, and when it is spent the caller gets an error they can act on
// rather than a bare one.
func TestAnExhaustedBudgetRefusesWithSomethingClassifiable(t *testing.T) {
	ctx := context.Background()
	// One retry per hour: the first call may retry and nothing after it can,
	// without the test waiting for a refill.
	store, faulty := faultyUnder(t, kvtest.FaultConfig{
		DefaultErrorRate: 1,
		Classify: func(op iqkvs.Operation, _ bool) error {
			return &iqkvs.OpError{
				Operation: op, Driver: "fake",
				Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff,
				Err: errors.New("injected"),
			}
		},
	}, retry.MaxAttempts(3), retry.Backoff(time.Microsecond, 10*time.Microsecond), retry.Budget(1, time.Hour))

	if _, _, err := store.Get(ctx, "k"); err == nil {
		t.Fatal("the injected failure did not reach the caller")
	}
	first, _ := faulty.Counts()

	_, _, err := store.Get(ctx, "k")
	if err == nil {
		t.Fatal("the second call reported success")
	}
	second, _ := faulty.Counts()

	if got := second[iqkvs.OpGet] - first[iqkvs.OpGet]; got != 1 {
		t.Errorf("the second call attempted %d times with a spent budget", got)
	}

	var opErr *iqkvs.OpError
	if !errors.As(err, &opErr) {
		t.Fatalf("a spent budget refused with %T, which a caller cannot classify", err)
	}
	if opErr.Kind != iqkvs.KindCapacity {
		t.Errorf("a spent budget reported kind %v", opErr.Kind)
	}
	if opErr.Ambiguous {
		t.Error("a spent budget reported an ambiguous failure, and it consults the budget only for failures that are not")
	}
	if !strings.Contains(opErr.Error(), "budget") {
		t.Errorf("the message does not say what happened: %s", opErr.Error())
	}
}

// TestABudgetRefillsRatherThanStayingSpent is the other half of the budget: it
// is a rate rather than a total, so a wrapper that has been retrying is not
// silently barred from ever retrying again.
func TestABudgetRefillsRatherThanStayingSpent(t *testing.T) {
	ctx := context.Background()
	store, faulty := faultyUnder(t, kvtest.FaultConfig{
		DefaultErrorRate: 1,
		Classify: func(op iqkvs.Operation, _ bool) error {
			return &iqkvs.OpError{
				Operation: op, Driver: "fake",
				Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff,
				Err: errors.New("injected"),
			}
		},
	}, retry.MaxAttempts(2), retry.Backoff(time.Microsecond, 10*time.Microsecond),
		retry.Budget(1, 5*time.Millisecond))

	if _, _, err := store.Get(ctx, "k"); err == nil {
		t.Fatal("the injected failure did not reach the caller")
	}
	before, _ := faulty.Counts()

	// Long enough for one token at this rate, and short enough that the test
	// is not a wait.
	time.Sleep(10 * time.Millisecond)

	if _, _, err := store.Get(ctx, "k"); err == nil {
		t.Fatal("the injected failure did not reach the caller")
	}
	after, _ := faulty.Counts()

	if got := after[iqkvs.OpGet] - before[iqkvs.OpGet]; got != 2 {
		t.Errorf("after a refill the call attempted %d times", got)
	}
}

// TestCancellationDuringABackoffStopsImmediately is the context bound. A retry
// that outlives the caller's deadline is a retry nobody is waiting for, so the
// wait ends, no further attempt is made, and what the caller gets is the reason
// they stopped waiting.
func TestCancellationDuringABackoffStopsImmediately(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store, faulty := faultyUnder(t, kvtest.FaultConfig{
		DefaultErrorRate: 1,
		Classify: func(op iqkvs.Operation, _ bool) error {
			return &iqkvs.OpError{
				Operation: op, Driver: "fake",
				Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryBackoff,
				Err: errors.New("injected"),
			}
		},
	}, retry.MaxAttempts(5), retry.Backoff(time.Minute, time.Minute))

	go func() {
		time.Sleep(5 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	_, _, err := store.Get(ctx, "k")
	took := time.Since(start)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("a cancelled backoff returned %v", err)
	}
	if took > 30*time.Second {
		t.Errorf("it waited %v after the cancellation", took)
	}
	calls, _ := faulty.Counts()
	if got := calls[iqkvs.OpGet]; got != 1 {
		t.Errorf("the wrapper attempted %d times after the context ended", got)
	}
}

// TestASuccessIsNotDelayedOrCounted is the plain case, which is worth a test
// because everything else here is about failure: a call that works reaches the
// store once and returns what it returned.
func TestASuccessIsNotDelayedOrCounted(t *testing.T) {
	ctx := context.Background()
	store, faulty := faultyUnder(t, kvtest.FaultConfig{}, fast()...)

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	value, found, err := store.Get(ctx, "k")
	if err != nil || !found || string(value) != "v" {
		t.Fatalf("value=%q found=%v err=%v", value, found, err)
	}

	calls, _ := faulty.Counts()
	if calls[iqkvs.OpSet] != 1 || calls[iqkvs.OpGet] != 1 {
		t.Errorf("a successful call reached the store %d and %d times", calls[iqkvs.OpSet], calls[iqkvs.OpGet])
	}
}
