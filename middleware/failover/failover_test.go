package failover_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/clock"
	"github.com/iqhive/iqkvs/internal/sequtil"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/middleware/failover"
)

// pair builds the stack every switch-over test runs over: two fault injectors
// that can be partitioned and healed independently, and the failover, with time
// supplied by a clock the test moves.
func pair(t *testing.T, opts ...failover.Option) (*failover.Store, *kvtest.Faulty, *kvtest.Faulty, *clock.Fake) {
	t.Helper()

	fake := clock.NewFake(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC))
	primary := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{})
	secondary := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{})
	store := failover.Wrap(primary, secondary, append([]failover.Option{
		failover.WithRecoveryInterval(time.Minute),
		failover.WithClock(fake),
	}, opts...)...)
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("closing: %v", err)
		}
	})
	return store, primary, secondary, fake
}

// TestWithThePrimaryHealthyNothingReachesTheSecondary is the ordinary case, and
// it is asserted through both stores' counts rather than through one.
func TestWithThePrimaryHealthyNothingReachesTheSecondary(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	store, primary, secondary, _ := pair(t)

	for range 5 {
		if err := store.Set(ctx, "k", []byte("v")); err != nil {
			t.Fatal(err)
		}
		if _, _, err := store.Get(ctx, "k"); err != nil {
			t.Fatal(err)
		}
		if err := store.Delete(ctx, "gone"); err != nil {
			t.Fatal(err)
		}
	}

	onPrimary, _ := primary.Counts()
	onSecondary, _ := secondary.Counts()
	if onPrimary[iqkvs.OpGet] != 5 || onPrimary[iqkvs.OpSet] != 5 || onPrimary[iqkvs.OpDelete] != 5 {
		t.Errorf("the primary saw %v", onPrimary)
	}
	for op, n := range onSecondary {
		if n != 0 {
			t.Errorf("%v reached the secondary %d times with the primary healthy", op, n)
		}
	}
	if store.OnSecondary() {
		t.Error("the wrapper reports that it is on the secondary")
	}
}

// TestAPartitionedPrimaryMovesReadsToTheSecondary is the switch-over.
func TestAPartitionedPrimaryMovesReadsToTheSecondary(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	store, primary, secondary, _ := pair(t)

	// A value only the secondary has, so that a read answered from it is
	// unmistakable.
	if err := secondary.Set(ctx, "k", []byte("from the secondary")); err != nil {
		t.Fatal(err)
	}
	primary.Partition()

	got, found, err := store.Get(ctx, "k")
	if err != nil {
		t.Fatalf("the read failed: %v", err)
	}
	if !found || string(got) != "from the secondary" {
		t.Fatalf("the read gave value=%q found=%v", got, found)
	}
	if !store.OnSecondary() {
		t.Error("the wrapper is still on the primary after the switch-over")
	}

	// And it stays there: the reads after it do not try the partitioned
	// primary again.
	before, _ := primary.Counts()
	for range 5 {
		if _, _, err := store.Get(ctx, "k"); err != nil {
			t.Fatal(err)
		}
	}
	after, _ := primary.Counts()
	if got := after[iqkvs.OpGet] - before[iqkvs.OpGet]; got != 0 {
		t.Errorf("five reads after the switch-over reached the partitioned primary %d times", got)
	}
	if onSecondary, _ := secondary.Counts(); onSecondary[iqkvs.OpGet] < 6 {
		t.Errorf("the secondary saw %d reads", onSecondary[iqkvs.OpGet])
	}
}

// TestAWriteFailsOverWhenTheFailureSaysItDidNotHappen is the permitted half of
// the write rule.
func TestAWriteFailsOverWhenTheFailureSaysItDidNotHappen(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	store, primary, secondary, _ := pair(t)

	// Partition is the wrapper's own unambiguous failure: unavailable, backoff,
	// not ambiguous, which is a write that certainly did not happen.
	primary.Partition()

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("the write did not fail over: %v", err)
	}

	// It is in the secondary, and only in the secondary.
	got, found, err := secondary.Get(ctx, "k")
	if err != nil || !found || string(got) != "v" {
		t.Errorf("the secondary has value=%q found=%v err=%v", got, found, err)
	}
	primary.Heal()
	if _, found, err := primary.Get(ctx, "k"); err != nil || found {
		t.Errorf("the primary has the value too: found=%v err=%v", found, err)
	}
}

// TestAnAmbiguousWriteIsNotReissued is the error and retry model seen from the other side, and
// it is the assertion this whole package is arranged around.
func TestAnAmbiguousWriteIsNotReissued(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	fake := clock.NewFake(time.Now())

	// The primary applies the write and then reports an ambiguous failure,
	// which is the case a failover must not answer by writing it again
	// somewhere else.
	primary := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{AmbiguousWriteRate: 1})
	secondary := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{})
	store := failover.Wrap(primary, secondary, failover.WithClock(fake))
	defer func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	}()

	err := store.Set(ctx, "k", []byte("v"))
	if err == nil {
		t.Fatal("the ambiguous write reported success")
	}
	if !iqkvs.IsAmbiguous(err) {
		t.Fatalf("the failure is not ambiguous: %v", err)
	}

	// Nothing reached the secondary. That is the whole of the rule: the write
	// may have been applied to the primary, and applying it again elsewhere
	// would have applied it twice.
	onSecondary, _ := secondary.Counts()
	if onSecondary[iqkvs.OpSet] != 0 {
		t.Errorf("an ambiguous write was reissued against the secondary %d times", onSecondary[iqkvs.OpSet])
	}

	// And the store still switched over, because an ambiguous failure is still
	// evidence that the primary is unwell.
	if !store.OnSecondary() {
		t.Error("an ambiguous failure left the wrapper on the primary")
	}
}

// TestACallersOwnMistakeDoesNotFailOver is the same judgement the breaker
// makes: a request the store refused is not a store that stopped answering.
func TestACallersOwnMistakeDoesNotFailOver(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	store, _, secondary, _ := pair(t)

	for range 10 {
		if err := store.SetTTL(ctx, "k", []byte("v"), -time.Second); !errors.Is(err, iqkvs.ErrInvalidTTL) {
			t.Fatalf("a negative expiry gave %v", err)
		}
	}
	if store.OnSecondary() {
		t.Error("ten invalid expiries moved the wrapper to the secondary")
	}
	if onSecondary, _ := secondary.Counts(); onSecondary[iqkvs.OpSet] != 0 {
		t.Errorf("an invalid expiry reached the secondary %d times", onSecondary[iqkvs.OpSet])
	}
}

// TestANilContextIsTheCallersMistake is a call made with a nil context, which
// the portable API contract says is an invalid argument, and which the stores here
// report as one. It says nothing about the store, so it moves the wrapper to
// neither store, and the wrapper hands the store's answer back rather than
// asking the nil context whether it had ended, which panicked. Each call is
// made with the primary current and again with the secondary current, and a
// walk is asked as well as a read and a write, because each reaches the same
// judgement by its own path.
func TestANilContextIsTheCallersMistake(t *testing.T) {
	var nilCtx context.Context
	store, primary, _, _ := pair(t)
	if err := store.Set(testutil.CleanupContext(t), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}

	calls := map[string]func() error{
		"Get": func() error {
			_, _, err := store.Get(nilCtx, "k")
			return err
		},
		"Set":    func() error { return store.Set(nilCtx, "k", []byte("v")) },
		"Delete": func() error { return store.Delete(nilCtx, "k") },
		"Keys": func() error {

			advance, finish := sequtil.Pull2(store.Keys(nilCtx, iqkvs.ScanOptions{Prefix: "k", Limit: 10}))
			defer finish()
			for {
				_, nextValue, available := advance()
				if !available {
					break
				}
				err := nextValue
				{
					if err != nil {
						return err
					}
				}
			}
			finish()

			return nil
		},
		"Scan": func() error {

			advance2, finish2 := sequtil.Pull2(store.Scan(nilCtx, iqkvs.ScanOptions{Prefix: "k", Limit: 10}))
			defer finish2()
			for {
				_, nextValue2, available2 := advance2()
				if !available2 {
					break
				}
				err := nextValue2
				{
					if err != nil {
						return err
					}
				}
			}
			finish2()

			return nil
		},
		"NewIterator": func() error {
			it, err := store.NewIterator(nilCtx, iqkvs.ScanOptions{Prefix: "k", Limit: 10})
			if err == nil {
				_ = it.Close()
			}
			return err
		},
	}
	check := func(where string, onSecondary bool) {
		t.Helper()
		for name, call := range calls {
			if err := call(); !errors.Is(err, iqkvs.ErrInvalidArgument) {
				t.Errorf("with the %s current, %s with a nil context returned %v, want ErrInvalidArgument",
					where, name, err)
			}
			if store.OnSecondary() != onSecondary {
				t.Fatalf("with the %s current, %s with a nil context moved the wrapper", where, name)
			}
		}
	}

	check("primary", false)

	primary.Partition()
	if _, _, err := store.Get(testutil.CleanupContext(t), "k"); err != nil {
		t.Fatalf("the read that should switch over failed: %v", err)
	}
	if !store.OnSecondary() {
		t.Fatal("the wrapper did not switch to the secondary")
	}
	check("secondary", true)
}

// TestHealingAndAPingReturnServiceToThePrimary is the recovery path, and Ping
// is a real path here rather than an assumed one: the injector's Ping goes
// through the same gate every other operation does, so it fails while the store
// is partitioned.
func TestHealingAndAPingReturnServiceToThePrimary(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	store, primary, secondary, fake := pair(t)

	primary.Partition()
	if _, _, err := store.Get(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	if !store.OnSecondary() {
		t.Fatal("the wrapper did not switch over")
	}

	// Before the interval, nothing is probed.
	fake.Advance(30 * time.Second)
	before, _ := primary.Counts()
	if _, _, err := store.Get(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	if after, _ := primary.Counts(); after[iqkvs.OpPing] != before[iqkvs.OpPing] {
		t.Error("the primary was pinged before the recovery interval")
	}

	// After it and still partitioned, the ping fails and service stays put.
	fake.Advance(31 * time.Second)
	if _, _, err := store.Get(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	if !store.OnSecondary() {
		t.Error("a failed ping returned service to a partitioned primary")
	}

	// Healed and past the interval again, the ping answers and service returns.
	primary.Heal()
	fake.Advance(time.Minute + time.Second)
	if err := store.Set(ctx, "back", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if store.OnSecondary() {
		t.Fatal("the wrapper did not return to the healed primary")
	}
	if _, found, err := primary.Get(ctx, "back"); err != nil || !found {
		t.Errorf("the write after recovery did not reach the primary: found=%v err=%v", found, err)
	}
	if onSecondary, _ := secondary.Counts(); onSecondary[iqkvs.OpSet] != 0 {
		t.Errorf("the write after recovery reached the secondary %d times", onSecondary[iqkvs.OpSet])
	}
}

// TestOnePingPerIntervalHoweverManyCallersAsk is what stops a fleet of callers
// from pinging a recovering primary once each.
func TestOnePingPerIntervalHoweverManyCallersAsk(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	store, primary, _, fake := pair(t)

	primary.Partition()
	if _, _, err := store.Get(ctx, "k"); err != nil {
		t.Fatal(err)
	}

	fake.Advance(time.Minute + time.Second)
	before, _ := primary.Counts()
	for range 20 {
		if _, _, err := store.Get(ctx, "k"); err != nil {
			t.Fatal(err)
		}
	}
	after, _ := primary.Counts()
	if got := after[iqkvs.OpPing] - before[iqkvs.OpPing]; got != 1 {
		t.Errorf("twenty calls past the interval pinged the primary %d times", got)
	}
}

// TestACallTheCallerSpoiltSpendsNoRecoveryPing: once the recovery interval has
// passed, the next call pings the primary to find out whether it is back, and
// the calls after it wait for the next interval. A call made with a nil
// context, or with one the caller had already cancelled, passed that context
// to the ping, which at this primary, a fake that checks its context, failed
// for the caller's reason, and the pair stayed on the secondary for another
// interval with the primary healed. Such a call now leaves the ping to the
// next call.
func TestACallTheCallerSpoiltSpendsNoRecoveryPing(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	for name, spoilt := range map[string]context.Context{"nil": nil, "cancelled": cancelled} {
		t.Run(name, func(t *testing.T) {
			store, primary, _, fake := pair(t)
			primary.Partition()
			if _, _, err := store.Get(testutil.CleanupContext(t), "k"); err != nil {
				t.Fatal(err)
			}
			if !store.OnSecondary() {
				t.Fatal("the wrapper did not switch over")
			}

			primary.Heal()
			fake.Advance(time.Minute + time.Second)
			before, _ := primary.Counts()
			_, _, _ = store.Get(spoilt, "k")
			if after, _ := primary.Counts(); after[iqkvs.OpPing] != before[iqkvs.OpPing] {
				t.Errorf("a call with a %s context pinged the primary", name)
			}
			if _, _, err := store.Get(testutil.CleanupContext(t), "k"); err != nil {
				t.Fatal(err)
			}
			if store.OnSecondary() {
				t.Errorf("after a call with a %s context, the next call past the interval left the pair "+
					"on the secondary with the primary healed", name)
			}
		})
	}
}

// TestAPingWhoseContextEndsWhileItIsMadeIsSpent is the other half of that
// rule. A call whose context is live when the ping is due claims it, and a
// context that ends while the ping is made does not give it back: the next
// call inside the interval does not ping, and the pair stays on the secondary,
// so that callers whose deadlines end before a primary that is down answers do
// not each ping it in turn. The primary here ends the caller's context itself
// before it answers the ping, so the test does not depend on timing.
func TestAPingWhoseContextEndsWhileItIsMadeIsSpent(t *testing.T) {
	fake := clock.NewFake(time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC))
	faulty := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{})
	primary := &endsItsPing{Faulty: faulty}
	secondary := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{})
	store := failover.Wrap(primary, secondary, failover.WithRecoveryInterval(time.Minute), failover.WithClock(fake))
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("closing: %v", err)
		}
	})

	faulty.Partition()
	if _, _, err := store.Get(testutil.CleanupContext(t), "k"); err != nil {
		t.Fatal(err)
	}
	if !store.OnSecondary() {
		t.Fatal("the wrapper did not switch over")
	}

	faulty.Heal()
	fake.Advance(time.Minute + time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	primary.cancel = cancel
	_, _, _ = store.Get(ctx, "k")
	if ctx.Err() == nil {
		t.Fatal("the ping did not end its caller's context, so this test proves nothing")
	}
	if pinged, _ := faulty.Counts(); pinged[iqkvs.OpPing] != 1 {
		t.Fatalf("the call past the interval pinged the primary %d times, want once", pinged[iqkvs.OpPing])
	}

	if _, _, err := store.Get(testutil.CleanupContext(t), "k"); err != nil {
		t.Fatal(err)
	}
	if pinged, _ := faulty.Counts(); pinged[iqkvs.OpPing] != 1 || !store.OnSecondary() {
		t.Errorf("after a ping whose context ended while it was made, the next call inside the interval "+
			"pinged the primary %d more times and left the pair on the secondary=%v, want no ping and the secondary",
			pinged[iqkvs.OpPing]-1, store.OnSecondary())
	}
}

// endsItsPing is a primary that, once cancel is set, ends the caller's context
// and then pings the store underneath with it, as a deadline that expires
// while the ping is made would.
type endsItsPing struct {
	*kvtest.Faulty
	cancel context.CancelFunc
}

func (p *endsItsPing) Ping(ctx context.Context) error {
	if p.cancel != nil {
		p.cancel()
	}
	return p.Faulty.Ping(ctx)
}

// Features is this type's own method set, so that the failover reaches the
// Ping above rather than the fault injector's.
func (p *endsItsPing) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(p) }

// TestWhenNeitherStoreAnswersBothFailuresSurvive is what a caller needs when
// the whole pair is down: which of the two failed is not knowable from here, so
// both are kept.
func TestWhenNeitherStoreAnswersBothFailuresSurvive(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	store, primary, secondary, _ := pair(t)

	primary.Partition()
	secondary.Partition()

	_, _, err := store.Get(ctx, "k")
	if err == nil {
		t.Fatal("two partitioned stores answered")
	}
	if !errors.Is(err, iqkvs.ErrUnavailable) {
		t.Errorf("the failure does not match ErrUnavailable: %v", err)
	}

	// The classification survives the join, so a caller can still act on it.
	if !errors.As(err, new(*iqkvs.OpError)) {
		t.Errorf("the failure carries no classification: %v", err)
	}
}

// TestASecondaryThatFailsIsNotRetriedAgainstItself checks the end of the line:
// there is nowhere further to go, and the wrapper does not loop looking.
func TestASecondaryThatFailsIsNotRetriedAgainstItself(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	store, primary, secondary, _ := pair(t)

	primary.Partition()
	if _, _, err := store.Get(ctx, "k"); err != nil {
		t.Fatal(err)
	}

	secondary.Partition()
	before, _ := secondary.Counts()
	if _, _, err := store.Get(ctx, "k"); err == nil {
		t.Fatal("a partitioned secondary answered")
	}
	after, _ := secondary.Counts()
	if got := after[iqkvs.OpGet] - before[iqkvs.OpGet]; got != 1 {
		t.Errorf("one read reached the failing secondary %d times", got)
	}
}
