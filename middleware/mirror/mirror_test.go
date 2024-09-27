package mirror_test

import (
	"context"
	"errors"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/middleware/mirror"
	"iter"
	"maps"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// closeStore closes a store and reports what it refused.
func closeStore(t *testing.T, s *mirror.Store) {
	t.Helper()
	if err := s.Close(); err != nil {
		t.Errorf("closing the mirror: %v", err)
	}
}

// errPrimary and errSecondary are the per-member sentinels the classification
// tests inject, so that a failure names which member produced it without
// anybody parsing a message.
var (
	errPrimary   = errors.New("the primary is not answering")
	errSecondary = errors.New("the secondary is not answering")
)

// failing returns a member that fails every write of op, ambiguously or not,
// with the given sentinel.
func failing(sentinel error, op iqkvs.Operation, ambiguous bool) *kvtest.Faulty {
	cfg := kvtest.FaultConfig{
		Seed:      1,
		ErrorRate: map[iqkvs.Operation]float64{},
		Classify: func(_ iqkvs.Operation, amb bool) error {
			kind, retry := iqkvs.KindNotAvailable, iqkvs.RetryBackoff
			if amb {
				kind, retry = iqkvs.KindTimeout, iqkvs.RetryUnsafe
			}
			return &iqkvs.OpError{
				Operation: op, Driver: "kvtest/faulty", Kind: kind,
				Retry: retry, Ambiguous: amb, Err: sentinel,
			}
		},
	}
	switch {
	case ambiguous:
		// The write is applied and then reported as failed, which is exactly
		// the case a caller cannot tell apart from one that never landed.
		cfg.AmbiguousWriteRate = 1
	default:
		cfg.ErrorRate[op] = 1
	}
	return kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), cfg)
}

// TestAWriteThatMayHaveCommittedOnTheFailingMemberIsAmbiguous is the sentence
// this shape exists to get right.
func TestAWriteThatMayHaveCommittedOnTheFailingMemberIsAmbiguous(t *testing.T) {
	ctx := testutil.CleanupContext(t)

	for name, tc := range map[string]struct {
		primary, secondary *kvtest.Faulty
		sentinel           error
	}{
		"the primary is the one in doubt": {
			primary:   failing(errPrimary, iqkvs.OpSet, true),
			secondary: kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{Seed: 2}),
			sentinel:  errPrimary,
		},
		"the secondary is the one in doubt": {
			primary:   kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{Seed: 2}),
			secondary: failing(errSecondary, iqkvs.OpSet, true),
			sentinel:  errSecondary,
		},
	} {
		t.Run(name, func(t *testing.T) {
			store := mirror.New(tc.primary, tc.secondary)
			defer closeStore(t, store)

			err := store.Set(ctx, "k", []byte("v"))
			if err == nil {
				t.Fatal("a write that failed on one member was reported as having succeeded")
			}
			if !errors.Is(err, tc.sentinel) {
				t.Errorf("the failure does not reach the member's own error: %v", err)
			}
			if !iqkvs.IsAmbiguous(err) {
				t.Errorf("the failure is not reported as ambiguous, so a caller may reissue a "+
					"write that may already have been applied: %v", err)
			}
			if iqkvs.IsRetryable(err) {
				t.Errorf("the failure is reported as retryable although it is ambiguous: %v", err)
			}

			// And nothing reissued it. One call to each member, which is what
			// makes the classification worth anything: a wrapper that
			// classified correctly and then retried anyway would pass every
			// assertion above.
			for who, member := range map[string]*kvtest.Faulty{"primary": tc.primary, "secondary": tc.secondary} {
				calls, _ := member.Counts()
				if calls[iqkvs.OpSet] != 1 {
					t.Errorf("the %s saw %d writes for one call", who, calls[iqkvs.OpSet])
				}
			}
		})
	}
}

// TestAWriteThatCertainlyDidNotCommitIsNotAmbiguous is the other half of the
// rule, and the one a wrapper gets wrong by being cautious: marking everything
// ambiguous makes IsAmbiguous useless, because the flag then says only that a
// write failed.
func TestAWriteThatCertainlyDidNotCommitIsNotAmbiguous(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	primary := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{Seed: 2})
	secondary := failing(errSecondary, iqkvs.OpSet, false)
	store := mirror.New(primary, secondary)
	defer closeStore(t, store)

	err := store.Set(ctx, "k", []byte("v"))
	if err == nil {
		t.Fatal("a write that failed on the secondary was reported as having succeeded")
	}
	if !errors.Is(err, errSecondary) {
		t.Errorf("the failure does not reach the secondary's own error: %v", err)
	}
	if iqkvs.IsAmbiguous(err) {
		t.Errorf("a write the member refused outright is reported as ambiguous: %v", err)
	}
	// The primary has it, and the message says so, which is what a caller
	// repairing the pair needs to know.
	if _, found, err := primary.Get(ctx, "k"); err != nil || !found {
		t.Errorf("the primary does not have the value: found=%v err=%v", found, err)
	}
}

// TestBothMembersFailingKeepsBothFailures, because which of them a reader needs
// is not knowable from inside this wrapper.
func TestBothMembersFailingKeepsBothFailures(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	primary := failing(errPrimary, iqkvs.OpSet, false)
	secondary := failing(errSecondary, iqkvs.OpSet, false)
	store := mirror.New(primary, secondary)
	defer closeStore(t, store)

	err := store.Set(ctx, "k", []byte("v"))
	if !errors.Is(err, errPrimary) || !errors.Is(err, errSecondary) {
		t.Errorf("the failure reaches only one member's error: %v", err)
	}
}

// TestAcknowledgingThePrimaryCountsWhatItDoesNotReport, which is the size of
// the gap between the two members.
func TestAcknowledgingThePrimaryCountsWhatItDoesNotReport(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	primary := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{Seed: 2})
	secondary := failing(errSecondary, iqkvs.OpSet, false)
	store := mirror.New(primary, secondary, mirror.WithAcknowledgement(mirror.AckPrimary))
	defer closeStore(t, store)

	for i := range 5 {
		if err := store.Set(ctx, "k"+strconv.Itoa(i), []byte("v")); err != nil {
			t.Fatalf("a write the primary accepted was reported as failed: %v", err)
		}
	}
	if got := store.SecondaryFailures(); got != 5 {
		t.Errorf("the mirror counted %d secondary failures for five writes it did not report", got)
	}
}

// TestAReadFallsBackToTheSecondary is what makes this a migration rather than a
// copy: the primary starts empty and fills as the application runs.
func TestAReadFallsBackToTheSecondary(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	primary := kvtest.NewFake(kvtest.FakeOptions{})
	secondary := kvtest.NewFake(kvtest.FakeOptions{})
	if err := secondary.Set(ctx, "old", []byte("from-before")); err != nil {
		t.Fatalf("seeding the secondary: %v", err)
	}
	store := mirror.New(primary, secondary)
	defer closeStore(t, store)

	value, found, err := store.Get(ctx, "old")
	if err != nil || !found || string(value) != "from-before" {
		t.Fatalf("the read did not fall back: %q found=%v err=%v", value, found, err)
	}
	if got := store.Fallbacks(); got != 1 {
		t.Errorf("the mirror counted %d fallbacks for one", got)
	}

	// A key neither member has is a miss rather than an error, and is not
	// counted as a fallback.
	if _, found, err := store.Get(ctx, "never"); err != nil || found {
		t.Errorf("a key neither member has: found=%v err=%v", found, err)
	}
	if got := store.Fallbacks(); got != 1 {
		t.Errorf("a miss on both members was counted as a fallback: %d", got)
	}
}

// TestAReadDoesNotFallBackOnTheCallersOwnMistake, because a request the primary
// refused because the request was wrong will be refused just as firmly by the
// secondary, and asking twice turns one error into two round trips.
func TestAReadDoesNotFallBackOnTheCallersOwnMistake(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	primary := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{
		Seed:      3,
		ErrorRate: map[iqkvs.Operation]float64{iqkvs.OpGet: 1},
		Classify: func(op iqkvs.Operation, _ bool) error {
			return &iqkvs.OpError{
				Operation: op, Driver: "kvtest/faulty", Kind: iqkvs.KindInvalid,
				Retry: iqkvs.RetryNever, Err: iqkvs.ErrInvalidArgument,
			}
		},
	})
	secondary := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{Seed: 4})
	store := mirror.New(primary, secondary)
	defer closeStore(t, store)

	if _, _, err := store.Get(ctx, "k"); !errors.Is(err, iqkvs.ErrInvalidArgument) {
		t.Errorf("the read returned %v", err)
	}
	calls, _ := secondary.Counts()
	if calls[iqkvs.OpGet] != 0 {
		t.Errorf("the secondary was asked %d times about a request the primary called invalid", calls[iqkvs.OpGet])
	}
}

// TestANilContextIsTheCallersMistake is a read made with a nil context, which
// the portable API contract says is an invalid argument, and which the primaries here
// report as one. It is the caller's mistake, so the primary's answer goes back
// and the secondary is not asked. The judgement of whether to ask it began by
// asking the nil context whether it had ended, which panicked in Get,
// GetString, Exists and Append. View never asked, and is here so that all five
// reads a fallback can serve are held to the same answer.
func TestANilContextIsTheCallersMistake(t *testing.T) {
	var nilCtx context.Context
	reads := map[string]func(*mirror.Store) error{
		"Get": func(s *mirror.Store) error {
			_, _, err := s.Get(nilCtx, "k")
			return err
		},
		"GetString": func(s *mirror.Store) error {
			_, _, err := s.GetString(nilCtx, "k")
			return err
		},
		"Exists": func(s *mirror.Store) error {
			_, err := s.Exists(nilCtx, "k")
			return err
		},
		"Append": func(s *mirror.Store) error {
			_, _, err := s.Append(nilCtx, "k", nil)
			return err
		},
		"View": func(s *mirror.Store) error {
			_, err := s.View(nilCtx, "k", func([]byte) error { return nil })
			return err
		},
	}
	ask := func(t *testing.T, store *mirror.Store, name string, read func(*mirror.Store) error) {
		t.Helper()
		defer func() {
			if r := recover(); r != nil {
				t.Errorf("%s with a nil context panicked: %v", name, r)
			}
		}()
		if err := read(store); !errors.Is(err, iqkvs.ErrInvalidArgument) {
			t.Errorf("%s with a nil context returned %v, want ErrInvalidArgument", name, err)
		}
	}
	seeded := func(t *testing.T, s iqkvs.Store) iqkvs.Store {
		t.Helper()
		if err := s.Set(testutil.CleanupContext(t), "k", []byte("v")); err != nil {
			t.Fatalf("seeding the secondary: %v", err)
		}
		return s
	}

	// The key is on the secondary only, so each read would fall back if it
	// were judged worth one.
	for name, primary := range map[string]func() iqkvs.Store{
		"fake":   func() iqkvs.Store { return kvtest.NewFake(kvtest.FakeOptions{}) },
		"memory": func() iqkvs.Store { return memory.NewBalanced(memory.Config{}) },
	} {
		t.Run(name, func(t *testing.T) {
			store := mirror.New(primary(), seeded(t, kvtest.NewFake(kvtest.FakeOptions{})))
			defer closeStore(t, store)
			for read, call := range reads {
				ask(t, store, read, call)
			}
			if got := store.Fallbacks(); got != 0 {
				t.Errorf("%d reads with a nil context were counted as fallbacks", got)
			}
		})
	}

	// The fault injector counts what reaches it, so over it the secondary is
	// seen not to be asked. It offers Get, Exists and View of the five.
	t.Run("counted", func(t *testing.T) {
		secondary := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{})
		seeded(t, secondary)
		store := mirror.New(kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{}), secondary)
		defer closeStore(t, store)
		before, _ := secondary.Counts()
		for _, read := range []string{"Get", "Exists", "View"} {
			ask(t, store, read, reads[read])
		}
		after, _ := secondary.Counts()
		for _, op := range []iqkvs.Operation{iqkvs.OpGet, iqkvs.OpExists} {
			if after[op] != before[op] {
				t.Errorf("the secondary was asked %d times for %v with a nil context", after[op]-before[op], op)
			}
		}
	})
}

// TestEveryWriteReachesBothMembers, which is the whole of what a mirror is.
func TestEveryWriteReachesBothMembers(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	primary := kvtest.NewFake(kvtest.FakeOptions{})
	secondary := kvtest.NewFake(kvtest.FakeOptions{})
	store := mirror.New(primary, secondary)
	defer closeStore(t, store)

	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	for who, member := range map[string]iqkvs.Store{"primary": primary, "secondary": secondary} {
		if _, found, err := member.Get(ctx, "k"); err != nil || !found {
			t.Errorf("the %s does not have the value: found=%v err=%v", who, found, err)
		}
	}
	if err := store.Delete(ctx, "k"); err != nil {
		t.Fatalf("deleting: %v", err)
	}
	for who, member := range map[string]iqkvs.Store{"primary": primary, "secondary": secondary} {
		if _, found, err := member.Get(ctx, "k"); err != nil || found {
			t.Errorf("the %s still has the value: found=%v err=%v", who, found, err)
		}
	}
}

// TestClosingLeavesBorrowedMembersOpen is the portable API contract item 7 on a composite.
func TestClosingLeavesBorrowedMembersOpen(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	primary := kvtest.NewFake(kvtest.FakeOptions{})
	secondary := kvtest.NewFake(kvtest.FakeOptions{})
	store := mirror.New(primary, secondary)

	if err := store.Close(); err != nil {
		t.Fatalf("closing: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Errorf("closing twice: %v", err)
	}
	for who, member := range map[string]iqkvs.Store{"primary": primary, "secondary": secondary} {
		if err := member.Set(ctx, "after-close", []byte("v")); err != nil {
			t.Errorf("the %s was closed with the mirror: %v", who, err)
		}
	}
	if err := store.Set(ctx, "after-close", []byte("v")); !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("a write to the closed mirror returned %v", err)
	}
}

// TestClosingWithOperationsInFlightIsSafe is the driver report item 3's second half,
// with the goroutine count it asks for.
func TestClosingWithOperationsInFlightIsSafe(t *testing.T) {
	ctx := context.Background()
	store := mirror.New(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.NewFake(kvtest.FakeOptions{}))
	before := runtime.NumGoroutine()

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				key := "flight-" + strconv.Itoa(i) + "-" + strconv.Itoa(n)
				_ = store.Set(ctx, key, []byte("v"))
				_, _, _ = store.Get(ctx, key)
			}
		}()
	}
	time.Sleep(time.Millisecond)
	if err := store.Close(); err != nil {
		t.Errorf("closing with operations in flight: %v", err)
	}
	close(stop)
	wg.Wait()

	for range 50 {
		runtime.Gosched()
		if runtime.NumGoroutine() <= before {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Errorf("goroutines went from %d to %d and stayed there", before, runtime.NumGoroutine())
}

// TestOpenOwnsWhatItBuilt is the other half of the portable API contract item 7.
func TestOpenOwnsWhatItBuilt(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	scheme := register(t, "mirror-test-owned", func(context.Context, dsn.URL) (iqkvs.Store, error) {
		return kvtest.NewFake(kvtest.FakeOptions{}), nil
	})

	store, err := mirror.Open(ctx, scheme+"://primary", scheme+"://secondary")
	if err != nil {
		t.Fatalf("opening: %v", err)
	}
	if err := store.Set(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("setting: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("closing: %v", err)
	}
	primary, secondary := store.Stores()
	for who, member := range map[string]iqkvs.Store{"primary": primary, "secondary": secondary} {
		if err := member.Set(ctx, "after-close", []byte("v")); !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("the %s this store built is still open: %v", who, err)
		}
	}
}

// TestOpenClosesThePrimaryWhenTheSecondaryFails, because a constructor that
// returns an error and leaves a backend open has leaked it.
func TestOpenClosesThePrimaryWhenTheSecondaryFails(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	var opened []iqkvs.Store
	var mu sync.Mutex
	good := register(t, "mirror-test-good", func(context.Context, dsn.URL) (iqkvs.Store, error) {
		m := kvtest.NewFake(kvtest.FakeOptions{})
		mu.Lock()
		opened = append(opened, m)
		mu.Unlock()
		return m, nil
	})
	bad := register(t, "mirror-test-bad", func(context.Context, dsn.URL) (iqkvs.Store, error) {
		return nil, errors.New("this backend is not there")
	})

	const password = "hunter2-and-then-some"
	switch _, err := mirror.Open(ctx, good+"://a", bad+"://user:"+password+"@b"); {
	case err != nil:
		kvtest.AssertNoSecret(t, err, password)
	default:
		t.Fatal("opening over a member that is not there succeeded")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(opened) != 1 {
		t.Fatalf("%d members were built before the failure", len(opened))
	}
	if err := opened[0].Set(ctx, "k", []byte("v")); !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("the primary is still open after the secondary failed: %v", err)
	}
}

// TestTheSameStoreTwiceIsRefused, because every write would be applied to it
// twice and an increment is not the only operation that would notice.
func TestTheSameStoreTwiceIsRefused(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("the constructor accepted one store as both members")
		}
	}()
	one := kvtest.NewFake(kvtest.FakeOptions{})
	mirror.New(one, one)
}

// memberRefusal is a member's own error type, which a caller of Open reaches
// with errors.As.
type memberRefusal struct{ code int }

func (e *memberRefusal) Error() string { return "the member refused: code " + strconv.Itoa(e.code) }

// TestOpenKeepsAMembersFailureReachable pins that Open wraps a member's
// failure rather than flattening it into a message, as sharded.Open did.
func TestOpenKeepsAMembersFailureReachable(t *testing.T) {
	ctx := testutil.CleanupContext(t)
	good := register(t, "mirror-test-reachable-good", func(context.Context, dsn.URL) (iqkvs.Store, error) {
		return kvtest.NewFake(kvtest.FakeOptions{}), nil
	})
	bad := register(t, "mirror-test-reachable-bad", func(context.Context, dsn.URL) (iqkvs.Store, error) {
		return nil, fmt.Errorf("%w: %w", iqkvs.ErrUnavailable, &memberRefusal{code: 7})
	})
	for _, c := range []struct{ name, primary, secondary string }{
		{"ThePrimary", bad + "://a", good + "://b"},
		{"TheSecondary", good + "://a", bad + "://b"},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := mirror.Open(ctx, c.primary, c.secondary)
			var refusal *memberRefusal
			switch {
			case err == nil:
				t.Fatal("opening over a member that is not there succeeded")
			case !errors.Is(err, iqkvs.ErrUnavailable):
				t.Errorf("errors.Is does not find the member's sentinel through %v", err)
			case !errors.As(err, &refusal) || refusal.code != 7:
				t.Errorf("errors.As does not find the member's own error through %v", err)
			}
		})
	}
}

// TestOpenRefusesWhatNewPanicsOnAndClosesWhatItBuilt is Open given members no
// mirror can be built over: one store returned for both connection strings,
// and a nil store from an opener.
//
// Open built both members and then called what New calls, which panicked on
// both, so the program panicked instead of Open returning an error, and the
// members Open had built stayed open. Open now returns the refusal, classified
// as an open that is never to be retried, and closes what it built.
func TestOpenRefusesWhatNewPanicsOnAndClosesWhatItBuilt(t *testing.T) {
	var mu sync.Mutex
	var built []iqkvs.Store
	var shared iqkvs.Store
	fresh := register(t, "mirror-test-fresh", func(context.Context, dsn.URL) (iqkvs.Store, error) {
		m := kvtest.NewFake(kvtest.FakeOptions{})
		mu.Lock()
		defer mu.Unlock()
		built = append(built, m)
		return m, nil
	})
	same := register(t, "mirror-test-same", func(context.Context, dsn.URL) (iqkvs.Store, error) {
		mu.Lock()
		defer mu.Unlock()
		if shared == nil {
			shared = kvtest.NewFake(kvtest.FakeOptions{})
			built = append(built, shared)
		}
		return shared, nil
	})
	nothing := register(t, "mirror-test-nothing", func(context.Context, dsn.URL) (iqkvs.Store, error) {
		return nil, nil
	})

	cases := []struct {
		name               string
		primary, secondary string
		built              int
	}{
		{"TheSameStoreForBoth", same + "://a", same + "://b", 1},
		{"NoPrimary", nothing + "://a", fresh + "://b", 1},
		{"NoSecondary", fresh + "://a", nothing + "://b", 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := testutil.CleanupContext(t)
			mu.Lock()
			built, shared = nil, nil
			mu.Unlock()

			store, err := func() (store *mirror.Store, err error) {
				defer func() {
					if r := recover(); r != nil {
						err = errors.New("Open panicked")
					}
				}()
				return mirror.Open(ctx, c.primary, c.secondary)
			}()
			var opErr *iqkvs.OpError
			switch {
			case err == nil:
				_ = store.Close()
				t.Fatal("Open built a mirror over members it cannot use")
			case !errors.Is(err, iqkvs.ErrInvalidArgument):
				t.Errorf("Open returned %v, want an invalid argument", err)
			case !errors.As(err, &opErr) || opErr.Operation != iqkvs.OpOpen || opErr.Retry != iqkvs.RetryNever:
				t.Errorf("Open's refusal is not an open that cannot be retried: %v", err)
			case store != nil:
				t.Error("Open returned a store with its error")
			}

			mu.Lock()
			defer mu.Unlock()
			if len(built) != c.built {
				t.Fatalf("the openers built %d stores, want %d", len(built), c.built)
			}
			for i, m := range built {
				if err := m.Set(ctx, "after-open", []byte("v")); !errors.Is(err, iqkvs.ErrClosed) {
					t.Errorf("member %d, which Open built, is still open: %v", i, err)
				}
			}
		})
	}
}

// TestNewPanicsOnWhatOpenRefuses keeps the constructor that is handed its
// members panicking on members it cannot use, with the message it had.
func TestNewPanicsOnWhatOpenRefuses(t *testing.T) {
	defer func() {
		r := recover()
		msg, _ := r.(string)
		if want := "iqkvs/mirror: New requires a secondary store"; msg != want {
			t.Errorf("New panicked with %v, want %q", r, want)
		}
	}()
	mirror.New(kvtest.NewFake(kvtest.FakeOptions{}), nil)
}

// TestTheDescriptorIsTheIntersectionLessWhatDependsOnTheStateBeingWrittenOver
// computes the answer from the members rather than writing it down beside the
// implementation.
func TestTheDescriptorIsTheIntersectionLessWhatDependsOnTheStateBeingWrittenOver(t *testing.T) {
	primary := kvtest.NewFake(kvtest.FakeOptions{
		Consistency: iqkvs.Linearizable,
		Durability:  iqkvs.Replicated,
		Retention:   iqkvs.NoEviction,
	})
	secondary := kvtest.NewFake(kvtest.FakeOptions{
		Consistency: iqkvs.ProcessLinearizable,
		Durability:  iqkvs.Fsynced,
		Retention:   iqkvs.NoEviction,
	})
	store := mirror.New(primary, secondary)
	defer closeStore(t, store)

	floor := iqkvs.IntersectDescriptors(iqkvs.Inspect(primary), iqkvs.Inspect(secondary))
	got := store.Descriptor()

	if want := floor.Capabilities &^ mirror.Dropped; got.Capabilities != want {
		t.Errorf("the capabilities are\n\t%v\nand the intersection less what is dropped is\n\t%v",
			got.Capabilities, want)
	}

	// The seven the checkpoint pins by name.
	for _, c := range []iqkvs.Capability{
		iqkvs.CapConditional, iqkvs.CapVersion, iqkvs.CapValueCAS,
		iqkvs.CapCounter, iqkvs.CapSwap, iqkvs.CapAtomicBatch, iqkvs.CapTxn,
	} {
		if !floor.Capabilities.Has(c) {
			t.Fatalf("the members do not have %v, so this case cannot show that it is dropped", c)
		}
		if got.Capabilities.Has(c) {
			t.Errorf("the mirror still advertises %v", c)
		}
	}

	// The two writes are not simultaneous and a read served by the secondary
	// may precede the primary's write, so the intersection is not the answer:
	// two stores that are each better than eventual intersect to something
	// better than eventual, and a mirror between them is not that.
	if floor.Consistency != iqkvs.ProcessLinearizable {
		t.Fatalf("the members intersect to %v, so this case cannot show the difference", floor.Consistency)
	}
	if got.Consistency != iqkvs.Eventual {
		t.Errorf("the mirror publishes consistency %v", got.Consistency)
	}

	// With the indivisible batch and the transaction gone, what is left is one
	// key at a time and each member commits its own.
	if got.Atomicity != iqkvs.SingleKey {
		t.Errorf("the mirror publishes atomicity %v", got.Atomicity)
	}

	// Durability under the default policy is the weaker member's, which the
	// intersection already gives, so the assertion is that nothing was
	// invented.
	if got.Durability != iqkvs.Fsynced {
		t.Errorf("the mirror publishes durability %v and the weaker member promises %v",
			got.Durability, iqkvs.Fsynced)
	}

	// Retention is the intersection's, which is the right rule here: a mirror
	// does not take data out of a caller's view on its own account.
	if got.Retention != floor.Retention {
		t.Errorf("the mirror publishes retention %v and the members intersect to %v",
			got.Retention, floor.Retention)
	}
	if got.TTL != floor.TTL {
		t.Errorf("the mirror publishes TTL %+v and the members intersect to %+v", got.TTL, floor.TTL)
	}
	if !reflect.DeepEqual(got.Limits, floor.Limits) {
		t.Errorf("the mirror publishes limits %+v and the members intersect to %+v", got.Limits, floor.Limits)
	}

	notes := strings.Join(got.Notes, "\n")
	for _, want := range []string{"both members", "acknowledged by the both member", "falls back"} {
		if !strings.Contains(notes, want) {
			t.Errorf("the notes do not mention %q:\n%s", want, notes)
		}
	}
}

// TestAcknowledgingThePrimaryPublishesThePrimarysDurability is the half of the
// acknowledgement decision that is visible in the descriptor rather than only
// in behaviour.
func TestAcknowledgingThePrimaryPublishesThePrimarysDurability(t *testing.T) {
	primary := kvtest.NewFake(kvtest.FakeOptions{Durability: iqkvs.Replicated})
	secondary := kvtest.NewFake(kvtest.FakeOptions{Durability: iqkvs.OSBuffered})

	both := mirror.New(primary, secondary)
	defer closeStore(t, both)
	if got := both.Descriptor().Durability; got != iqkvs.OSBuffered {
		t.Errorf("acknowledging both members publishes durability %v, and the weaker member promises %v",
			got, iqkvs.OSBuffered)
	}

	onlyPrimary := mirror.New(primary, secondary, mirror.WithAcknowledgement(mirror.AckPrimary))
	defer closeStore(t, onlyPrimary)
	if got := onlyPrimary.Descriptor().Durability; got != iqkvs.Replicated {
		t.Errorf("acknowledging the primary publishes durability %v, and the primary promises %v",
			got, iqkvs.Replicated)
	}
	notes := strings.Join(onlyPrimary.Descriptor().Notes, "\n")
	if !strings.Contains(notes, "acknowledged by the primary member") {
		t.Errorf("the notes do not say which member is acknowledged:\n%s", notes)
	}
}

func TestTheDescriptorAgreesWithTheMethods(t *testing.T) {
	store := mirror.New(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.NewFake(kvtest.FakeOptions{}))
	defer closeStore(t, store)

	if err := iqkvs.CheckDescriptorConsistency(store); err != nil {
		t.Error(err)
	}
	published := store.Features().Capabilities()
	methods := iqkvs.FeatureSetOf(store).Capabilities()
	if extra := published &^ methods; extra != 0 {
		t.Errorf("the mirror publishes %v, which its own type has no method for", extra)
	}
	for name, present := range map[string]bool{
		"counter":      hasCounter(store),
		"conditional":  hasConditional(store),
		"transactor":   hasTransactor(store),
		"atomicbatch":  hasAtomicBatcher(store),
		"versioned":    hasVersioned(store),
		"swapper":      hasSwapper(store),
		"valuecompare": hasValueCAS(store),
	} {
		if present {
			t.Errorf("the mirror exposes a %s, and its result would depend on the state being written over", name)
		}
	}
}

func hasCounter(s *mirror.Store) bool       { _, ok := s.Features().Counter(); return ok }
func hasConditional(s *mirror.Store) bool   { _, ok := s.Features().ConditionalWriter(); return ok }
func hasTransactor(s *mirror.Store) bool    { _, ok := s.Features().Transactor(); return ok }
func hasAtomicBatcher(s *mirror.Store) bool { _, ok := s.Features().AtomicBatcher(); return ok }
func hasVersioned(s *mirror.Store) bool     { _, ok := s.Features().VersionedReader(); return ok }
func hasSwapper(s *mirror.Store) bool       { _, ok := s.Features().Swapper(); return ok }
func hasValueCAS(s *mirror.Store) bool      { _, ok := s.Features().ValueCompareAndSwapper(); return ok }

// TestTheRefusedMethodsAreStillThereAndStillRefuse holds the other half of the
// method-set rule: a Go method set is fixed, so a dropped capability is a
// method that refuses rather than a method that is absent.
func TestTheRefusedMethodsAreStillThereAndStillRefuse(t *testing.T) {
	store := mirror.New(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.NewFake(kvtest.FakeOptions{}))
	defer closeStore(t, store)
	ctx := testutil.CleanupContext(t)

	refusals := map[string]error{
		"Txn":              store.Txn(ctx, func(iqkvs.Tx) error { return nil }),
		"AtomicSetMany":    store.AtomicSetMany(ctx, nil),
		"AtomicDeleteMany": store.AtomicDeleteMany(ctx, nil),
		"SaveImage":        store.SaveImage(ctx, nil),
		"LoadImage":        store.LoadImage(ctx, nil),
	}
	if _, err := store.Create(ctx, "k", nil, iqkvs.WriteOptions{}); true {
		refusals["Create"] = err
	}
	if _, err := store.Replace(ctx, "k", nil, iqkvs.WriteOptions{}); true {
		refusals["Replace"] = err
	}
	if _, err := store.Increment(ctx, "k", 1, 0); true {
		refusals["Increment"] = err
	}
	if _, _, err := store.Swap(ctx, "k", nil, iqkvs.WriteOptions{}); true {
		refusals["Swap"] = err
	}
	if _, _, err := store.GetVersioned(ctx, "k"); true {
		refusals["GetVersioned"] = err
	}
	if _, err := store.CompareAndSwapValue(ctx, "k", nil, nil, iqkvs.WriteOptions{}); true {
		refusals["CompareAndSwapValue"] = err
	}

	for name, err := range refusals {
		var opErr *iqkvs.OpError
		switch {
		case err == nil:
			t.Errorf("%s did not refuse", name)
		case !errorsAs(err, &opErr):
			t.Errorf("%s refused with %v, which carries no classification", name, err)
		case opErr.Kind != iqkvs.KindUnsupported || opErr.Retry != iqkvs.RetryNever:
			t.Errorf("%s refused as %v/%v", name, opErr.Kind, opErr.Retry)
		}
	}
}

// memoryClock hands the memory engine the suite's clock and nothing else of
// it.
type memoryClock struct{ c *kvtest.Clock }

func (m memoryClock) Now() time.Time { return m.c.Now() }

// unorderedStore is a store with no order and no consistent scan: the memory
// engine at its default, which refuses a range, a reverse walk and a
// consistent scan itself. A mirror borrows its members and leaves them open,
// so the test closes it.
func unorderedStore(tb testing.TB, clock *kvtest.Clock) iqkvs.Store {
	s := memory.NewBalanced(memory.Config{
		Clock:      memoryClock{clock},
		Expiration: memory.ExpirationConfig{ClockResolution: -1},
	})
	tb.Cleanup(func() {
		if err := s.Close(); err != nil {
			tb.Errorf("closing the secondary: %v", err)
		}
	})
	return s
}

// TestConformanceOverAMixedOrderPair asks the suite of a migration from a
// store without an order to one with it: the primary enumerates in bytewise
// order and has a consistent scan, the secondary has neither. The pair
// publishes neither, so the suite requires it to refuse a range and a reverse
// walk, although the primary alone would answer them.
func TestConformanceOverAMixedOrderPair(t *testing.T) {
	clock := kvtest.NewClock()
	kvtest.Conformance(t, func(tb testing.TB) iqkvs.Store {
		return mirror.New(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}), unorderedStore(tb, clock))
	}, kvtest.WithClock(clock))
}

// TestAPairWithoutAnOrderRefusesARange is the pair serving an order its
// descriptor says it does not have. Enumeration is the primary's, and the
// primary here has an order, so a range, a reverse walk and a consistent scan
// used to be answered by it; they are refused now, by the pair, before the
// primary sees them. What the pair does offer is still answered.
func TestAPairWithoutAnOrderRefusesARange(t *testing.T) {
	clock := kvtest.NewClock()
	primary := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}), kvtest.FaultConfig{})
	store := mirror.New(primary, unorderedStore(t, clock))
	defer closeStore(t, store)

	d := store.Descriptor()
	if d.Capabilities.Has(iqkvs.CapOrderedScan) || d.Scan.Ordered ||
		d.Capabilities.Has(iqkvs.CapConsistentScan) {
		t.Fatalf("over an unordered secondary the pair publishes ordered=%v (%v) and consistent=%v",
			d.Capabilities.Has(iqkvs.CapOrderedScan), d.Scan.Ordered, d.Capabilities.Has(iqkvs.CapConsistentScan))
	}
	refusedByThePair(t, primary, store, map[string]iqkvs.ScanOptions{
		"a range":           {Start: "b", End: "d", Limit: 10},
		"a lower bound":     {Start: "b", Limit: 10},
		"an upper bound":    {End: "c", Limit: 10},
		"a reverse walk":    {Direction: iqkvs.Reverse, Limit: 10},
		"a consistent scan": {Consistent: true, Limit: 10},
		"a cursor":          {Cursor: "b", Limit: 10},
	}, nil)
}

// otherOrder is a store with an order that is not bytewise: the reference
// fake publishing [iqkvs.CustomOrder]. No store in this repository has such an
// order, and a driver outside it may.
type otherOrder struct{ *kvtest.Fake }

func (o otherOrder) Descriptor() iqkvs.Descriptor {
	d := o.Fake.Descriptor().Clone()
	d.Ordering = iqkvs.CustomOrder
	return d
}

// TestMembersOrderedDifferentlyRefuseARange is a pair whose two members each
// have an order, and not the same one. The intersection its descriptor is
// built from keeps no ordered scan from such members, and the pair passed a
// range and a reverse walk to the primary all the same, which answered them in
// its own order. The pair refuses both now, and what the two members do share,
// a consistent scan here, is still answered.
func TestMembersOrderedDifferentlyRefuseARange(t *testing.T) {
	clock := kvtest.NewClock()
	primary := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}), kvtest.FaultConfig{})
	store := mirror.New(primary, otherOrder{kvtest.NewFake(kvtest.FakeOptions{Clock: clock})})
	defer closeStore(t, store)

	d := store.Descriptor()
	if d.Ordering != iqkvs.Unordered || d.Capabilities.Has(iqkvs.CapOrderedScan) || d.Scan.Ordered {
		t.Errorf("over members ordered differently the pair publishes ordering %v, the ordered-scan capability %v "+
			"and Scan.Ordered %v, want unordered, false and false",
			d.Ordering, d.Capabilities.Has(iqkvs.CapOrderedScan), d.Scan.Ordered)
	}
	refusedByThePair(t, primary, store, map[string]iqkvs.ScanOptions{
		"a range":        {Start: "b", End: "d", Limit: 10},
		"a lower bound":  {Start: "b", Limit: 10},
		"an upper bound": {End: "c", Limit: 10},
		"a reverse walk": {Direction: iqkvs.Reverse, Limit: 10},
		"a cursor":       {Cursor: "b", Limit: 10},
	}, map[string]iqkvs.ScanOptions{"a consistent scan": {Consistent: true, Limit: 10}})
}

type resumable struct{ *kvtest.Fake }

func (r resumable) Descriptor() iqkvs.Descriptor {
	d := r.Fake.Descriptor().Clone()
	d.Scan.Resumable = true
	return d
}

// Features is this type's own method set, so that a caller reaching the
// enumeration through the feature set reaches the methods below rather than
// the fake's.
func (r resumable) Features() iqkvs.FeatureSet { return iqkvs.FeatureSetOf(r) }

// resume turns a cursor into the lower bound just past it.
func resume(o iqkvs.ScanOptions) iqkvs.ScanOptions {
	if o.Cursor != "" {
		o.Start, o.Cursor = o.Cursor+"\x00", ""
	}
	return o
}

func (r resumable) Scan(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[iqkvs.ScanEntry, error] {
	return r.Fake.Scan(ctx, resume(o))
}

func (r resumable) Keys(ctx context.Context, o iqkvs.ScanOptions) iter.Seq2[string, error] {
	return r.Fake.Keys(ctx, resume(o))
}

func (r resumable) NewIterator(ctx context.Context, o iqkvs.ScanOptions) (iqkvs.Iterator, error) {
	return r.Fake.NewIterator(ctx, resume(o))
}

// TestACursorNeedsBothMembersToResume is the cursor judged by the pair's
// descriptor, as a range is. Over a primary that resumes enumerations and a
// secondary that does not, the pair publishes no resumable enumeration, and a
// cursor used to reach the primary, which resumed from it; it is refused now
// before the primary sees it. Over two members that both resume, the pair
// publishes a resumable enumeration and a cursor goes to the primary, whose
// enumeration the pair's is, and resumes there.
func TestACursorNeedsBothMembersToResume(t *testing.T) {
	clock := kvtest.NewClock()
	cursor := iqkvs.ScanOptions{Cursor: "b", Limit: 10}

	t.Run("OneMemberResumes", func(t *testing.T) {
		primary := kvtest.NewFaulty(resumable{kvtest.NewFake(kvtest.FakeOptions{Clock: clock})}, kvtest.FaultConfig{})
		store := mirror.New(primary, kvtest.NewFake(kvtest.FakeOptions{Clock: clock}))
		defer closeStore(t, store)
		if !iqkvs.Inspect(primary).Scan.Resumable {
			t.Fatal("the primary does not publish a resumable enumeration, so this case cannot show the refusal")
		}
		if store.Descriptor().Scan.Resumable {
			t.Error("over a secondary that cannot resume the pair publishes a resumable enumeration")
		}
		refusedByThePair(t, primary, store, map[string]iqkvs.ScanOptions{"a cursor": cursor}, nil)
	})

	t.Run("BothMembersResume", func(t *testing.T) {
		primary := kvtest.NewFaulty(resumable{kvtest.NewFake(kvtest.FakeOptions{Clock: clock})}, kvtest.FaultConfig{})
		store := mirror.New(primary, resumable{kvtest.NewFake(kvtest.FakeOptions{Clock: clock})})
		defer closeStore(t, store)
		if !store.Descriptor().Scan.Resumable {
			t.Error("over two members that resume the pair publishes no resumable enumeration")
		}
		ctx := testutil.CleanupContext(t)
		for _, k := range []string{"a", "b", "c", "d"} {
			if err := store.Set(ctx, k, []byte(k)); err != nil {
				t.Fatal(err)
			}
		}
		calls, _ := primary.Counts()
		before := calls[iqkvs.OpScan]
		keys, err := iqkvs.CollectKeys(store.Keys(ctx, cursor), 10)
		if err != nil {
			t.Fatalf("resuming through the pair: %v", err)
		}
		if want := []string{"c", "d"}; !slices.Equal(keys, want) {
			t.Errorf("resuming through the pair yielded %d keys other than the %d after the cursor", len(keys), len(want))
		}
		if calls, _ = primary.Counts(); calls[iqkvs.OpScan] == before {
			t.Error("the resumed enumeration did not reach the primary")
		}
	})
}

// refusedByThePair seeds the pair, then requires each of refused to be
// refused as unsupported through all three entry points without reaching the
// primary, and each of answered and a prefix scan to be answered.
func refusedByThePair(t *testing.T, primary *kvtest.Faulty, store *mirror.Store,
	refused, answered map[string]iqkvs.ScanOptions,
) {
	t.Helper()
	ctx := testutil.CleanupContext(t)
	answered = maps.Clone(answered)
	if answered == nil {
		answered = map[string]iqkvs.ScanOptions{}
	}
	answered["a prefix scan"] = iqkvs.ScanOptions{Prefix: "a", Limit: 10}
	for _, k := range []string{"a", "b", "c", "d"} {
		if err := store.Set(ctx, k, []byte(k)); err != nil {
			t.Fatal(err)
		}
	}

	calls, _ := primary.Counts()
	before := calls[iqkvs.OpScan]
	for name, o := range refused {
		for via, err := range enumerations(t, store, o) {
			if !errors.Is(err, iqkvs.ErrUnsupported) {
				t.Errorf("%s through %s returned %v, want it refused as unsupported", name, via, err)
			}
		}
	}
	calls, _ = primary.Counts()
	if n := calls[iqkvs.OpScan] - before; n != 0 {
		t.Errorf("%d refused enumerations reached the primary", n)
	}

	for name, o := range answered {
		for via, err := range enumerations(t, store, o) {
			if err != nil {
				t.Errorf("%s through %s returned %v", name, via, err)
			}
		}
	}
}

// enumerations runs o through each of the three ways into an enumeration and
// returns the first error each of them gave, or nil.
func enumerations(t *testing.T, store *mirror.Store, o iqkvs.ScanOptions) map[string]error {
	t.Helper()
	ctx := testutil.CleanupContext(t)
	out := map[string]error{}

	var err error
	for _, e := range store.Scan(ctx, o) {
		if e != nil {
			err = e
			break
		}
	}
	out["Scan"] = err

	err = nil
	for _, e := range store.Keys(ctx, o) {
		if e != nil {
			err = e
			break
		}
	}
	out["Keys"] = err

	it, err := store.NewIterator(ctx, o)
	if err == nil {
		for it.Next(ctx) {
		}
		err = errors.Join(it.Err(), it.Close())
	}
	out["NewIterator"] = err
	return out
}

// TestAClosedPairSaysItIsClosed holds the order of the mirror's two refusals:
// closed first, then what the pair does not offer. The pair's own refusal
// reaches no member, so a range, a reverse walk, a consistent scan, a cursor
// or malformed options refused by it after Close would say unsupported or
// invalid, which tells a caller to change a request when what has to change
// is when it is made.
func TestAClosedPairSaysItIsClosed(t *testing.T) {
	clock := kvtest.NewClock()
	store := mirror.New(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}), unorderedStore(t, clock))
	if err := store.Close(); err != nil {
		t.Fatalf("closing: %v", err)
	}
	for name, o := range map[string]iqkvs.ScanOptions{
		"a range":           {Start: "b", End: "d", Limit: 10},
		"a reverse walk":    {Direction: iqkvs.Reverse, Limit: 10},
		"a consistent scan": {Consistent: true, Limit: 10},
		"a cursor":          {Cursor: "b", Limit: 10},
		"no limit":          {Limit: 0},
		"a plain scan":      {Limit: 10},
	} {
		for via, err := range enumerations(t, store, o) {
			if !errors.Is(err, iqkvs.ErrClosed) {
				t.Errorf("after Close, %s through %s returned %v, want it closed", name, via, err)
			}
		}
	}
}

// TestAPairSaysItsContextIsNilOrDoneBeforeItRefusesAWalk is the pair's
// refusal answering in the primary's place. A walk the pair refuses reaches no
// member, and the memory engines at their default, asked for one, report a nil
// context and then a cancelled one before they judge it. A pair that judged
// the walk first would answer a caller who passed no context, or who had given
// up, with unsupported, which tells them to change the request, and
// the portable API contract says a nil context is an invalid argument. So the pair
// reports the two ahead of its refusal, in the engines' order, through Scan,
// Keys and NewIterator itself. A closed pair says so first, whatever the
// context, as it does for every operation it offers.
func TestAPairSaysItsContextIsNilOrDoneBeforeItRefusesAWalk(t *testing.T) {
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	var nilCtx context.Context

	clock := kvtest.NewClock()
	store := mirror.New(kvtest.NewFake(kvtest.FakeOptions{Clock: clock}), unorderedStore(t, clock))
	refused := map[string]struct {
		o    iqkvs.ScanOptions
		want error // what a live context gets from an open pair
	}{
		"a range":           {iqkvs.ScanOptions{Start: "b", End: "d", Limit: 10}, iqkvs.ErrUnsupported},
		"a reverse walk":    {iqkvs.ScanOptions{Direction: iqkvs.Reverse, Limit: 10}, iqkvs.ErrUnsupported},
		"a consistent scan": {iqkvs.ScanOptions{Consistent: true, Limit: 10}, iqkvs.ErrUnsupported},
		"a cursor":          {iqkvs.ScanOptions{Cursor: "b", Limit: 10}, iqkvs.ErrUnsupported},
		"no limit":          {iqkvs.ScanOptions{}, iqkvs.ErrInvalidArgument},
		// Malformed as well as unoffered: the options are refused as invalid
		// ahead of the walk.
		"a reverse walk with no limit": {iqkvs.ScanOptions{Direction: iqkvs.Reverse}, iqkvs.ErrInvalidArgument},
	}
	for name, w := range refused {
		// Refused with a live context, or the cases after it would prove
		// nothing about a refusal.
		wantEach(t, "on an open pair with a live context", name, refusalOf(testutil.CleanupContext(t), store, w.o), w.want)
		wantEach(t, "on an open pair with a cancelled context", name, refusalOf(cancelled, store, w.o), context.Canceled)
		wantEach(t, "on an open pair with a nil context", name, refusalOf(nilCtx, store, w.o), iqkvs.ErrInvalidArgument)
	}

	if err := store.Close(); err != nil {
		t.Fatalf("closing: %v", err)
	}
	for name, w := range refused {
		wantEach(t, "after Close with a live context", name, refusalOf(testutil.CleanupContext(t), store, w.o), iqkvs.ErrClosed)
		wantEach(t, "after Close with a cancelled context", name, refusalOf(cancelled, store, w.o), iqkvs.ErrClosed)
		wantEach(t, "after Close with a nil context", name, refusalOf(nilCtx, store, w.o), iqkvs.ErrClosed)
	}
}

// wantEach requires every error in got to wrap want, and none of them to
// wrap [iqkvs.ErrUnsupported] unless want is that.
func wantEach(t *testing.T, where, name string, got map[string]error, want error) {
	t.Helper()
	for via, err := range got {
		if !errors.Is(err, want) || (!errors.Is(want, iqkvs.ErrUnsupported) && errors.Is(err, iqkvs.ErrUnsupported)) {
			t.Errorf("%s, %s through %s returned %v, want %v", where, name, via, err, want)
		}
	}
}

// refusalOf asks store for o under ctx, which may be nil or done, through
// Scan, Keys and NewIterator, and returns the error each gave: the first a
// sequence yielded, and the one NewIterator itself returned, nil where it
// created an iterator, which is closed unread.
func refusalOf(ctx context.Context, store *mirror.Store, o iqkvs.ScanOptions) map[string]error {
	out := map[string]error{"Scan": nil, "Keys": nil, "NewIterator": nil}
	for _, err := range store.Scan(ctx, o) {
		if err != nil {
			out["Scan"] = err
			break
		}
	}
	for _, err := range store.Keys(ctx, o) {
		if err != nil {
			out["Keys"] = err
			break
		}
	}
	it, err := store.NewIterator(ctx, o)
	if err == nil {
		_ = it.Close()
	}
	out["NewIterator"] = err
	return out
}
