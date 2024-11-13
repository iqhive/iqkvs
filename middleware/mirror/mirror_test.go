package mirror_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"

	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
	"github.com/iqhive/iqkvs/memory"
	"github.com/iqhive/iqkvs/middleware/mirror"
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
