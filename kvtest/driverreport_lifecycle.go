package kvtest

import (
	"context"
	"errors"
	"math"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/emulate"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/namespace"
)

// item2Cancellation drives every blocking operation with a context that was
// cancelled before the call.
func item2Cancellation(t *testing.T, s Subject) {
	st := s.Factory(t)
	defer closeStore(t, st)

	for _, op := range blockingOperations(st) {
		t.Run(op.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(testutil.CleanupContext(t))
			cancel()

			err := op.call(ctx)
			if op.stream {
				// A stream honours cancellation by ending and by doing
				// nothing, which is what a caller sees. Requiring an error as
				// well would fail a correct implementation that simply stops.
				if err != nil && !errors.Is(err, context.Canceled) {
					t.Errorf("the cancelled enumeration failed with %v, which does not wrap context.Canceled", err)
				}
				if op.yielded() != 0 {
					t.Errorf("the enumeration yielded %d entries although its context was cancelled before it started", op.yielded())
				}
				return
			}
			if err == nil {
				t.Fatal("the operation succeeded with a context that was cancelled before the call")
			}
			if !errors.Is(err, context.Canceled) {
				t.Errorf("the operation failed with %v, which does not wrap context.Canceled", err)
			}
		})
	}
}

// item2Deadline drives every blocking operation with a deadline that has
// already passed.
func item2Deadline(t *testing.T, s Subject) {
	st := s.Factory(t)
	defer closeStore(t, st)

	for _, op := range blockingOperations(st) {
		t.Run(op.name, func(t *testing.T) {
			ctx, cancel := context.WithDeadline(testutil.CleanupContext(t), time.Now().Add(-time.Second))
			defer cancel()

			err := op.call(ctx)
			if op.stream {
				if err != nil && !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("the enumeration failed with %v, which does not wrap context.DeadlineExceeded", err)
				}
				if op.yielded() != 0 {
					t.Errorf("the enumeration yielded %d entries although its deadline had passed", op.yielded())
				}
				return
			}
			if err == nil {
				t.Fatal("the operation succeeded with a deadline that had already passed")
			}
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("the operation failed with %v, which does not wrap context.DeadlineExceeded", err)
			}
		})
	}
}

// item2SendsNothing checks the half of item 2 that is about the backend rather
// than about the caller: a call cancelled before it starts must not have been
// sent.
func item2SendsNothing(t *testing.T, s Subject) {
	st := s.Factory(t)
	defer closeStore(t, st)

	live := testutil.CleanupContext(t)
	if err := st.Set(live, "driver-report/kept", []byte("kept")); err != nil {
		t.Fatalf("preparing the store: %v", err)
	}

	ctx, cancel := context.WithCancel(live)
	cancel()

	// The write must not happen, and neither must the delete. Observing both
	// matters: a driver that checks the context on the way in for writes and
	// not for deletes loses data rather than failing to store it.
	_ = st.Set(ctx, "driver-report/never-written", []byte("v"))
	_ = st.Delete(ctx, "driver-report/kept")

	switch _, found, err := st.Get(live, "driver-report/never-written"); {
	case err != nil:
		t.Fatalf("reading back: %v", err)
	default:
		if found {
			t.Error("a write whose context was cancelled before the call was performed anyway")
		}
	}
	switch _, found, err := st.Get(live, "driver-report/kept"); {
	case err != nil:
		t.Fatalf("reading back: %v", err)
	default:
		if !found {
			t.Error("a delete whose context was cancelled before the call was performed anyway")
		}
	}
}

// item3CloseTwice checks that the second Close is not a failure.
func item3CloseTwice(t *testing.T, s Subject) {
	st := s.Factory(t)
	if err := iqkvs.Close(st); err != nil {
		t.Fatalf("the first Close failed: %v", err)
	}
	// Idempotent means the second call is not an error. A caller with a
	// deferred Close and an explicit one is the ordinary case, not a defect.
	if err := iqkvs.Close(st); err != nil {
		t.Errorf("the second Close returned %v, so Close is not idempotent", err)
	}
}

// item3CloseConcurrently closes one store from several goroutines.
func item3CloseConcurrently(t *testing.T, s Subject) {
	st := s.Factory(t)

	const closers = 8
	var wg sync.WaitGroup
	errs := make([]error, closers)
	start := make(chan struct{})
	for i := range closers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errs[i] = iqkvs.Close(st)
		}()
	}
	close(start)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Errorf("concurrent Close number %d returned %v", i, err)
		}
	}
}

// item3CloseInFlight closes a store while operations are running and counts
// what is left behind.
func item3CloseInFlight(t *testing.T, s Subject) {
	// The runtime opens the descriptors its poller uses the first time the
	// process arms a timer, and keeps them. The sleeps below arm one, so in a
	// process that has armed none yet, as a test binary run with no timeout
	// has not, they would be counted as the store's. One is armed here first.
	time.Sleep(time.Millisecond)
	before := resourceCounts(s.OpenConnections)

	st := s.Factory(t)

	const workers = 4
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx := context.Background()
			for {
				select {
				case <-stop:
					return
				default:
				}
				// Every outcome here is acceptable except a panic or a hang:
				// an operation racing Close either happens or is refused.
				_ = st.Set(ctx, "driver-report/in-flight", []byte("v"))
				_, _, _ = st.Get(ctx, "driver-report/in-flight")
			}
		}()
	}

	time.Sleep(5 * time.Millisecond)
	if err := iqkvs.Close(st); err != nil {
		t.Errorf("Close with operations in flight returned %v", err)
	}
	close(stop)
	wg.Wait()

	// A goroutine on its way out is not a leak, so the counts are given a
	// moment to settle before they are believed.
	after := before
	settled := waitFor(2*time.Second, func() bool {
		after = resourceCounts(s.OpenConnections)
		return describeLeak(before, after) == ""
	})
	if !settled {
		t.Errorf("after Close %s", describeLeak(before, after))
	}
}

// item3Borrowed checks that a client the caller lent the store is still the
// caller's after Close.
func item3Borrowed(t *testing.T, s Subject) {
	store, usable := s.Borrowed(t)
	if store == nil || usable == nil {
		t.Fatal("the borrowed-client hook returned nothing to check")
	}
	if !usable() {
		t.Fatal("the lent client was already unusable before Close")
	}
	if err := iqkvs.Close(store); err != nil {
		t.Errorf("closing a store over a borrowed client returned %v", err)
	}
	// This is the mechanisable half of the ownership rule: New borrows, so
	// Close must leave the caller's client exactly as it found it.
	if !usable() {
		t.Error("Close closed a client the store had only borrowed, which leaves the caller holding a dead handle")
	}
}

// resources is what a leak check counts on either side of a Close.
//
// the driver report's third item names four things to count and this counts three of
// them. Connections are counted only when the driver hands over a count,
// because nothing portable can see a driver's pool, and pending timers are not
// counted at all: the runtime publishes no live timer count, so a leaked timer
// that holds neither a goroutine nor a descriptor is invisible here. Both gaps
// are printed beside the item rather than left for a reader to discover.
type resources struct {
	goroutines  int
	descriptors int
	// connections is what the driver's own counter said, and stays zero on
	// both readings when the driver supplied none.
	connections int
}

// resourceCounts reads the counts the platform and the driver will give.
//
// File descriptors are counted where the platform exposes them and reported as
// zero where it does not, because a count that is silently wrong is worse than
// one that is visibly absent.
func resourceCounts(connections func() int) resources {
	r := resources{goroutines: runtime.NumGoroutine(), descriptors: openDescriptors()}
	if connections != nil {
		r.connections = connections()
	}
	return r
}

// describeLeak names the resource that did not come back, or nothing when
// every count returned to where it started.
//
// It names one resource rather than printing three numbers because a reader of
// the failure has to know which of them to go and look for, and a line holding
// all three sends them to read the check instead.
func describeLeak(before, after resources) string {
	switch {
	case after.goroutines > before.goroutines:
		return "the process holds " + strconv.Itoa(after.goroutines) + " goroutines against " +
			strconv.Itoa(before.goroutines) + " before the store was opened"
	case after.descriptors > before.descriptors:
		return "the process holds " + strconv.Itoa(after.descriptors) + " file descriptors against " +
			strconv.Itoa(before.descriptors) + " before the store was opened"
	case after.connections > before.connections:
		return "the driver counts " + strconv.Itoa(after.connections) + " open connections against " +
			strconv.Itoa(before.connections) + " before the store was opened"
	default:
		return ""
	}
}

// item4Nestings runs the conformance suite under each of the four wrappers
// the driver report names.
//
// They are one call rather than four tests in every driver because the item is
// one item: a driver that passes three of them and forgets the fourth has not
// done item 4, and the forgetting is invisible when each nesting is a separate
// test somebody adds by hand.
func item4Nestings(t *testing.T, s Subject) { Nestings(t, s) }

// Nestings runs the conformance suite under the four wrappers the driver report's
// fourth item names, from one call.
//
// It is exported because a driver's container table needs the same four, and
// every one of them was hand-rolling three and forgetting the typed one. The
// item is one item: a driver that passes three nestings and forgets the fourth
// has not done item 4, and the forgetting is invisible when each nesting is a
// test somebody adds by hand against a server. The in-process report reaches it
// through the item; a table that talks to a container reaches it through here.
//
// The subject's Factory is called once per case, as the suite requires, so a
// factory that opens against a real server opens one per case.
func Nestings(t *testing.T, s Subject) {
	t.Run("Prefix", func(t *testing.T) {
		Conformance(t, func(tb testing.TB) iqkvs.Store {
			return namespace.Prefix(s.Factory(tb), "driver-report")
		}, s.Conformance...)
	})

	t.Run("Typed", func(t *testing.T) {
		Conformance(t, func(tb testing.TB) iqkvs.Store {
			return newTypedBytes(s.Factory(tb))
		}, s.Conformance...)
	})

	t.Run("TypedTransforming", func(t *testing.T) {
		// The same nesting over a codec that changes the bytes, which is the
		// only path where the typed wrapper drops anything: counters, value
		// comparison, borrowed reads and images all go, because the backend can
		// no longer act on what it holds. Through the identity codec above the
		// drop set is empty, so a driver passing that nesting had none of
		// the codec contract's rules decided against it.
		Conformance(t, func(tb testing.TB) iqkvs.Store {
			return TypedTransforming(s.Factory(tb))
		}, s.Conformance...)
	})

	t.Run("Emulate", func(t *testing.T) {
		Conformance(t, func(tb testing.TB) iqkvs.Store {
			return emulate.Wrap(s.Factory(tb))
		}, s.Conformance...)
	})

	t.Run("Faulty", func(t *testing.T) {
		// No faults are injected. The question this nesting asks is whether
		// the store still keeps the contract through a wrapper that can fail
		// it, not whether the suite survives failures, which is the fault
		// table's question.
		Conformance(t, func(tb testing.TB) iqkvs.Store {
			return NewFaulty(s.Factory(tb), FaultConfig{Seed: 1})
		}, s.Conformance...)
	})
}

// item5ErrorText checks that no error a store produces carries the key or the
// value that provoked it.
//
// the error-classification contract makes this a rule and no suite checked it. It is generalised from
// the one driver that tested it for itself, because a rule tested in one driver
// is a rule the next driver breaks.
func item5ErrorText(t *testing.T, s Subject) {
	const key = "driver-report-key-that-must-not-be-logged"
	value := []byte("driver-report-value-that-must-not-be-logged")

	st := s.Factory(t)
	ctx := testutil.CleanupContext(t)
	desc := iqkvs.Inspect(st)

	var errs []error
	collect := func(err error) {
		if err != nil {
			errs = append(errs, err)
		}
	}

	// Each of these provokes a refusal without needing the store to be broken.
	//
	// The oversized value is skipped where the published limit is larger than
	// this test is willing to allocate. A limit is a number a driver may set
	// anywhere: driver/file publishes one of four gibibytes, being what its
	// envelope's length field can address, so materialising one byte more than
	// it would allocate and fill four gibibytes to provoke a refusal that the
	// oversized key and the other two probes below provoke for nothing. The
	// rule under test is that an error does not quote what provoked it, and it
	// is the same rule whichever refusal reaches it.
	if limit := desc.Limits.MaxValueBytes; limit > 0 && limit < errorTextValueCeiling {
		collect(st.Set(ctx, key, oversized(value, limit+1)))
	}
	if limit := desc.Limits.MaxKeyBytes; limit > 0 {
		collect(st.Set(ctx, strings.Repeat("k", limit+1), value))
	}
	if c, ok := iqkvs.FeaturesOf(st).Counter(); ok {
		// A counter over a value that is not a number is a refusal every
		// driver produces, and the value is exactly what it must not quote.
		collect(st.Set(ctx, key, value))
		_, err := c.Increment(ctx, key, 1, 0)
		collect(err)
	}

	// A closed store refuses everything, and the refusal is the one error every
	// driver produces.
	closeStore(t, st)
	collect(st.Set(ctx, key, value))
	_, _, err := st.Get(ctx, key)
	collect(err)

	if len(errs) == 0 {
		t.Fatal("nothing this check did produced an error, not even a write to a closed store, so there is no message to inspect")
	}
	for _, err := range errs {
		text := err.Error()
		// The message is quoted with the key and the value replaced where they
		// stand, the way [withoutSecrets] lets a failure quote an error that
		// carries a credential. Each of these fires exactly when the message
		// holds the caller's data, the error-classification contract puts a key and a value in the
		// same class as a credential, and a test log is read by more people
		// than a production log. Where in the message it appeared is what a
		// reader needs, and the marker stands in that place.
		masked := strings.ReplaceAll(text, key, "<the key>")
		masked = strings.ReplaceAll(masked, string(value), "<the value>")
		if strings.Contains(text, key) {
			t.Errorf("an error message contains the key, where this reads <the key>: %q", masked)
		}
		if strings.Contains(text, string(value)) {
			t.Errorf("an error message contains the value, where this reads <the value>: %q", masked)
		}
	}
}

// oversized returns a value larger than a limit, built from a recognisable
// pattern so that a leak of it into a message is unmistakable.
// errorTextValueCeiling is the largest published value limit this check will
// allocate one byte past.
//
// It is a bound on what a test may spend rather than a property of any store,
// and it is generous: a driver whose limit is under it has the oversized-value
// refusal exercised, and one whose limit is above it is held to the same rule
// by the oversized key, by a counter over a value that is not a number, and by
// a closed store, each of which provokes a refusal at no cost.
const errorTextValueCeiling = 1 << 20

func oversized(seed []byte, size int) []byte {
	out := make([]byte, 0, size)
	for len(out) < size {
		out = append(out, seed...)
	}
	return out[:size]
}

// item5MissIsNotAnError checks the rule that a miss is not a failure.
func item5MissIsNotAnError(t *testing.T, s Subject) {
	st := s.Factory(t)
	defer closeStore(t, st)

	value, found, err := st.Get(testutil.CleanupContext(t), "driver-report/absent")
	if err != nil {
		t.Fatalf("reading an absent key failed with %v; a miss is not an error", err)
	}
	if errors.As(err, new(*iqkvs.OpError)) {
		t.Error("a miss arrived as an *OpError")
	}
	if found || value != nil {
		t.Errorf("an absent key was reported as present with %q", value)
	}

	if e, ok := iqkvs.FeaturesOf(st).Exister(); ok {
		present, err := e.Exists(testutil.CleanupContext(t), "driver-report/absent")
		if err != nil {
			t.Errorf("Exists on an absent key failed with %v; a miss is not an error", err)
		}
		if present {
			t.Error("Exists reported an absent key as present")
		}
	}
}

// item5CounterEncoding checks the clause of item 5 that is about what is
// stored rather than about what is returned.
//
// A counter is the one value whose representation a caller can depend on
// across backends, and only if the descriptor's declared encoding is the truth.
// A store that declares the portable decimal encoding and holds something else
// breaks every caller that reads a counter with an ordinary Get, and nothing
// else in the suite would notice.
func item5CounterEncoding(t *testing.T, s Subject) {
	st := s.Factory(t)
	defer closeStore(t, st)
	ctx := testutil.CleanupContext(t)
	d := iqkvs.Inspect(st)

	counter, ok := iqkvs.FeaturesOf(st).Counter()
	if !ok {
		t.Fatal("the descriptor advertises counters and the store implements none")
	}

	const key = "driver-report/counter"
	switch got, err := counter.Increment(ctx, key, 7, 0); {
	case err != nil:
		t.Fatalf("incrementing an absent counter: %v", err)
	default:
		if got != 7 {
			t.Errorf("incrementing an absent counter by seven gave %d", got)
		}
	}

	if d.CounterEncoding == iqkvs.DecimalASCII {
		value, found, err := st.Get(ctx, key)
		if err != nil || !found {
			t.Fatalf("reading the counter back gave %q, %v, %v", value, found, err)
		}
		if want := FormatCounter(7); string(value) != string(want) {
			t.Errorf("the counter is stored as %q and the descriptor declares the portable decimal encoding, which is %q",
				value, want)
		}
	}

	// A counter over something that is not a number is refused by name, so
	// that a caller can tell it from an outage.
	const text = "driver-report/not-a-number"
	if err := st.Set(ctx, text, []byte("this is not a number")); err != nil {
		t.Fatalf("writing a value that is not a number: %v", err)
	}
	if _, err := counter.Increment(ctx, text, 1, 0); !errors.Is(err, iqkvs.ErrNotAnInteger) {
		t.Errorf("incrementing a value that is not a number gave %v rather than ErrNotAnInteger", err)
	}

	if d.CounterEncoding != iqkvs.DecimalASCII {
		return
	}
	// Overflow leaves the value alone, which is the property a caller relies
	// on when it retries.
	const edge = "driver-report/counter-at-the-edge"
	if err := st.Set(ctx, edge, FormatCounter(math.MaxInt64)); err != nil {
		t.Fatalf("writing a counter at the edge of the range: %v", err)
	}
	if _, err := counter.Increment(ctx, edge, 1, 0); !errors.Is(err, iqkvs.ErrOverflow) {
		t.Errorf("incrementing past the end of the range gave %v rather than ErrOverflow", err)
	}
	switch value, _, err := st.Get(ctx, edge); {
	case err != nil:
		t.Fatalf("reading the counter back: %v", err)
	default:
		if string(value) != string(FormatCounter(math.MaxInt64)) {
			t.Errorf("an overflow changed the stored value to %q", value)
		}
	}
}
