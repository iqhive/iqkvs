package kvtest

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
)

// FaultShape names one way a store behind a connection fails, and states what
// the error model licenses a caller to conclude when it does.
//
// A fault is not interesting for its outcome. Every failed write leaves the
// caller without a result, and what separates one failure from another is what
// the caller may safely do next. Two questions decide that: had the request
// reached the backend when it failed, and can a retry ever succeed. Each row
// answers both in the vocabulary of [iqkvs.OpError], so that one row can be
// held to a store at the seam where a wrapper injects a failure and to a driver
// on the wire where a proxy causes one, and the two layers cannot drift apart
// into two different opinions about the same fault.
type FaultShape struct {
	// Name identifies the row. It is stable, because the output of a fault run
	// is read by somebody looking for which shape regressed.
	Name string

	// Sent reports whether the request had reached the backend when the
	// failure happened. It is the axis the whole ambiguity model turns on
	// rather than a detail of the transport.
	Sent bool

	// Ambiguous is the answer [iqkvs.IsAmbiguous] must give for a write that
	// fails this way.
	Ambiguous bool

	// Retryable is the answer [iqkvs.IsRetryable] must give. It is false for
	// every ambiguous row, because a retry that duplicates an effect is worse
	// than the failure it was recovering from, and false as well where no
	// retry can succeed until somebody changes a configuration.
	Retryable bool

	// Kinds are the kinds a driver may report for this shape. More than one
	// appears where the choice belongs to the driver's judgement rather than to
	// the model's rule, and the first is the one this table itself injects.
	Kinds []iqkvs.ErrorKind

	// Retries are the retry classes a driver may report, the first being the
	// one this table injects, on the same footing as Kinds.
	Retries []iqkvs.RetryClass

	// OnTheWire reports that nothing above a connection can cause this shape.
	// [Faulty] can still present its classification, which is what a run over
	// the store surface checks; causing it needs a proxy, a resolver or a
	// backend that refuses.
	OnTheWire bool

	// Licence says why the row classifies as it does, in the error model's
	// terms. It is printed when an assertion fails, because the person reading
	// that failure needs the reasoning and not only the expectation.
	Licence string
}

// FaultShapes returns the classification table.
//
// It is a function rather than a variable because a package-level table is
// package-level state: a test that appended to it, or edited a row before
// running a suite, would change what every later test in the binary was held
// to. Every call builds the rows afresh. A row carries no error of its own:
// [FaultShape.Sentinel] is what mints one, and it mints a new one per call.
//
// The eight rows are the failures that happen between a client and a backend
// rather than inside either. What is deliberately absent is everything
// backend-specific, a moved slot, a changed leader, a compaction, a lost lease:
// those belong to the driver that has such a thing, and their classification is
// decided against its own backend rather than here.
func FaultShapes() []FaultShape {
	return []FaultShape{
		{
			Name:      "reset-before-request",
			Sent:      false,
			Ambiguous: false,
			Retryable: true,
			Kinds:     []iqkvs.ErrorKind{iqkvs.KindNotAvailable},
			Retries:   []iqkvs.RetryClass{iqkvs.RetryBackoff},
			Licence: "The connection failed before the request left the client, so the backend never saw it. " +
				"The write certainly did not happen, and a retry repeats nothing.",
		},
		{
			Name:      "reset-after-request",
			Sent:      true,
			Ambiguous: true,
			Retryable: false,
			Kinds:     []iqkvs.ErrorKind{iqkvs.KindNotAvailable},
			Retries:   []iqkvs.RetryClass{iqkvs.RetryUnsafe},
			Licence: "The request reached the backend and the response did not come back, so whether the write " +
				"was applied cannot be known from here. This row and the one before it differ in nothing a " +
				"caller can see except this, and it is the difference the whole error model exists for.",
		},
		{
			Name:      "delay-past-deadline",
			Sent:      true,
			Ambiguous: true,
			Retryable: false,
			Kinds:     []iqkvs.ErrorKind{iqkvs.KindTimeout},
			Retries:   []iqkvs.RetryClass{iqkvs.RetryUnsafe},
			Licence: "The deadline passed with the request already sent. A backend that is merely slow applies " +
				"the write after the caller has given up, so the caller is in the same position as after a " +
				"connection lost mid-exchange.",
		},
		{
			Name:      "name-resolution",
			Sent:      false,
			Ambiguous: false,
			Retryable: true,
			Kinds:     []iqkvs.ErrorKind{iqkvs.KindNotAvailable},
			Retries:   []iqkvs.RetryClass{iqkvs.RetryBackoff},
			OnTheWire: true,
			Licence: "The name did not resolve, so no connection was attempted and nothing was sent. A resolver " +
				"recovers on its own, which is why a later attempt may succeed where an immediate one would " +
				"only ask the same question again.",
		},
		{
			Name:      "transport-security",
			Sent:      false,
			Ambiguous: false,
			Retryable: false,
			Kinds:     []iqkvs.ErrorKind{iqkvs.KindNotAvailable, iqkvs.KindUnknown},
			Retries:   []iqkvs.RetryClass{iqkvs.RetryNever},
			OnTheWire: true,
			Licence: "The handshake failed, so the connection never carried a request. Retrying with the same " +
				"certificates and the same configuration fails identically, which is why the class is never " +
				"rather than backoff, and a driver that reports this as ordinary unavailability sends its " +
				"caller into a retry loop that cannot end. The kind is a judgement: a driver that recognises " +
				"the handshake error names an unreachable backend, one that does not says unknown, and both " +
				"are honest where a guess would not be.",
		},
		{
			Name:      "authentication",
			Sent:      false,
			Ambiguous: false,
			Retryable: false,
			Kinds:     []iqkvs.ErrorKind{iqkvs.KindInvalid, iqkvs.KindNotAvailable},
			Retries:   []iqkvs.RetryClass{iqkvs.RetryNever},
			OnTheWire: true,
			Licence: "The backend refused the credentials, so the operation never ran. The same credentials " +
				"will be refused again, and the error must name neither the password nor the token that was " +
				"refused, because an error travels into logs and traces that the credential must not reach.",
		},
		{
			Name:      "pool-exhaustion",
			Sent:      false,
			Ambiguous: false,
			Retryable: true,
			Kinds:     []iqkvs.ErrorKind{iqkvs.KindCapacity, iqkvs.KindNotAvailable, iqkvs.KindTimeout},
			Retries:   []iqkvs.RetryClass{iqkvs.RetryBackoff},
			OnTheWire: true,
			Licence: "No connection was free, so the request was never written to one. The backend is healthy " +
				"and the client is the constraint, so waiting is what helps. A client that reports this as a " +
				"deadline rather than as capacity is still honest about the part that matters, which is that " +
				"nothing was sent.",
		},
		{
			Name:      "backend-restart",
			Sent:      true,
			Ambiguous: true,
			Retryable: false,
			Kinds:     []iqkvs.ErrorKind{iqkvs.KindNotAvailable},
			Retries:   []iqkvs.RetryClass{iqkvs.RetryUnsafe},
			OnTheWire: true,
			Licence: "The backend went away with a request in flight, which may have been applied and " +
				"acknowledged to nobody. Calls issued after it went away are the reset-before-request row " +
				"instead, so a suite that only measures the second kind never reaches this one.",
		},
	}
}

// Kind returns the kind this table injects for the shape, which is the first
// of the kinds it licenses.
func (s FaultShape) Kind() iqkvs.ErrorKind {
	if len(s.Kinds) == 0 {
		return iqkvs.KindUnknown
	}
	return s.Kinds[0]
}

// RetryClass returns the retry class this table injects for the shape, which is
// the first of the classes it licenses.
func (s FaultShape) RetryClass() iqkvs.RetryClass {
	if len(s.Retries) == 0 {
		return iqkvs.RetryNever
	}
	return s.Retries[0]
}

// PermitsKind reports whether a driver reporting k for this shape is honest.
func (s FaultShape) PermitsKind(k iqkvs.ErrorKind) bool {
	return slices.Contains(s.Kinds, k)
}

// PermitsRetry reports whether a driver reporting r for this shape is honest.
func (s FaultShape) PermitsRetry(r iqkvs.RetryClass) bool {
	return slices.Contains(s.Retries, r)
}

// InjectedError is the error a fault row puts in.
//
// It is a distinct type with the row's name in it so that a test can prove
// [errors.As] reached the error this row injected rather than one that happens
// to look like it. A shared sentinel value would let a wrapper that substituted
// its own error pass a check it should fail.
type InjectedError struct {
	// Shape names the row that created this error.
	Shape string
}

// Error renders the injected failure. It names the shape and nothing else,
// because an injected error travels through the same logs as a real one.
func (e *InjectedError) Error() string { return "kvtest: injected fault: " + e.Shape }

// Sentinel returns a fresh error for this row to inject.
//
// Each call returns a new value, so a test holds the identity of the one it
// injected and can insist on getting that one back.
func (s FaultShape) Sentinel() *InjectedError { return &InjectedError{Shape: s.Name} }

// Classify builds the error a driver would return for this shape, wrapping
// cause so that [errors.As] still reaches whatever the backend reported.
func (s FaultShape) Classify(op iqkvs.Operation, driver string, cause error) *iqkvs.OpError {
	return &iqkvs.OpError{
		Operation: op,
		Driver:    driver,
		Kind:      s.Kind(),
		Retry:     s.RetryClass(),
		Ambiguous: s.Ambiguous,
		Err:       cause,
	}
}

// AssertFaultClassification fails when err is not classified as the shape
// licenses.
//
// It is the single assertion both fault layers make. The layer that injects a
// failure at the store surface and the layer that causes one on a wire call
// this with the same row, so that "the classification the table gives it" is a
// function two suites share rather than a sentence each restates.
func AssertFaultClassification(tb testing.TB, s FaultShape, err error) {
	tb.Helper()

	if err == nil {
		tb.Errorf("%s: the operation reported success; the licence for this shape is: %s", s.Name, s.Licence)
		return
	}

	var op *iqkvs.OpError
	if !errors.As(err, &op) {
		tb.Errorf("%s: the failure did not arrive as an *iqkvs.OpError: %v", s.Name, err)
		return
	}
	if op.Operation == iqkvs.OpUnknown {
		tb.Errorf("%s: the failure names no operation, so a caller cannot tell what failed", s.Name)
	}
	if op.Driver == "" {
		tb.Errorf("%s: the failure names no driver, so a report of it cannot say where it came from", s.Name)
	}
	if !s.PermitsKind(op.Kind) {
		tb.Errorf("%s: kind is %v, which this shape does not license (%v). %s", s.Name, op.Kind, s.Kinds, s.Licence)
	}
	if !s.PermitsRetry(op.Retry) {
		tb.Errorf("%s: retry class is %v, which this shape does not license (%v). %s", s.Name, op.Retry, s.Retries, s.Licence)
	}
	if got := iqkvs.IsAmbiguous(err); got != s.Ambiguous {
		tb.Errorf("%s: IsAmbiguous is %v and this shape is ambiguous=%v. %s", s.Name, got, s.Ambiguous, s.Licence)
	}
	if got := iqkvs.IsRetryable(err); got != s.Retryable {
		tb.Errorf("%s: IsRetryable is %v and this shape is retryable=%v. %s", s.Name, got, s.Retryable, s.Licence)
	}
}

// AssertInjected fails unless err carries the sentinel that was injected.
//
// Identity rather than equality is the point: a wrapper that recognised the
// failure and replaced it with an error of its own would satisfy a check on the
// message and fail this one, and replacing it is how a caller loses the ability
// to reach the backend's own error with [errors.As].
func AssertInjected(tb testing.TB, err error, want *InjectedError) {
	tb.Helper()

	var got *InjectedError
	if !errors.As(err, &got) {
		tb.Errorf("errors.As did not reach the injected error in: %v", err)
		return
	}
	if got != want {
		tb.Errorf("errors.As reached the %q fault and the one injected was %q", got.Shape, want.Shape)
	}
}

// AssertNoSecret fails when the rendering of err contains any of the given
// strings.
//
// Errors travel into logs, traces and bug reports, so what may appear in one is
// a security property rather than a matter of taste. The same check serves
// credentials, keys and values: none of the three is the caller's to find in a
// log written by somebody else's incident.
func AssertNoSecret(tb testing.TB, err error, secrets ...string) {
	tb.Helper()

	if err == nil {
		return
	}
	rendered := err.Error()
	for _, secret := range secrets {
		if secret == "" {
			continue
		}
		if strings.Contains(rendered, secret) {
			tb.Errorf("the error rendering discloses a string it must not carry (%d bytes of it)", len(secret))
		}
	}
}

// Faults runs the classification table over a store, injecting each row at the
// seam and holding the result to what the row licenses.
//
// What this proves is the half of the fault model that needs no network: that
// the wrapper presents an injected failure as a classified one, that the
// predicates a caller branches on answer as the table says, that the error a
// row injected is still reachable underneath, that nothing retried the
// operation, and that a miss is never any of this. The shapes marked
// [FaultShape.OnTheWire] cannot be caused here, only presented, and the suite
// that causes them lives beside the containers.
func Faults(t *testing.T, factory Factory) {
	t.Helper()

	for _, shape := range FaultShapes() {
		t.Run(shape.Name, func(t *testing.T) { runFaultShape(t, factory, shape) })
	}
	t.Run("miss-is-not-a-failure", func(t *testing.T) { faultMissIsNotAFailure(t, factory) })
}

// runFaultShape drives one row through [Faulty] over the store a factory built.
func runFaultShape(t *testing.T, factory Factory, shape FaultShape) {
	t.Helper()

	sentinel := shape.Sentinel()
	// Recorded rather than asserted inside the callback, because the callback
	// runs on the operation's own goroutine and a failure reported from there
	// reads as though the assertion were the thing that failed.
	var sawAmbiguous, injections int

	cfg := FaultConfig{
		Seed: 1,
		Classify: func(op iqkvs.Operation, ambiguous bool) error {
			injections++
			if ambiguous {
				sawAmbiguous++
			}
			return shape.Classify(op, "kvtest/faults", sentinel)
		},
	}
	switch {
	case shape.Ambiguous:
		// The write is applied and then reported as failed, which is the only
		// arrangement in which the caller's uncertainty is real.
		cfg.AmbiguousWriteRate = 1
	default:
		cfg.ErrorRate = map[iqkvs.Operation]float64{iqkvs.OpSet: 1}
	}

	f := NewFaulty(factory(t), cfg)
	t.Cleanup(func() { _ = f.Close() })

	ctx := testutil.CleanupContext(t)
	key := UniquePrefix(t) + "subject"
	value := []byte("value-" + shape.Name)

	err := f.Set(ctx, key, value)
	AssertFaultClassification(t, shape, err)
	AssertInjected(t, err, sentinel)
	AssertNoSecret(t, err, key, string(value))

	if injections != 1 {
		t.Errorf("the wrapper injected %d failures for one call", injections)
	}
	if shape.Ambiguous && sawAmbiguous != 1 {
		t.Error("the wrapper failed the write before it was applied, so the ambiguity was not the real one")
	}
	if !shape.Ambiguous && sawAmbiguous != 0 {
		t.Error("the wrapper applied the write before failing it, so this row was driven as an ambiguous one")
	}

	// Whether the write landed is what the ambiguity is about: an ambiguous row
	// must be one where it did, and a row that failed before the request was
	// sent must be one where it did not. Reading it back is the only way to
	// tell the two apart, and telling them apart is the point of the table.
	_, found, readErr := f.Get(ctx, key)
	if readErr != nil {
		t.Fatalf("reading the subject back failed: %v", readErr)
	}
	if found != shape.Ambiguous {
		t.Errorf("the write %s and this shape is ambiguous=%v. %s",
			foundWord(found), shape.Ambiguous, shape.Licence)
	}

	// Counted at the wrapper's own surface rather than at the store beneath
	// it, which is the only count available and the one that answers the
	// question: five of these rows fail before the inner store is consulted at
	// all, so a count taken there would be zero for them and would say nothing
	// about a retry.
	calls, failed := f.Counts()
	if calls[iqkvs.OpSet] != 1 {
		t.Errorf("the wrapper was entered %d times for one write, so something retried it", calls[iqkvs.OpSet])
	}
	if failed[iqkvs.OpSet] != 1 {
		t.Errorf("the wrapper counted %d failed writes for one failed call", failed[iqkvs.OpSet])
	}
}

// foundWord renders the fate of the subject key for a failure message.
func foundWord(found bool) string {
	if found {
		return "landed"
	}
	return "did not land"
}

// faultMissIsNotAFailure holds the rule that separates an absent key from a
// broken store.
//
// A store that reported a miss as an error would make every caller treat one as
// the other, and the classification table above would then be a table about
// ordinary lookups. The rule holds whether or not faults are configured, so it
// is checked with a store whose writes always fail.
func faultMissIsNotAFailure(t *testing.T, factory Factory) {
	t.Helper()

	f := NewFaulty(factory(t), FaultConfig{
		Seed:      1,
		ErrorRate: map[iqkvs.Operation]float64{iqkvs.OpSet: 1},
	})
	t.Cleanup(func() { _ = f.Close() })

	value, found, err := f.Get(testutil.CleanupContext(t), UniquePrefix(t)+"absent")
	if err != nil {
		// Named before the run is ended, because the two shapes a miss is most
		// likely to be mistaken for are worth telling apart in the report: a
		// store that classified it is a store whose callers will retry it, and
		// one that reported ErrNotFound from Get has confused this method with
		// the helper that does return it.
		if errors.As(err, new(*iqkvs.OpError)) {
			t.Error("a miss arrived as an *iqkvs.OpError, so a caller would branch on its kind and its retry class")
		}
		if errors.Is(err, iqkvs.ErrNotFound) {
			t.Error("a miss arrived as ErrNotFound from Get, which is the GetErr helper's shape and not this one")
		}
		t.Fatalf("a miss arrived as an error: %v", err)
	}
	if found {
		t.Fatal("a key that was never written was reported as present")
	}
	if value != nil {
		t.Errorf("a miss returned %d bytes of value", len(value))
	}
}
