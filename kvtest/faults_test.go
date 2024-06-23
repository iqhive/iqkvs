package kvtest_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/testutil"
	"github.com/iqhive/iqkvs/kvtest"
)

// The table itself, run at the seam over the fake. This is the half of the
// fault model that needs no network, and it is the half that decides what the
// wire layer is allowed to conclude.
func TestFaultsOverTheFake(t *testing.T) {
	kvtest.Faults(t, func(tb testing.TB) iqkvs.Store {
		return kvtest.NewFake(kvtest.FakeOptions{})
	})
}

func TestFaultShapesAreCoherent(t *testing.T) {
	shapes := kvtest.FaultShapes()
	if len(shapes) == 0 {
		t.Fatal("the table is empty")
	}

	seen := map[string]bool{}
	for _, s := range shapes {
		if seen[s.Name] {
			t.Errorf("two rows are named %q, so a failure cannot be traced to one of them", s.Name)
		}
		seen[s.Name] = true

		if len(s.Kinds) == 0 || len(s.Retries) == 0 {
			t.Errorf("%s: a row that licenses no kind or no retry class cannot be checked against", s.Name)
		}
		if s.Licence == "" {
			t.Errorf("%s: the row states no reason, so a failure against it cannot be argued with", s.Name)
		}
		// The model's one hard rule: a write that may have been applied is
		// never retried automatically, whatever else the row says.
		if s.Ambiguous && s.Retryable {
			t.Errorf("%s: an ambiguous failure is licensed as retryable", s.Name)
		}
		if s.Ambiguous && !s.Sent {
			t.Errorf("%s: a request that was never sent cannot have been applied", s.Name)
		}
		if !s.PermitsKind(s.Kind()) || !s.PermitsRetry(s.RetryClass()) {
			t.Errorf("%s: the row injects a classification it does not license", s.Name)
		}
	}

	// The two resets are the whole of the ambiguity model, so their presence is
	// not left to the reader of the table to check.
	for _, want := range []string{"reset-before-request", "reset-after-request"} {
		if !seen[want] {
			t.Errorf("the table has no %q row", want)
		}
	}
}

// The distinction the two resets draw, stated as a test rather than left in the
// prose: the same operation, the same wrapper, and opposite answers to the only
// question a caller can act on.
func TestFaultShapesSeparateTheTwoResets(t *testing.T) {
	var before, after kvtest.FaultShape
	for _, s := range kvtest.FaultShapes() {
		switch s.Name {
		case "reset-before-request":
			before = s
		case "reset-after-request":
			after = s
		}
	}
	if before.Ambiguous || !before.Retryable {
		t.Error("a request that never left the client is ambiguous or unretryable in this table")
	}
	if !after.Ambiguous || after.Retryable {
		t.Error("a request lost after it was sent is unambiguous or retryable in this table")
	}
	if before.Sent == after.Sent {
		t.Error("the two resets agree about whether the request was sent")
	}
}

// An assertion that cannot fail is not an assertion. Each of these drives the
// shared checker with a classification the table forbids and insists that the
// checker notices, which is the only way to know the wire layer will notice
// too.
func TestAssertFaultClassificationRejectsWhatTheTableForbids(t *testing.T) {
	shape := kvtest.FaultShapes()[1] // reset-after-request: ambiguous, not retryable.

	cases := []struct {
		name string
		err  error
	}{
		{"success", nil},
		{"not an OpError", errors.New("a plain error")},
		{
			"unambiguous", &iqkvs.OpError{
				Operation: iqkvs.OpSet, Driver: "test", Kind: iqkvs.KindNotAvailable,
				Retry: iqkvs.RetryUnsafe, Ambiguous: false, Err: errors.New("cause"),
			},
		},
		{
			"retryable", &iqkvs.OpError{
				Operation: iqkvs.OpSet, Driver: "test", Kind: iqkvs.KindNotAvailable,
				Retry: iqkvs.RetryBackoff, Ambiguous: false, Err: errors.New("cause"),
			},
		},
		{
			"wrong kind", &iqkvs.OpError{
				Operation: iqkvs.OpSet, Driver: "test", Kind: iqkvs.KindInvalid,
				Retry: iqkvs.RetryUnsafe, Ambiguous: true, Err: errors.New("cause"),
			},
		},
		{
			"nameless operation", &iqkvs.OpError{
				Driver: "test", Kind: iqkvs.KindNotAvailable,
				Retry: iqkvs.RetryUnsafe, Ambiguous: true, Err: errors.New("cause"),
			},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rec := &faultRecorder{TB: t}
			kvtest.AssertFaultClassification(rec, shape, c.err)
			if len(rec.failures) == 0 {
				t.Errorf("the checker accepted %v for the %s shape", c.err, shape.Name)
			}
		})
	}

	// And the classification the table itself builds must pass, or the table
	// licenses something it cannot produce.
	rec := &faultRecorder{TB: t}
	kvtest.AssertFaultClassification(rec, shape, shape.Classify(iqkvs.OpSet, "test", shape.Sentinel()))
	if len(rec.failures) != 0 {
		t.Errorf("the checker rejected the table's own classification: %v", rec.failures)
	}
}

func TestAssertInjectedInsistsOnTheErrorThatWentIn(t *testing.T) {
	shape := kvtest.FaultShapes()[0]
	injected := shape.Sentinel()

	rec := &faultRecorder{TB: t}
	kvtest.AssertInjected(rec, shape.Classify(iqkvs.OpSet, "test", injected), injected)
	if len(rec.failures) != 0 {
		t.Errorf("the checker rejected the error that was injected: %v", rec.failures)
	}

	// A wrapper that swallowed the cause and reported one of its own, which is
	// how a caller loses the backend's error.
	rec = &faultRecorder{TB: t}
	kvtest.AssertInjected(rec, shape.Classify(iqkvs.OpSet, "test", errors.New("replaced")), injected)
	if len(rec.failures) == 0 {
		t.Error("the checker accepted an error that had replaced the injected one")
	}

	// A different row's sentinel renders identically for the same row name and
	// is still not the value that went in.
	rec = &faultRecorder{TB: t}
	kvtest.AssertInjected(rec, shape.Classify(iqkvs.OpSet, "test", shape.Sentinel()), injected)
	if len(rec.failures) == 0 {
		t.Error("the checker accepted a different value of the same shape")
	}
}

func TestAssertNoSecret(t *testing.T) {
	rec := &faultRecorder{TB: t}
	kvtest.AssertNoSecret(rec, fmt.Errorf("dial failed for user %s", "hunter2"), "hunter2")
	if len(rec.failures) == 0 {
		t.Error("a credential in the error rendering was accepted")
	}
	if len(rec.failures) > 0 && containsAny(rec.failures, "hunter2") {
		t.Error("the failure message repeated the secret it was reporting")
	}

	rec = &faultRecorder{TB: t}
	kvtest.AssertNoSecret(rec, errors.New("dial failed"), "hunter2", "")
	if len(rec.failures) != 0 {
		t.Errorf("an error with no secret in it was rejected: %v", rec.failures)
	}
	kvtest.AssertNoSecret(rec, nil, "hunter2")
}

// The hook the fault table needs from the wrapper: without it a row can inject
// its own error and not its own classification, and five of the eight shapes
// have neither of the two classifications the wrapper invents.
func TestFaultyClassifyHookReplacesTheWrappersOwnAnswer(t *testing.T) {
	sentinel := errors.New("refused")
	f := kvtest.NewFaulty(kvtest.NewFake(kvtest.FakeOptions{}), kvtest.FaultConfig{
		Seed:      1,
		ErrorRate: map[iqkvs.Operation]float64{iqkvs.OpSet: 1},
		Classify: func(op iqkvs.Operation, ambiguous bool) error {
			return &iqkvs.OpError{
				Operation: op, Driver: "test", Kind: iqkvs.KindInvalid,
				Retry: iqkvs.RetryNever, Ambiguous: ambiguous, Err: sentinel,
			}
		},
	})
	t.Cleanup(func() { _ = f.Close() })

	err := f.Set(testutil.CleanupContext(t), "k", []byte("v"))
	var op *iqkvs.OpError
	if !errors.As(err, &op) {
		t.Fatalf("the injected failure did not arrive as an *iqkvs.OpError: %v", err)
	}
	if op.Kind != iqkvs.KindInvalid || op.Retry != iqkvs.RetryNever {
		t.Errorf("the wrapper kept its own classification: kind=%v retry=%v", op.Kind, op.Retry)
	}
	if !errors.Is(err, sentinel) {
		t.Error("the hook's error did not survive to the caller")
	}
	if iqkvs.IsRetryable(err) {
		t.Error("a failure the hook classified as never retryable was reported as retryable")
	}
}

// faultRecorder collects the messages of failures instead of failing, so that a
// test can prove an assertion fails when it should and can read what it said.
// The embedded interface supplies everything the checkers do not call, and
// points at the real test so that an unexpected call reports where it came
// from.
type faultRecorder struct {
	testing.TB
	failures []string
}

func (r *faultRecorder) Helper() {}

func (r *faultRecorder) Errorf(format string, args ...any) {
	r.failures = append(r.failures, fmt.Sprintf(format, args...))
}

func (r *faultRecorder) Error(args ...any) {
	r.failures = append(r.failures, fmt.Sprint(args...))
}

func containsAny(messages []string, needle string) bool {
	for _, m := range messages {
		if strings.Contains(m, needle) {
			return true
		}
	}
	return false
}
