package sqlkv

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"

	"github.com/iqhive/iqkvs"
)

// classErr is an engine error that carries its class, for a spec whose
// classifier reads it back.
type classErr struct {
	class Class
	msg   string
}

func (e *classErr) Error() string { return e.msg }

func testSpec(w WriteStrategy) *Spec {
	return &Spec{
		Engine: EnginePostgres, Driver: "test", Write: w,
		Classify: func(err error) Class {
			var ce *classErr
			if errors.As(err, &ce) {
				return ce.class
			}
			return ClassUnknown
		},
		Code: func(err error) string {
			var ce *classErr
			if errors.As(err, &ce) {
				return strconv.Itoa(int(ce.class))
			}
			return ""
		},
		Constraint: func(error) string { return "kv_pkey" },
	}
}

// Independent expectations keep error kinds, retry classes and sentinels
// consistent for definite and uncertain writes in every execution phase.
func TestErrorClassesPreserveKindsAndRetryRules(t *testing.T) {
	type meaning struct {
		kind     iqkvs.ErrorKind
		retry    iqkvs.RetryClass
		sentinel error
	}
	want := map[Class]meaning{
		ClassConflict:         {iqkvs.KindConflict, iqkvs.RetryImmediate, iqkvs.ErrConflict},
		ClassLockTimeout:      {iqkvs.KindTimeout, iqkvs.RetryBackoff, iqkvs.ErrTimeout},
		ClassReadOnly:         {iqkvs.KindNotAvailable, iqkvs.RetryBackoff, iqkvs.ErrUnavailable},
		ClassStatementMissing: {iqkvs.KindNotAvailable, iqkvs.RetryBackoff, iqkvs.ErrUnavailable},
		ClassUnavailable:      {iqkvs.KindNotAvailable, iqkvs.RetryBackoff, iqkvs.ErrUnavailable},
		ClassCapacity:         {iqkvs.KindCapacity, iqkvs.RetryBackoff, iqkvs.ErrCapacity},
		ClassTooLarge:         {iqkvs.KindInvalid, iqkvs.RetryNever, iqkvs.ErrValueTooLarge},
		ClassSchemaDrift:      {iqkvs.KindInvalid, iqkvs.RetryNever, iqkvs.ErrInvalidArgument},
		ClassSchema:           {iqkvs.KindInvalid, iqkvs.RetryNever, iqkvs.ErrInvalidArgument},
		ClassAuth:             {iqkvs.KindInvalid, iqkvs.RetryNever, iqkvs.ErrInvalidArgument},
		ClassInvalidInput:     {iqkvs.KindInvalid, iqkvs.RetryNever, iqkvs.ErrInvalidArgument},
		ClassCorrupt:          {iqkvs.KindCorrupt, iqkvs.RetryNever, iqkvs.ErrCorrupt},
		ClassUniqueViolation:  {iqkvs.KindConflict, iqkvs.RetryImmediate, iqkvs.ErrConflict},
		ClassNumericOverflow:  {iqkvs.KindInvalid, iqkvs.RetryNever, iqkvs.ErrOverflow},
		ClassInterrupted:      {iqkvs.KindUnknown, iqkvs.RetryNever, nil},
		ClassIO:               {iqkvs.KindNotAvailable, iqkvs.RetryBackoff, iqkvs.ErrUnavailable},
		ClassHandshake:        {iqkvs.KindInvalid, iqkvs.RetryNever, iqkvs.ErrInvalidArgument},
		ClassUnknown:          {iqkvs.KindUnknown, iqkvs.RetryNever, nil},
	}
	// The classes a refusing server reports: never applied, in any phase.
	definite := map[Class]bool{
		ClassConflict: true, ClassLockTimeout: true, ClassReadOnly: true, ClassStatementMissing: true,
		ClassUniqueViolation: true, ClassNumericOverflow: true, ClassInvalidInput: true,
		ClassSchemaDrift: true, ClassSchema: true, ClassAuth: true, ClassTooLarge: true,
	}
	for class := ClassUnknown; class <= ClassHandshake; class++ {
		m, ok := want[class]
		if !ok {
			t.Fatalf("class %v has no expectation", class)
		}
		for _, strategy := range []WriteStrategy{WriteImmediate, WriteAutocommit} {
			for _, phase := range []Phase{PhaseAcquire, PhaseBegin, PhaseStatement, PhaseCommit, PhaseRollback} {
				for _, write := range []bool{false, true} {
					for _, notSent := range []bool{false, true} {
						for _, inTxn := range []bool{false, true} {
							spec := testSpec(strategy)
							raw := &ExecError{
								Phase: phase, NotSent: notSent, InTxn: inTxn,
								Err: &classErr{class: class, msg: "the engine's message names key secretkey"},
							}
							err := wrapError(context.Background(), spec, iqkvs.OpSet, write, false, raw)
							var oe *iqkvs.OpError
							ok := errors.As(err, &oe)
							if !ok {
								t.Fatalf("%v: not an OpError: %v", class, err)
							}

							wantAmb := false
							if write && !notSent && !definite[class] {
								switch {
								case phase == PhaseStatement && !inTxn:
									// An autocommit statement that was sent: only
									// a server that commits on its own leaves it
									// unknown, and SQLite never runs one.
									wantAmb = strategy == WriteAutocommit
								case phase == PhaseCommit && strategy == WriteImmediate:
									// SQLite: applied if and only if COMMIT
									// succeeded; only an I/O or capacity failure
									// of COMMIT leaves it unknown.
									wantAmb = class == ClassIO || class == ClassCapacity
								case phase == PhaseCommit:
									wantAmb = true
								}
							}
							wantRetry := m.retry
							if wantAmb {
								wantRetry = iqkvs.RetryUnsafe
							}
							where := fmt.Sprintf("%v strategy %d phase %v write %v notSent %v inTxn %v",
								class, strategy, phase, write, notSent, inTxn)
							if oe.Ambiguous != wantAmb {
								t.Errorf("%s: ambiguous %v, want %v", where, oe.Ambiguous, wantAmb)
							}
							if oe.Kind != m.kind || oe.Retry != wantRetry {
								t.Errorf("%s: kind %v retry %v, want %v %v", where, oe.Kind, oe.Retry, m.kind, wantRetry)
							}
							if m.sentinel != nil && !errors.Is(err, m.sentinel) {
								t.Errorf("%s: does not wrap %v", where, m.sentinel)
							}
							if !errors.Is(err, raw) {
								t.Errorf("%s: the engine's error is not reachable", where)
							}
							if text := err.Error(); strings.Contains(text, "secretkey") {
								t.Errorf("%s: the engine's message reached the error's text, %d bytes", where, len(text))
							}
							if oe.Driver != "test" || oe.Operation != iqkvs.OpSet {
								t.Errorf("%s: driver %q operation %v", where, oe.Driver, oe.Operation)
							}
						}
					}
				}
			}
		}
	}
}

func TestTheTextNamesTheClassTheCodeAndTheConstraint(t *testing.T) {
	err := wrapError(context.Background(), testSpec(WriteAutocommit), iqkvs.OpCreate, true, false,
		&ExecError{Phase: PhaseStatement, Err: &classErr{class: ClassUniqueViolation, msg: "Key (k)=(secret) already exists"}})
	text := err.Error()
	for _, want := range []string{"postgres: unique violation (13) on kv_pkey", "create", "conflict"} {
		if !strings.Contains(text, want) {
			t.Errorf("%q does not contain %q", text, want)
		}
	}
	if strings.Contains(text, "secret") {
		t.Errorf("the engine's message reached the error's text, %d bytes", len(text))
	}
	var ee *EngineError
	ok := errors.As(err, &ee)
	if !ok || ee.Class != ClassUniqueViolation || ee.Code != "13" || ee.Constraint != "kv_pkey" {
		t.Errorf("the EngineError is %+v", ee)
	}
}

// TestAContextErrorWrapsTheContext checks context identity: whatever form
// the cancellation reaches the core in, errors.Is finds the context's error,
// and whether the write may have been applied follows the same rules as any
// other failure.
func TestAContextErrorWrapsTheContext(t *testing.T) {
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, cancelExpired := context.WithTimeout(context.Background(), -1)
	defer cancelExpired()

	cases := []struct {
		name      string
		ctx       context.Context
		strategy  WriteStrategy
		err       error
		want      error
		ambiguous bool
		retry     iqkvs.RetryClass
	}{
		{
			"the driver returned the context's error, autocommit write sent",
			context.Background(), WriteAutocommit,
			&ExecError{Phase: PhaseStatement, Err: fmt.Errorf("pgconn: %w", context.Canceled)},
			context.Canceled, true, iqkvs.RetryUnsafe,
		},
		{
			"SQLite's interrupt after the context ended, inside BEGIN IMMEDIATE",
			canceled, WriteImmediate,
			&ExecError{Phase: PhaseStatement, InTxn: true, Err: &classErr{class: ClassInterrupted, msg: "interrupted"}},
			context.Canceled, false, iqkvs.RetryNever,
		},
		{
			"the core's check before COMMIT",
			expired, WriteImmediate,
			&ExecError{Phase: PhaseCommit, NotSent: true, Err: expired.Err()},
			context.DeadlineExceeded, false, iqkvs.RetryBackoff,
		},
		{
			"an acquire that waited out its deadline",
			expired, WriteAutocommit,
			&ExecError{Phase: PhaseAcquire, NotSent: true, Err: expired.Err()},
			context.DeadlineExceeded, false, iqkvs.RetryBackoff,
		},
		{
			"a connection closed under a cancelled autocommit write",
			canceled, WriteAutocommit,
			&ExecError{Phase: PhaseStatement, Err: &classErr{class: ClassUnavailable, msg: "conn closed"}},
			context.Canceled, true, iqkvs.RetryUnsafe,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := wrapError(c.ctx, testSpec(c.strategy), iqkvs.OpSet, true, false, c.err)
			if !errors.Is(err, c.want) {
				t.Fatalf("%v does not wrap %v", err, c.want)
			}
			var oe *iqkvs.OpError
			errors.As(err, &oe)
			if oe.Kind != iqkvs.KindTimeout || oe.Ambiguous != c.ambiguous || oe.Retry != c.retry {
				t.Errorf("kind %v ambiguous %v retry %v, want timeout %v %v", oe.Kind, oe.Ambiguous, oe.Retry, c.ambiguous, c.retry)
			}
		})
	}

	// A refusal the server made keeps its meaning when the context ended
	// meanwhile: the server's answer is the more precise.
	err := wrapError(canceled, testSpec(WriteAutocommit), iqkvs.OpSet, true, false,
		&ExecError{Phase: PhaseStatement, Err: &classErr{class: ClassConflict}})
	if !errors.Is(err, iqkvs.ErrConflict) || errors.Is(err, context.Canceled) {
		t.Errorf("a conflict after cancellation became %v", err)
	}
	// So does a refused handshake: the alert is the answer.
	err = wrapError(canceled, testSpec(WriteAutocommit), iqkvs.OpGet, false, false,
		&ExecError{Phase: PhaseAcquire, NotSent: true, Err: &classErr{class: ClassHandshake}})
	if !errors.Is(err, iqkvs.ErrInvalidArgument) || errors.Is(err, context.Canceled) {
		t.Errorf("a refused handshake after cancellation became %v", err)
	}
}

// TestARefusedHandshakeIsTheCoresToRecognise: a TLS exchange one end refused
// is ClassHandshake whatever the engine's classifier makes of the error around
// it, which for an alert inside a client library's connect error is an
// unavailable server. It is never retried, and whether it is ambiguous is the
// phase's to say: an alert can arrive after a statement was sent. A transport
// the sslmode refused keeps its own class and its text.
func TestARefusedHandshakeIsTheCoresToRecognise(t *testing.T) {
	alert := &net.OpError{Op: "remote error", Net: "tcp", Err: errors.New("tls: protocol version not supported")}
	spec := testSpec(WriteAutocommit)
	spec.Classify = func(error) Class { return ClassUnavailable }
	for _, c := range []struct {
		name      string
		err       error
		write     bool
		retry     iqkvs.RetryClass
		ambiguous bool
	}{
		{"a write whose connection the pool could not dial", &ExecError{Phase: PhaseAcquire, NotSent: true, Err: alert}, true, iqkvs.RetryNever, false},
		{"a read", &ExecError{Phase: PhaseStatement, Err: alert}, false, iqkvs.RetryNever, false},
		{"an autocommit write that was sent", &ExecError{Phase: PhaseStatement, Err: alert}, true, iqkvs.RetryUnsafe, true},
	} {
		err := wrapError(context.Background(), spec, iqkvs.OpSet, c.write, false, c.err)
		var oe *iqkvs.OpError
		errors.As(err, &oe)
		var ee *EngineError
		errors.As(err, &ee)
		switch {
		case oe == nil || ee == nil:
			t.Errorf("%s: %v carries no OpError or no EngineError", c.name, err)
		case ee.Class != ClassHandshake || oe.Kind != iqkvs.KindInvalid || !errors.Is(err, iqkvs.ErrInvalidArgument):
			t.Errorf("%s: class %v kind %v, want %v, invalid and ErrInvalidArgument", c.name, ee.Class, oe.Kind, ClassHandshake)
		case oe.Retry != c.retry || oe.Ambiguous != c.ambiguous:
			t.Errorf("%s: retry %v ambiguous %v, want %v %v", c.name, oe.Retry, oe.Ambiguous, c.retry, c.ambiguous)
		}
	}

	refusal := &TransportError{SSLMode: SSLRequire, Reason: "the TLS handshake failed"}
	err := wrapError(context.Background(), spec, iqkvs.OpOpen, false, false, errors.Join(refusal, alert))
	var ee *EngineError
	if !errors.As(err, &ee) || ee.Class != ClassAuth || !strings.Contains(err.Error(), refusal.Error()) {
		t.Errorf("a refusal at Open became %v", err)
	}
}

func TestAClosedStoreSaysSo(t *testing.T) {
	for _, class := range []Class{ClassInterrupted, ClassLockTimeout} {
		err := wrapError(context.Background(), testSpec(WriteImmediate), iqkvs.OpGet, false, true,
			&ExecError{Phase: PhaseStatement, Err: &classErr{class: class}})
		if !errors.Is(err, iqkvs.ErrClosed) {
			t.Errorf("%v on a closed store: %v", class, err)
		}
	}
	err := wrapError(context.Background(), testSpec(WriteImmediate), iqkvs.OpGet, false, true,
		&ExecError{Phase: PhaseAcquire, NotSent: true, Err: iqkvs.ErrClosed})
	if !errors.Is(err, iqkvs.ErrClosed) {
		t.Errorf("an acquire refused by a closed executor: %v", err)
	}
	// The same interrupt on an open store with a live context is not a
	// close and not a timeout.
	err = wrapError(context.Background(), testSpec(WriteImmediate), iqkvs.OpGet, false, false,
		&ExecError{Phase: PhaseStatement, Err: &classErr{class: ClassInterrupted}})
	if errors.Is(err, iqkvs.ErrClosed) || errors.Is(err, context.Canceled) {
		t.Errorf("an unexplained interrupt became %v", err)
	}
}

func TestAPanicIsCapacity(t *testing.T) {
	err := wrapError(context.Background(), testSpec(WriteImmediate), iqkvs.OpSet, true, false,
		&ExecError{Phase: PhaseStatement, Panic: true, InTxn: true, Err: errors.New("sqlite3: out of memory")})
	var oe *iqkvs.OpError
	errors.As(err, &oe)
	if !errors.Is(err, iqkvs.ErrCapacity) || oe.Ambiguous {
		t.Errorf("a recovered panic inside a transaction: %v", err)
	}
}

func TestAnOpErrorPassesThrough(t *testing.T) {
	own := &iqkvs.OpError{Operation: iqkvs.OpIncrement, Kind: iqkvs.KindInvalid, Err: iqkvs.ErrNotAnInteger}
	if got := wrapError(context.Background(), testSpec(WriteImmediate), iqkvs.OpSet, true, false, own); got != own { //nolint:errorlint // identity is the point: the error must not be rewrapped
		t.Errorf("the core's own error was rewrapped: %v", got)
	}
	if wrapError(context.Background(), testSpec(WriteImmediate), iqkvs.OpSet, true, false, nil) != nil {
		t.Error("nil became an error")
	}
}

func TestAnOpenFailureIsNeverAmbiguous(t *testing.T) {
	for _, class := range []Class{ClassIO, ClassUnavailable, ClassCapacity, ClassUnknown} {
		err := OpenError(context.Background(), testSpec(WriteAutocommit),
			&ExecError{Phase: PhaseCommit, Err: &classErr{class: class}})
		var oe *iqkvs.OpError
		ok := errors.As(err, &oe)
		if !ok || oe.Operation != iqkvs.OpOpen || oe.Ambiguous {
			t.Errorf("%v at Open: %v", class, err)
		}
	}
}
