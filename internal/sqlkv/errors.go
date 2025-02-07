package sqlkv

import (
	"context"
	"errors"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// EngineError is an engine's error as an iqkvs error carries it: the class
// and the engine's code, never the engine's message.
//
// PostgreSQL's DETAIL quotes the key of a unique violation and the
// text of a value it could not read, and error text travels into logs. The
// engine's own error stays reachable through Unwrap, so errors.As still
// finds a *pgconn.PgError or a *sqlite3.Error for a caller who wants it.
type EngineError struct {
	// Engine is the engine that reported it.
	Engine Engine
	// Class is what the core made of it.
	Class Class
	// Code is the engine's code: a SQLSTATE, or a SQLite extended result
	// code.
	Code string
	// Constraint is the constraint the engine named, if any.
	Constraint string
	// Detail is text the core wrote itself, never the engine's message: a
	// transport refusal's sslmode, reason and what would connect.
	Detail string
	// Err is the engine's error.
	Err error
}

// Error prints the engine, the class, the code, the constraint and the
// core's own detail, as in "postgres: unique violation (23505) on kv_pkey".
// It never prints the engine's message.
func (e *EngineError) Error() string {
	s := e.Engine.String() + ": " + e.Class.String()
	if e.Code != "" {
		s += " (" + e.Code + ")"
	}
	if e.Constraint != "" {
		s += " on " + e.Constraint
	}
	if e.Detail != "" {
		s += ": " + e.Detail
	}
	return s
}

// Unwrap returns the engine's own error.
func (e *EngineError) Unwrap() error { return e.Err }

// causeError carries a sentinel a caller tests for with errors.Is, and the
// cause that produced it, and prints both.
type causeError struct {
	sentinel error
	cause    error
}

// Error prints the sentinel and then the cause.
func (e *causeError) Error() string {
	switch {
	case e.sentinel == nil:
		return e.cause.Error()
	case e.cause == nil:
		return e.sentinel.Error()
	default:
		return e.sentinel.Error() + ": " + e.cause.Error()
	}
}

// Unwrap returns both, so that errors.Is finds the sentinel and errors.As
// finds the engine's error.
func (e *causeError) Unwrap() []error {
	switch {
	case e.sentinel == nil:
		return []error{e.cause}
	case e.cause == nil:
		return []error{e.sentinel}
	default:
		return []error{e.sentinel, e.cause}
	}
}

// wrapError turns what an executor returned into the error a caller sees,
// while preserving context identity and uncertain write outcomes:
//
//  1. An error that is already an *iqkvs.OpError is the core's own and
//     passes through.
//  2. A store closed under the operation, which the engine reports as an
//     interrupt or as a lock wait cut short, is ErrClosed.
//  3. An error caused by the caller's context is KindTimeout and wraps
//     ctx.Err(), so errors.Is(err, context.Canceled) holds; whether the
//     write may have been applied follows rule 5.
//  4. Everything else takes its class's kind, retry class and sentinel.
//  5. Ambiguous is decided by [ambiguous] from the class, the phase, the
//     write strategy and what the executor knows about sending.
func wrapError(ctx context.Context, spec *Spec, op iqkvs.Operation, write, closed bool, err error) error {
	if err == nil {
		return nil
	}
	if errors.As(err, new(*iqkvs.OpError)) {
		return err
	}

	phase, sent, inTxn, panicked := PhaseStatement, true, false, false
	var xe *ExecError
	if errors.As(err, &xe) {
		phase, sent, inTxn, panicked = xe.Phase, !xe.NotSent, xe.InTxn, xe.Panic
	}
	class, detail := ClassCapacity, ""
	if !panicked {
		var te *TransportError
		switch {
		case errors.As(err, &te):
			// A transport the sslmode refused, or a later connection below
			// the pool's floor, is an authentication failure whatever the
			// engine makes of the error around it: the client library
			// wraps it in its own connect error, which the engine's
			// classifier may class as unavailable and worth retrying, and
			// it never is. Its text, which names the sslmode, why and what
			// would connect, and holds no credential, is the caller's.
			class, detail = ClassAuth, te.Error()
		case driverutil.HandshakeFailed(err):
			// A TLS exchange one end refused, on a connection the pool
			// dialled after Open, is a refusal whatever the engine makes of
			// the error around it: the client library hands crypto/tls's
			// alert up inside its own connect error, which the engine's
			// classifier may class as unavailable and worth a backoff, and
			// the same configuration is refused the same way however long a
			// caller waits.
			class = ClassHandshake
		default:
			if class = spec.Classify(err); class == ClassUnknown && errors.Is(err, iqkvs.ErrCorrupt) {
				// A row the core itself found malformed, such as an integer
				// column that held something else, is corrupt whatever the
				// engine says.
				class = ClassCorrupt
			}
		}
	}

	if closed && (class == ClassInterrupted || class == ClassLockTimeout || errors.Is(err, iqkvs.ErrClosed)) {
		return driverutil.Closed(op, spec.Driver)
	}

	if cause := contextCause(ctx, err, class); cause != nil {
		amb := ambiguous(spec.Write, ClassUnknown, phase, write, sent, inTxn)
		retry := iqkvs.RetryBackoff
		switch {
		case amb:
			retry = iqkvs.RetryUnsafe
		case errors.Is(cause, context.Canceled):
			retry = iqkvs.RetryNever
		}
		var engine error
		if class != ClassUnknown {
			engine = engineError(spec, class, detail, err)
		}
		return &iqkvs.OpError{
			Operation: op, Driver: spec.Driver, Kind: iqkvs.KindTimeout, Retry: retry, Ambiguous: amb,
			Err: &causeError{sentinel: cause, cause: engine},
		}
	}

	kind, retry, sentinel := class.meaning()
	amb := ambiguous(spec.Write, class, phase, write, sent, inTxn)
	if amb {
		retry = iqkvs.RetryUnsafe
	}
	return &iqkvs.OpError{
		Operation: op, Driver: spec.Driver, Kind: kind, Retry: retry, Ambiguous: amb,
		Err: &causeError{sentinel: sentinel, cause: engineError(spec, class, detail, err)},
	}
}

// OpenError turns an engine error met while a store is being opened into the
// caller's error, by the rules every operation's follows. Open writes nothing
// a caller asked for, so nothing it reports is ambiguous.
func OpenError(ctx context.Context, spec *Spec, err error) error {
	return wrapError(ctx, spec, iqkvs.OpOpen, false, false, err)
}

// engineError builds the EngineError for an error, asking the engine for its
// code and constraint.
func engineError(spec *Spec, class Class, detail string, err error) *EngineError {
	e := &EngineError{Engine: spec.Engine, Class: class, Code: spec.Code(err), Detail: detail, Err: err}
	if spec.Constraint != nil {
		e.Constraint = spec.Constraint(err)
	}
	return e
}

// contextCause returns the context error behind err, or nil when the
// caller's context had nothing to do with it.
//
// It is the context's when the error says so itself, and when the context
// has ended and the engine reports what an ended context produces: SQLite's
// interrupt, a connection the client library closed under the statement, or
// an error nobody recognises. A class only a refusing server produces keeps
// its meaning even if the context ended meanwhile, because the server's
// answer is the more precise one.
func contextCause(ctx context.Context, err error, class Class) error {
	switch {
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	}
	if ctx == nil {
		return nil
	}
	cerr := ctx.Err()
	if cerr == nil {
		return nil
	}
	switch class {
	case ClassInterrupted, ClassUnavailable, ClassIO, ClassUnknown:
		return cerr
	default:
		return nil
	}
}
