package firestore

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// classify turns what the client returned into a portable classification.
//
// The distinction that matters is the one every remote driver here draws: a
// write that reached the server and then failed with Unavailable, Internal,
// Unknown or a deadline may have been applied, so it is ambiguous and is never
// retried on the caller's behalf. Nothing below retries anything: every call
// carries noRetry and every connection this driver dials has gRPC's own
// retries off, so an Aborted answer to a write means it was not applied.
func classify(err error, isWrite, sent bool) driverutil.Classification {
	if err == nil {
		return driverutil.Classification{}
	}
	if code, ok := grpcCode(err); ok {
		return classifyCode(code, isWrite, sent)
	}
	return driverutil.Classify(err, isWrite, sent)
}

// classifyCode maps a transport status.
func classifyCode(code codes.Code, isWrite, sent bool) driverutil.Classification {
	ambiguous := isWrite && sent
	switch code {
	case codes.Aborted:
		// Lock contention or a transaction Firestore gave up on. Refused,
		// not applied, and worth retrying after a pause.
		return driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryBackoff}
	case codes.Unavailable, codes.Internal:
		return driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: retryClass(isWrite, sent), Ambiguous: ambiguous}
	case codes.Unknown:
		if ambiguous {
			return driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: iqkvs.RetryUnsafe, Ambiguous: true}
		}
		return driverutil.Classification{Kind: iqkvs.KindUnknown, Retry: iqkvs.RetryNever}
	case codes.DeadlineExceeded:
		return driverutil.Classification{Kind: iqkvs.KindTimeout, Retry: retryClass(isWrite, sent), Ambiguous: ambiguous}
	case codes.Canceled:
		return driverutil.Classification{Kind: iqkvs.KindTimeout, Retry: iqkvs.RetryNever, Ambiguous: ambiguous}
	case codes.ResourceExhausted:
		return driverutil.Classification{Kind: iqkvs.KindCapacity, Retry: iqkvs.RetryBackoff}
	case codes.InvalidArgument, codes.OutOfRange, codes.PermissionDenied, codes.Unauthenticated,
		codes.FailedPrecondition, codes.NotFound, codes.AlreadyExists:
		return driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever}
	case codes.DataLoss:
		return driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever}
	case codes.Unimplemented:
		return driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever}
	default:
		return driverutil.Classification{Kind: iqkvs.KindUnknown, Retry: iqkvs.RetryNever, Ambiguous: ambiguous}
	}
}

// retryClass says whether a failure of this shape may be retried
// automatically: a write that may have been applied never may.
func retryClass(isWrite, sent bool) iqkvs.RetryClass {
	if isWrite && sent {
		return iqkvs.RetryUnsafe
	}
	return iqkvs.RetryBackoff
}

// grpcCode returns the transport's own code for an error, when it has one.
func grpcCode(err error) (codes.Code, bool) {
	if err == nil {
		return codes.OK, false
	}
	if st, ok := status.FromError(err); ok {
		return st.Code(), true
	}
	return codes.Unknown, false
}

// statusError is a server's refusal reduced to its code.
//
// Firestore's messages quote the document they refused, and a document's name
// is its key's encoding, which decodes; the details can name it too. So the
// original error goes, message, details and all, and what is kept is the code
// under a fixed text, reachable through status.FromError, status.Code and
// errors.As with a GRPCStatus method, which is what lets a caller branch on the
// backend's own code without any of its text.
type statusError struct{ code codes.Code }

func (e *statusError) Error() string { return "firestore: the server answered " + e.code.String() }

// Is lets errors.Is reach the portable sentinel a code means: a backend that
// could not be reached, a deadline, a quota, and a conflict Firestore aborted.
//
// Canceled and DeadlineExceeded also reach the context's own errors. gRPC
// reports a caller's context that ended while a request was in flight as
// exactly these codes, and the error-classification contract says a context error passes through
// errors.Is, so a cancellation that reached the wire is as recognisable as
// one caught before any request was sent. A deadline the server ran out of
// itself matches context.DeadlineExceeded too, which is what it is.
func (e *statusError) Is(target error) bool {
	switch e.code {
	case codes.Unavailable, codes.Internal:
		return target == iqkvs.ErrUnavailable
	case codes.DeadlineExceeded:
		return target == iqkvs.ErrTimeout || target == context.DeadlineExceeded
	case codes.Canceled:
		return target == context.Canceled
	case codes.ResourceExhausted:
		return target == iqkvs.ErrCapacity
	case codes.Aborted:
		return target == iqkvs.ErrConflict
	default:
		return false
	}
}

// GRPCStatus returns the code under the same fixed text, with no details.
func (e *statusError) GRPCStatus() *status.Status { return status.New(e.code, e.Error()) }

// wrap turns a client error into the portable one, with the server's text
// dropped.
func (s *Store) wrap(op iqkvs.Operation, err error, isWrite bool) error {
	return wrapErr(op, err, isWrite)
}

func wrapErr(op iqkvs.Operation, err error, isWrite bool) error {
	const sent = true // every call site has sent the request by the time it wraps
	if err == nil {
		return nil
	}
	if errors.As(err, new(*iqkvs.OpError)) {
		return err
	}
	class := classify(err, isWrite, sent)
	if code, ok := grpcCode(err); ok {
		err = &statusError{code: code}
	}
	return driverutil.Wrap(op, driverName, err, class)
}

// wrapSentinel makes a driver error carrying a sentinel and fixed text.
func wrapSentinel(sentinel error, text string) error {
	return fmt.Errorf("%w: firestore: %s", sentinel, text)
}

// unsupported reports an operation this store does not offer.
func unsupported(op iqkvs.Operation, reason string) error {
	return driverutil.Wrap(op, driverName, wrapSentinel(iqkvs.ErrUnsupported, reason),
		driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever})
}

// corrupt reports a document in the store's key space that this driver did
// not write: an ID that does not decode, or fields not in its layout. Neither
// the ID nor the fields are named.
func corrupt(op iqkvs.Operation) error {
	return driverutil.Wrap(op, driverName,
		wrapSentinel(iqkvs.ErrCorrupt, "a document in the store's key space is not in this driver's layout"),
		driverutil.Classification{Kind: iqkvs.KindCorrupt, Retry: iqkvs.RetryNever})
}

// conflict reports a read-and-write loop that never got its write in.
func (s *Store) conflict(op iqkvs.Operation) error {
	return driverutil.Wrap(op, driverName,
		fmt.Errorf("%w: firestore: the key changed under every one of %d attempts", iqkvs.ErrConflict, s.cfg.CASAttempts),
		driverutil.Classification{Kind: iqkvs.KindConflict, Retry: iqkvs.RetryBackoff})
}

// tooLarge reports a batch or transaction over a published limit, refused
// before anything was sent.
func tooLarge(op iqkvs.Operation, what string) error {
	return driverutil.Invalid(op, driverName, wrapSentinel(iqkvs.ErrBatchTooLarge, what))
}

// errNotAnInteger reports an increment of a key whose value is not a decimal
// counter.
func errNotAnInteger(op iqkvs.Operation, err error) error {
	return driverutil.Wrap(op, driverName, err, driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
}

// readWindowError ends an enumeration whose read time has outlived, or is
// about to outlive, the hour Firestore keeps a read time readable.
func readWindowError() error {
	return driverutil.Wrap(iqkvs.OpScan, driverName,
		wrapSentinel(iqkvs.ErrTimeout, "a scan cannot outlive Firestore's one-hour read window"),
		driverutil.Classification{Kind: iqkvs.KindTimeout, Retry: iqkvs.RetryNever})
}

// refused reports whether a commit carrying a precondition was refused
// because the precondition did not hold, which is an outcome and not an
// error. It is decided by the precondition the call site sent and the code,
// never by the server's text.
func refused(err error, pre precondition) bool {
	code, ok := grpcCode(err)
	if !ok {
		return false
	}
	switch pre {
	case preAbsent:
		return code == codes.AlreadyExists
	case preAt:
		return code == codes.FailedPrecondition
	default:
		return false
	}
}
