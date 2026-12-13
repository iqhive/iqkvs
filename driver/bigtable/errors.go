package bigtable

import (
	"errors"
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// codeNotFound is the status a missing table or instance is reported with.
const codeNotFound = codes.NotFound

// classify turns what the client library returned into a portable
// classification.
//
// The distinction that matters is the one every remote driver here draws: a
// write that reached the server and then failed with Unavailable or a
// deadline may have been applied, so it is ambiguous and must not be retried
// on the caller's behalf. The client library retries some requests itself
// before an error reaches here: reads always; a mutation of one row unless it
// writes a cell at the server's timestamp, which is why every mutation this
// driver sends does, a deletion included; and a bulk request that failed as a
// whole whatever it carries, which sendonce.go stops.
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
	switch code {
	case codes.Unavailable, codes.Aborted, codes.Internal:
		return driverutil.Classification{Kind: iqkvs.KindNotAvailable, Retry: retryClass(isWrite, sent), Ambiguous: isWrite && sent}
	case codes.DeadlineExceeded:
		return driverutil.Classification{Kind: iqkvs.KindTimeout, Retry: retryClass(isWrite, sent), Ambiguous: isWrite && sent}
	case codes.Canceled:
		return driverutil.Classification{Kind: iqkvs.KindTimeout, Retry: iqkvs.RetryNever, Ambiguous: isWrite && sent}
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
		return driverutil.Classification{Kind: iqkvs.KindUnknown, Retry: iqkvs.RetryNever, Ambiguous: isWrite && sent}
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
	if st, ok := status.FromError(err); ok {
		return st.Code(), true
	}
	return codes.Unknown, false
}

// wrap turns a client library error into the portable one.
//
// The status message is dropped and only the code kept. Bigtable's messages
// quote the request they refused, and a request carries a row key, which
// the telemetry contract says never appears in error text.
func (s *Store) wrap(op iqkvs.Operation, err error, isWrite bool) error {
	const sent = true // every call site has sent the request by the time it wraps
	if err == nil {
		return nil
	}
	var once *sentOnceError
	if errors.As(err, &once) {
		err = once.err
	}
	class := classify(err, isWrite, sent)
	if code, ok := grpcCode(err); ok {
		err = fmt.Errorf("bigtable: the server answered %s", code)
	}
	return driverutil.Wrap(op, driverName, err, class)
}

// unsupported reports an operation this store does not offer.
func unsupported(op iqkvs.Operation, reason string) error {
	return driverutil.Wrap(op, driverName,
		fmt.Errorf("%w: bigtable: %s", iqkvs.ErrUnsupported, reason),
		driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever})
}
