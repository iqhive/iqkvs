// Package driverutil holds what every driver needs and none should reimplement.
//
// Drivers differ in the commands they send. They do not differ in how a key is
// validated, how an expiry is rounded, how a counter is encoded, how a backend
// error becomes a portable one, or how a health check is bounded. Putting those
// here once means a new driver inherits them, and means a fix reaches every
// driver rather than the one whose bug was noticed.
//
// It is importable from the nested driver modules: Go's internal rule is about
// import paths, and every module in this repository shares the prefix.
//
// Redaction is deliberately not here. There is one implementation of it, in
// package dsn, because two implementations of credential redaction means
// fixing one and leaving the other leaking.
package driverutil

import (
	"context"
	"errors"
	"io"
	"net"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/errutil"
)

// Classification is what a driver decides about a backend error.
type Classification struct {
	// Kind says what sort of failure it was.
	Kind iqkvs.ErrorKind
	// Retry says whether retrying could help.
	Retry iqkvs.RetryClass
	// Ambiguous marks a write that may have taken effect anyway.
	Ambiguous bool
}

// Wrap turns a backend error into a portable one, preserving the original.
//
// A nil error stays nil, so a caller can write `return Wrap(...)` without a
// preceding check.
func Wrap(op iqkvs.Operation, driver string, err error, c Classification) error {
	if err == nil {
		return nil
	}
	return &iqkvs.OpError{
		Operation: op,
		Driver:    driver,
		Kind:      c.Kind,
		Retry:     c.Retry,
		Ambiguous: c.Ambiguous,
		Err:       err,
	}
}

// Classify makes the judgement every driver has to make about a transport
// error, and the one that matters most: whether a write may have been applied.
//
// The distinction is not decorative. A connection refused before the request
// left means the write certainly did not happen and may be retried freely. A
// connection lost after the request was sent means nobody knows, and retrying a
// non-idempotent operation duplicates its effect. Drivers that do not make this
// distinction retry everything and corrupt data occasionally, which is worse
// than retrying nothing.
//
// sent says whether the request had been written to the connection. A driver
// that cannot tell must pass true, because assuming the safer thing is the
// point.
func Classify(err error, isWrite, sent bool) Classification {
	switch {
	case err == nil:
		return Classification{}

	case errors.Is(err, context.Canceled):
		// The caller stopped waiting. Whether the backend went on to apply the
		// write is unknown, exactly as for a timeout.
		return Classification{
			Kind:      iqkvs.KindTimeout,
			Retry:     iqkvs.RetryNever,
			Ambiguous: isWrite && sent,
		}

	case errors.Is(err, context.DeadlineExceeded):
		return Classification{
			Kind:      iqkvs.KindTimeout,
			Retry:     retryFor(isWrite, sent),
			Ambiguous: isWrite && sent,
		}

	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		// The connection ended mid-exchange. If the request had been sent, the
		// backend may well have applied it before the connection dropped.
		return Classification{
			Kind:      iqkvs.KindNotAvailable,
			Retry:     retryFor(isWrite, sent),
			Ambiguous: isWrite && sent,
		}
	}

	if netErr, ok := errutil.AsType[net.Error](err); ok {
		if netErr.Timeout() {
			return Classification{
				Kind:      iqkvs.KindTimeout,
				Retry:     retryFor(isWrite, sent),
				Ambiguous: isWrite && sent,
			}
		}
		return Classification{
			Kind:      iqkvs.KindNotAvailable,
			Retry:     retryFor(isWrite, sent),
			Ambiguous: isWrite && sent,
		}
	}

	if _, ok := errutil.AsType[*net.OpError](err); ok {
		return Classification{
			Kind:      iqkvs.KindNotAvailable,
			Retry:     retryFor(isWrite, sent),
			Ambiguous: isWrite && sent,
		}
	}

	// Something the driver did not recognise. Unknown is the honest answer:
	// guessing a kind produces a retry class that callers act on.
	return Classification{Kind: iqkvs.KindUnknown, Retry: iqkvs.RetryNever}
}

// retryFor decides whether an operation may be retried automatically.
//
// A write that may have been applied never may. A read always may: reading
// twice costs a round trip and changes nothing.
func retryFor(isWrite, sent bool) iqkvs.RetryClass {
	if isWrite && sent {
		return iqkvs.RetryUnsafe
	}
	return iqkvs.RetryBackoff
}

// Invalid builds the error for a caller mistake.
func Invalid(op iqkvs.Operation, driver string, err error) error {
	return Wrap(op, driver, err, Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
}

// Unsupported builds the error for an operation a backend cannot perform.
func Unsupported(op iqkvs.Operation, driver string) error {
	return Wrap(op, driver, iqkvs.ErrUnsupported,
		Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever})
}

// Closed builds the error for use after Close.
func Closed(op iqkvs.Operation, driver string) error {
	return Wrap(op, driver, iqkvs.ErrClosed,
		Classification{Kind: iqkvs.KindClosed, Retry: iqkvs.RetryNever})
}
