package driverutil

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"

	"github.com/iqhive/iqkvs"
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
//
// A failed TLS exchange ([HandshakeFailed]) is never licensed a backoff retry,
// because retrying it with the same configuration fails identically. One that
// arrives inside a net.Error, as every alert does, is an unavailable backend
// with a retry class of never, or of unsafe where a write may have been
// applied; a bare one is unknown, which forbids the retry as well.
//
// That holds for such a failure after the handshake too, where a fresh
// connection would succeed, because nothing here can tell the two apart; see
// [HandshakeFailed]. sent cannot: every networked driver passes true for a
// read whether the request or the handshake failed, so a rule that forbade the
// retry only where sent is false would give a refused handshake on a read its
// endless backoff again.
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

	var netErr net.Error
	if errors.As(err, &netErr) {
		if netErr.Timeout() {
			return Classification{
				Kind:      iqkvs.KindTimeout,
				Retry:     retryFor(isWrite, sent),
				Ambiguous: isWrite && sent,
			}
		}
		retry := retryFor(isWrite, sent)
		if retry == iqkvs.RetryBackoff && HandshakeFailed(err) {
			// A TLS exchange one end refused, which crypto/tls hands up inside
			// a net.Error and so arrives here. The same certificates and the
			// same configuration are refused the same way however long a
			// caller waits, so a backoff retry is a loop that cannot end. A
			// write that may have been applied keeps unsafe, which already
			// forbids the retry and says why.
			retry = iqkvs.RetryNever
		}
		return Classification{
			Kind:      iqkvs.KindNotAvailable,
			Retry:     retry,
			Ambiguous: isWrite && sent,
		}
	}

	if errors.As(err, new(*net.OpError)) {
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

// HandshakeFailed reports whether err is a TLS exchange that failed, rather
// than a connection that was lost under one: a record that is not TLS, a
// certificate that does not verify, or an alert one end sent the other.
//
// The alert is the case a list of exported types misses. crypto/tls reports an
// alert it received as a *net.OpError whose operation is "remote error", and
// one it sent as "local error", around a type it does not export, inside a
// net.Error of its own; tls.AlertError is what a QUIC transport returns
// instead. A peer that refuses the handshake, over the protocol version, the
// cipher suites, the certificate it was shown or the name it was asked for,
// arrives as a remote error on every platform. The two operations are
// crypto/tls's names and nothing else in the standard library uses them, so
// the operation is what is read.
//
// A connection reset or aborted during a handshake is none of these: it says
// nothing about TLS, and a server restarting resets one as readily as a server
// that will never speak TLS.
//
// It also reports true for an alert after a handshake that succeeded, which
// is not a refusal: a record damaged in transit makes this end send a bad
// record MAC alert, or the peer send one, and a fresh connection with the
// same configuration does not meet it again. crypto/tls builds an alert the
// same way in either phase and records the phase in neither the error nor
// anything it wraps, and a client library hands a driver the error alone, so
// the phase cannot be read. Telling a refusal from a damaged record by which
// alert it was would be a guess about the cause, so the trade-off is kept: a
// read that fails so mid-session is classified never rather than backoff,
// which costs a caller that follows the class one retry that could have
// succeeded, where the other way a refused handshake is retried with backoff
// for ever. TestATLSFailureAfterTheHandshakeIsClassifiedAsOneDuringIt records
// it.
func HandshakeFailed(err error) bool {
	if errors.As(err, new(tls.RecordHeaderError)) {
		return true
	}
	if errors.As(err, new(*tls.CertificateVerificationError)) {
		return true
	}
	if errors.As(err, new(tls.AlertError)) {
		return true
	}
	var opErr *net.OpError
	ok := errors.As(err, &opErr)
	return ok && (opErr.Op == "remote error" || opErr.Op == "local error")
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
