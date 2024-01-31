// Package errkind reads the error model, for the wrappers that act on it.
//
// Two wrappers need the same two answers and neither may import the other: the
// breaker decides whether a failure is evidence that a backend is unwell, and
// the failover decides whether to try the other backend. That is one judgement
// asked twice, and written twice it would drift twice, so it is written here,
// where both reach it and neither exports it.
//
// What it adds over reading an [iqkvs.OpError] is the half a wrapper forgets.
// An [iqkvs.OpError] carries a classification and most failures from a driver
// have one, but the failures this library raises itself do not: every argument
// it refuses arrives as a sentinel wrapping [iqkvs.ErrInvalidArgument] with no
// OpError around it. A wrapper reading only the OpError classifies all of them
// as unknown, and a wrapper that treats unknown as a backend in trouble then
// counts a caller's own invalid expiry as evidence about the backend.
package errkind

import (
	"errors"

	"github.com/iqhive/iqkvs"
)

// Of returns the classification a failure carries.
//
// The OpError where there is one, then the sentinel, then unknown. Unknown is
// the honest answer for an error nothing in this library recognises, and what a
// caller does with it is theirs: see [Backend] for what this package does.
func Of(err error) iqkvs.ErrorKind {
	var opErr *iqkvs.OpError
	if as(err, &opErr) {
		return opErr.Kind
	}

	// Most specific first, because the argument sentinels wrap one another.
	switch {
	case errors.Is(err, iqkvs.ErrInvalidArgument), errors.Is(err, iqkvs.ErrNotFound):
		// A request the caller got wrong, and a key that is not there. Neither
		// says anything about whether the backend is answering.
		return iqkvs.KindInvalid
	case errors.Is(err, iqkvs.ErrUnsupported):
		return iqkvs.KindUnsupported
	case errors.Is(err, iqkvs.ErrConflict), errors.Is(err, iqkvs.ErrInvalidVersion):
		return iqkvs.KindConflict
	case errors.Is(err, iqkvs.ErrCorrupt):
		return iqkvs.KindCorrupt
	case errors.Is(err, iqkvs.ErrClosed):
		return iqkvs.KindClosed
	case errors.Is(err, iqkvs.ErrCapacity):
		return iqkvs.KindCapacity
	case errors.Is(err, iqkvs.ErrTimeout):
		return iqkvs.KindTimeout
	case errors.Is(err, iqkvs.ErrUnavailable):
		return iqkvs.KindNotAvailable
	default:
		return iqkvs.KindUnknown
	}
}

// Backend reports whether a failure of this kind is about the backend rather
// than about the request.
//
// It is the judgement a breaker counts by and a failover switches on, and the
// two lines of it are the same line:
//
//   - Unknown counts. A failure nothing in this library recognised is exactly
//     the failure nobody anticipated, and it is not quietly excluded by having
//     no classification.
//   - Unavailable, timeout, capacity and internal count. Each is the backend.
//   - Invalid, unsupported, conflict, corrupt and closed do not. A rejected key
//     is a caller's mistake, a failed condition is an ordinary outcome, and a
//     value that failed an integrity check says nothing about whether the
//     backend is answering.
//   - A kind this build does not know about does not count, because a kind
//     added later must not open every breaker in a program that has not been
//     recompiled to think about it.
func Backend(kind iqkvs.ErrorKind) bool {
	switch kind {
	case iqkvs.KindUnknown, iqkvs.KindNotAvailable, iqkvs.KindTimeout,
		iqkvs.KindCapacity, iqkvs.KindInternal:
		return true
	case iqkvs.KindInvalid, iqkvs.KindUnsupported, iqkvs.KindConflict,
		iqkvs.KindCorrupt, iqkvs.KindClosed:
		return false
	default:
		return false
	}
}

// as finds the classification in an error chain.
//
// It is errors.As written out, for the reason the root package writes it out in
// opErrorOf: errors.As allocates, and this runs on every failure a caller sees.
// A joined error is walked branch by branch, and the first classification wins.
func as(err error, out **iqkvs.OpError) bool {
	for err != nil {
		//nolint:errorlint // deliberate: this walks the same chain errors.As does, without the allocation
		if e, ok := err.(*iqkvs.OpError); ok {
			*out = e
			return true
		}
		switch x := err.(type) { //nolint:errorlint // as above
		case interface{ Unwrap() error }:
			err = x.Unwrap()
		case interface{ Unwrap() []error }:
			for _, branch := range x.Unwrap() {
				if as(branch, out) {
					return true
				}
			}
			return false
		default:
			return false
		}
	}
	return false
}
