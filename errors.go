package iqkvs

import (
	"errors"
	"fmt"
)

// The sentinel errors. Compare with [errors.Is]; the concrete error a driver
// returns wraps one of these and preserves the backend's own error underneath,
// so [errors.As] still reaches it.
//
// A miss is not in this list. A key that is absent is an ordinary result, not a
// failure: [Reader.Get] reports it through its found return, and only the
// [GetErr] helper turns it into [ErrNotFound] for callers who prefer that shape.
var (
	// ErrInvalidArgument reports a caller mistake that no backend could accept:
	// a nil context, a malformed option, a negative limit.
	ErrInvalidArgument = errors.New("iqkvs: invalid argument")

	// ErrInvalidKey reports a key this store cannot represent. Backends differ
	// here, which is why the limits are published in the descriptor rather than
	// assumed.
	ErrInvalidKey = fmt.Errorf("iqkvs: invalid key: %w", ErrInvalidArgument)

	// ErrKeyTooLarge reports a key beyond the store's published limit.
	ErrKeyTooLarge = fmt.Errorf("iqkvs: key too large: %w", ErrInvalidArgument)

	// ErrValueTooLarge reports a value beyond the store's published limit.
	ErrValueTooLarge = fmt.Errorf("iqkvs: value too large: %w", ErrInvalidArgument)

	// ErrInvalidTTL reports a time-to-live that is not strictly positive on a
	// call that requires one. Zero is rejected rather than treated as "no
	// expiry", because backends disagreed about what zero meant and the
	// disagreement was silent.
	ErrInvalidTTL = fmt.Errorf("iqkvs: invalid time-to-live: %w", ErrInvalidArgument)

	// ErrBatchTooLarge reports a batch beyond the store's published limit.
	ErrBatchTooLarge = fmt.Errorf("iqkvs: batch too large: %w", ErrInvalidArgument)

	// ErrOverflow reports that a counter operation would exceed the range of a
	// signed 64-bit integer. Where the backend can guarantee it, the stored
	// value is left unchanged.
	ErrOverflow = fmt.Errorf("iqkvs: counter overflow: %w", ErrInvalidArgument)

	// ErrNotAnInteger reports a counter operation on a value that is not in the
	// counter encoding this store declares. It is an error rather than a silent
	// reset to zero, because a silent reset destroys data.
	ErrNotAnInteger = fmt.Errorf("iqkvs: value is not an integer: %w", ErrInvalidArgument)

	// ErrClosed reports use of a store after Close.
	ErrClosed = errors.New("iqkvs: store is closed")

	// ErrUnsupported reports an operation this store does not perform.
	//
	// It is never a placeholder for "not implemented yet": a store advertises
	// exactly what it can do, and the conformance suite fails a store whose
	// advertised capability returns this. Where a caller wants a portable
	// approximation, the emulate wrapper provides one explicitly and records
	// the weakening in the descriptor.
	ErrUnsupported = errors.New("iqkvs: unsupported operation")

	// ErrConflict reports that a concurrent change prevented the operation:
	// a transaction whose read set changed before it committed, or an exclusive
	// resource already held.
	ErrConflict = errors.New("iqkvs: conflict")

	// ErrInvalidVersion reports a version token this store cannot interpret,
	// including one from another driver or another instance of the same driver.
	ErrInvalidVersion = errors.New("iqkvs: invalid version")

	// ErrCapacity reports that the store is full: a configured entry or byte
	// limit was reached, or a structural rebuild would exceed the permitted
	// peak. The store is intact and continues to serve.
	ErrCapacity = errors.New("iqkvs: capacity exceeded")

	// ErrUnavailable reports that the backend could not be reached.
	ErrUnavailable = errors.New("iqkvs: backend unavailable")

	// ErrTimeout reports that an operation exceeded its deadline. For a write,
	// check IsAmbiguous before concluding it did not happen.
	ErrTimeout = errors.New("iqkvs: timeout")

	// ErrCorrupt reports data that failed a structural or integrity check: a
	// checksum mismatch, an undecodable envelope, a truncated record.
	ErrCorrupt = errors.New("iqkvs: corrupt data")

	// ErrPartial reports a batch in which some items succeeded and others did
	// not. The accompanying BatchError names which.
	ErrPartial = errors.New("iqkvs: partial failure")

	// ErrNotFound reports an absent key, for the GetErr helper and for drivers
	// that find it convenient internally.
	//
	// It is returned unwrapped, so errors.Is(err, ErrNotFound) is exact and a
	// miss can never be mistaken for an operational failure.
	ErrNotFound = errors.New("iqkvs: key not found")
)

// Operation names the portable operation an error came from. It is part of the
// error rather than the message so that a caller can branch on it, and a metric
// can be labelled with it, without parsing text.
type Operation uint8

// The portable operations.
const (
	OpUnknown Operation = iota
	OpGet
	OpSet
	OpDelete
	OpExists
	OpGetMany
	OpSetMany
	OpDeleteMany
	OpCreate
	OpReplace
	OpCompareAndSwap
	OpCompareAndDelete
	OpIncrement
	OpSwap
	OpTouch
	OpPersist
	OpGetAndTouch
	OpExpiration
	OpScan
	OpWatch
	OpTxn
	OpLen
	OpBytes
	OpClear
	OpFlush
	OpPing
	OpOpen
	OpClose
	OpSaveImage
	OpLoadImage
)

// String returns the operation's name, which is stable and safe to use as a
// low-cardinality metric label.
//
// The names are a switch rather than a table because the restriction on mutable package state forbids
// package-level mutable state in the core, and a package-level array is state
// even when nobody intends to write to it. The compiler turns this into a jump
// table, so nothing is lost.
func (o Operation) String() string {
	switch o {
	case OpGet:
		return "get"
	case OpSet:
		return "set"
	case OpDelete:
		return "delete"
	case OpExists:
		return "exists"
	case OpGetMany:
		return "get_many"
	case OpSetMany:
		return "set_many"
	case OpDeleteMany:
		return "delete_many"
	case OpCreate:
		return "create"
	case OpReplace:
		return "replace"
	case OpCompareAndSwap:
		return "compare_and_swap"
	case OpCompareAndDelete:
		return "compare_and_delete"
	case OpIncrement:
		return "increment"
	case OpSwap:
		return "swap"
	case OpTouch:
		return "touch"
	case OpPersist:
		return "persist"
	case OpGetAndTouch:
		return "get_and_touch"
	case OpExpiration:
		return "expiration"
	case OpScan:
		return "scan"
	case OpWatch:
		return "watch"
	case OpTxn:
		return "txn"
	case OpLen:
		return "len"
	case OpBytes:
		return "bytes"
	case OpClear:
		return "clear"
	case OpFlush:
		return "flush"
	case OpPing:
		return "ping"
	case OpOpen:
		return "open"
	case OpClose:
		return "close"
	case OpSaveImage:
		return "save_image"
	case OpLoadImage:
		return "load_image"
	case OpUnknown:
		return "unknown"
	default:
		return "operation(" + itoa(uint64(o)) + ")"
	}
}

// ErrorKind classifies a failure so that a caller can react without knowing the
// backend. It answers "what kind of thing went wrong", which is a different
// question from whether retrying is safe.
type ErrorKind uint8

// The error kinds.
const (
	// KindUnknown is used when a driver cannot classify a backend error. It is
	// honest rather than convenient: guessing would produce a retry class that
	// callers would act on.
	KindUnknown ErrorKind = iota
	// KindInvalid is a caller mistake. Retrying it will fail identically.
	KindInvalid
	// KindUnsupported is an operation this store does not perform.
	KindUnsupported
	// KindNotAvailable is a backend that could not be reached.
	KindNotAvailable
	// KindTimeout is a deadline exceeded.
	KindTimeout
	// KindConflict is a concurrent change or a failed condition.
	KindConflict
	// KindCapacity is a store or backend that is full.
	KindCapacity
	// KindCorrupt is data that failed an integrity check.
	KindCorrupt
	// KindClosed is use of a closed store.
	KindClosed
	// KindInternal is a defect in the driver or the backend.
	KindInternal
)

// String returns the kind's name, stable and safe as a metric label.
func (k ErrorKind) String() string {
	switch k {
	case KindInvalid:
		return "invalid"
	case KindUnsupported:
		return "unsupported"
	case KindNotAvailable:
		return "unavailable"
	case KindTimeout:
		return "timeout"
	case KindConflict:
		return "conflict"
	case KindCapacity:
		return "capacity"
	case KindCorrupt:
		return "corrupt"
	case KindClosed:
		return "closed"
	case KindInternal:
		return "internal"
	case KindUnknown:
		return "unknown"
	default:
		return "kind(" + itoa(uint64(k)) + ")"
	}
}

// RetryClass says whether retrying could succeed. It is separate from
// [ErrorKind] because the two genuinely differ: a timeout is one kind of thing,
// but whether it may be retried depends on whether the write might already have
// been applied.
type RetryClass uint8

// The retry classes.
const (
	// RetryNever means retrying cannot help. Validation errors are here.
	RetryNever RetryClass = iota
	// RetryImmediate means the operation certainly did not take effect and may
	// be retried at once.
	RetryImmediate
	// RetryBackoff means a retry may succeed after a delay.
	RetryBackoff
	// RetryUnsafe means the operation may have taken effect. It must not be
	// retried automatically for anything that is not idempotent, because a
	// second attempt can duplicate an effect that already happened.
	RetryUnsafe
)

// String returns the retry class's name.
func (r RetryClass) String() string {
	switch r {
	case RetryImmediate:
		return "immediate"
	case RetryBackoff:
		return "backoff"
	case RetryUnsafe:
		return "unsafe"
	case RetryNever:
		return "never"
	default:
		return "retry(" + itoa(uint64(r)) + ")"
	}
}

// OpError carries the context a caller needs to act on a failure: which
// operation failed, which driver reported it, what kind of failure it was,
// whether a retry could help, and whether a write may have taken effect anyway.
//
// It never contains a key or a value. An error message travels into logs,
// traces and bug reports, and stored data must not travel with it.
type OpError struct {
	// Operation is the portable operation that failed.
	Operation Operation
	// Driver names the driver that reported the failure.
	Driver string
	// Kind classifies the failure.
	Kind ErrorKind
	// Retry says whether retrying could succeed.
	Retry RetryClass
	// Ambiguous is true when a write may have taken effect despite the error.
	//
	// This is the field that matters most and is most often absent from
	// storage libraries. A connection that fails after the request was sent but
	// before the response arrived leaves the caller unable to tell whether the
	// write happened. Nothing in this repository retries such an operation
	// automatically, because doing so turns a network hiccup into duplicated
	// effects.
	Ambiguous bool
	// Err is the underlying error, preserved so that errors.As reaches the
	// backend's own type and errors.Is reaches the sentinel.
	Err error
}

// Error returns a message naming the operation, the driver and the underlying
// cause. It never includes a key or a value.
func (e *OpError) Error() string {
	var b []byte
	b = append(b, "iqkvs: "...)
	if e.Driver != "" {
		b = append(b, e.Driver...)
		b = append(b, ": "...)
	}
	b = append(b, e.Operation.String()...)
	if e.Kind != KindUnknown {
		b = append(b, ": "...)
		b = append(b, e.Kind.String()...)
	}
	if e.Ambiguous {
		b = append(b, " (ambiguous: the write may have been applied)"...)
	}
	if e.Err != nil {
		b = append(b, ": "...)
		b = append(b, e.Err.Error()...)
	}
	return string(b)
}

// Unwrap returns the underlying error.
func (e *OpError) Unwrap() error { return e.Err }

// BatchError reports a batch in which some items failed.
//
// It names the failing positions rather than the failing keys, so that the
// error can be logged without disclosing data.
type BatchError struct {
	// Indexes are the positions in the input that failed.
	Indexes []int
	// Partial is true when at least one item succeeded. A caller that retries
	// the whole batch after a partial failure repeats the successful items too,
	// which is safe only if they are idempotent.
	Partial bool
	// Err is the first or representative failure.
	Err error
}

// Error returns a message naming how many items failed and whether the batch
// was partially applied.
func (e *BatchError) Error() string {
	var b []byte
	b = append(b, "iqkvs: batch failed for "...)
	b = append(b, itoa(uint64(len(e.Indexes)))...)
	b = append(b, " item(s)"...)
	if e.Partial {
		b = append(b, " (partially applied)"...)
	}
	if e.Err != nil {
		b = append(b, ": "...)
		b = append(b, e.Err.Error()...)
	}
	return string(b)
}

// Unwrap returns the underlying error.
func (e *BatchError) Unwrap() error { return e.Err }

// opErrorOf finds the *OpError in a chain, without allocating.
//
// errors.As would be the obvious way to write this, and it costs one allocation
// per call because the target escapes through an interface. Middleware
// classifies every failure it sees, so that allocation lands on the error path
// of a system that is, by definition, already having a bad time. A type
// assertion against a concrete type does not allocate, so the unwrapping is
// done by hand.
func opErrorOf(err error) *OpError {
	for err != nil {
		//nolint:errorlint // deliberate: errors.As allocates, and this walks the same chain
		if e, ok := err.(*OpError); ok {
			return e
		}
		switch x := err.(type) { //nolint:errorlint // as above
		case interface{ Unwrap() error }:
			err = x.Unwrap()
		case interface{ Unwrap() []error }:
			// A joined error has several branches; take the first that carries
			// a classification.
			for _, branch := range x.Unwrap() {
				if e := opErrorOf(branch); e != nil {
					return e
				}
			}
			return nil
		default:
			return nil
		}
	}
	return nil
}

// IsRetryable reports whether retrying err could succeed.
//
// It is false for an ambiguous write. That is deliberate: such an operation may
// have been applied, and retrying it would repeat the effect. A caller who
// knows the operation is idempotent may retry anyway, having decided so
// explicitly.
func IsRetryable(err error) bool {
	e := opErrorOf(err)
	if e == nil {
		return false
	}
	switch e.Retry {
	case RetryImmediate, RetryBackoff:
		return !e.Ambiguous
	case RetryNever, RetryUnsafe:
		return false
	default:
		return false
	}
}

// IsAmbiguous reports whether err came from a write that may have been applied.
//
// Callers that must not duplicate an effect check this before deciding what to
// do, typically by reading the key back or by relying on an idempotency
// mechanism of their own.
func IsAmbiguous(err error) bool {
	e := opErrorOf(err)
	return e != nil && e.Ambiguous
}

// wrapf attaches a short explanation to a sentinel, keeping the sentinel
// reachable through errors.Is. The message never contains a key or a value.
func wrapf(sentinel error, msg string) error {
	return &wrappedError{msg: msg, err: sentinel}
}

type wrappedError struct {
	msg string
	err error
}

func (e *wrappedError) Error() string { return e.msg + ": " + e.err.Error() }
func (e *wrappedError) Unwrap() error { return e.err }

// itoa formats a small unsigned integer without importing strconv, which keeps
// the error paths free of a dependency on formatting machinery.
func itoa(v uint64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}
