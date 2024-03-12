package iqkvs

import "time"

// WriteOptions carries the settings a conditional or returning write accepts.
//
// It is a struct passed by value rather than variadic functional options
// because it stays on the stack: an options slice would allocate on every call
// made through an interface, on a path where the whole operation is measured in
// nanoseconds.
type WriteOptions struct {
	// TTL sets an expiry on the written value. Zero means the value is
	// persistent, unless PreserveTTL is set. Negative is [ErrInvalidTTL].
	//
	// Zero means "persistent" here and is rejected on [TTLWriter.SetTTL],
	// because the two calls express different intentions: SetTTL exists to set
	// an expiry, so a zero there is a mistake, while a zero here is the common
	// case of a write that simply has no expiry.
	TTL time.Duration

	// PreserveTTL keeps the key's existing expiry rather than clearing it.
	// It is meaningful only when TTL is zero and the key already exists.
	//
	// Without it, an ordinary write clears an expiry. That is the safer
	// default: a value that was meant to be temporary becoming permanent is a
	// leak that surfaces months later, whereas an expiry cleared by accident
	// surfaces at once.
	PreserveTTL bool
}

// GetResult is one entry of a batch read. It carries a per-key error so that
// one failing key does not discard the other results.
//
// It is [TypedResult] over bytes. The two are one type rather than two with the
// same fields so that a typed store of bytes, whose batch read yields typed
// results, is a [BatchReader] and not merely something shaped like one.
type GetResult = TypedResult[[]byte]

// TypedResult is one entry of a batch read, for values of type T.
//
// It carries a per-key error so that one failing key does not discard the
// other results. Over bytes it is [GetResult], what every store's batch read
// returns; a [TypedStore] returns it over its own value type, decoded.
type TypedResult[T any] struct {
	// Key is the key this result is for, echoed back so that results can be
	// matched without relying on position.
	Key string
	// Value is the value read. It is the zero value, which for [GetResult] is
	// nil, when the key was absent or failed.
	Value T
	// Found reports whether the key was present.
	Found bool
	// Err is the error for this key alone, if any. A typed store reports a
	// value it cannot decode here, as corrupt data, and the rest of the batch
	// stands.
	Err error
}

// SetItem is one entry of a batch write.
//
// It is [TypedItem] over bytes, for the same reason [GetResult] is
// [TypedResult] over bytes: a typed store of bytes then takes the batch every
// other store takes.
type SetItem = TypedItem[[]byte]

// TypedItem is one entry of a batch write, for a value of type T.
//
// Over bytes it is [SetItem], what every store's batch write takes; a
// [TypedStore] takes it over its own value type and encodes each value.
type TypedItem[T any] struct {
	// Key is the key to write.
	Key string
	// Value is the value to store.
	Value T
	// TTL is the expiry for this item. Zero means persistent.
	TTL time.Duration
}

// ScanDirection selects the direction of an enumeration.
type ScanDirection uint8

// The scan directions.
const (
	// Forward enumerates in the store's declared order.
	Forward ScanDirection = iota
	// Reverse enumerates in the opposite order. It requires [CapOrderedScan];
	// a store without an order returns [ErrUnsupported] rather than silently
	// ignoring the request, because silently ignoring it produces results that
	// look right and are not.
	Reverse
)

// String returns the direction's name.
func (d ScanDirection) String() string {
	if d == Reverse {
		return "reverse"
	}
	return "forward"
}

// ScanOptions describes an enumeration.
//
// Scans are bounded by default. Limit must be positive unless Unbounded is set
// explicitly, because an unbounded scan over a production keyspace is one of
// the easiest ways to take a system down with a storage library, and the
// mistake is invisible in a test where the keyspace is small.
type ScanOptions struct {
	// Prefix restricts the enumeration to keys beginning with it.
	Prefix string
	// Start is an inclusive lower bound. It requires an ordered store.
	Start string
	// End is an exclusive upper bound. It requires an ordered store.
	End string

	// Limit is the maximum number of entries to yield. It must be positive
	// unless Unbounded is set.
	Limit int
	// Unbounded removes the limit. It is a documented anti-pattern in
	// production and exists so that the choice is deliberate and greppable.
	Unbounded bool

	// Values requests values as well as keys. Leaving it false lets a store
	// avoid transferring data the caller will discard.
	Values bool

	// Direction selects forward or reverse enumeration.
	Direction ScanDirection

	// Consistent requests an enumeration of a single point in time. It requires
	// [CapConsistentScan]; without it the call returns [ErrUnsupported] rather
	// than quietly giving a non-atomic answer to a question that asked for an
	// atomic one.
	Consistent bool

	// Dedup asks the store to suppress duplicate keys on backends whose cursors
	// may yield one twice. It costs memory proportional to the number of keys
	// seen, which the driver documents.
	Dedup bool

	// BatchSize is the number of entries fetched per round trip. It tunes the
	// enumeration; it does not bound the total, which is Limit's job.
	BatchSize int

	// Cursor resumes an interrupted enumeration on a store whose scans are
	// resumable. It is opaque and belongs to the store that produced it.
	Cursor string
}

// Validate reports whether the options are usable, without reference to a
// particular store.
//
// It exists so that every store rejects the same mistakes in the same way, and
// so that the bounded-by-default rule is enforced in one place rather than
// separately in each driver, where one of them would eventually forget.
func (o ScanOptions) Validate() error {
	if o.Limit <= 0 && !o.Unbounded {
		return newErr(OpScan, "", KindInvalid,
			wrapf(ErrInvalidArgument, "scan limit must be positive, or ScanOptions.Unbounded must be set explicitly"))
	}
	if o.Limit < 0 {
		return newErr(OpScan, "", KindInvalid,
			wrapf(ErrInvalidArgument, "scan limit must not be negative"))
	}
	if o.BatchSize < 0 {
		return newErr(OpScan, "", KindInvalid,
			wrapf(ErrInvalidArgument, "scan batch size must not be negative"))
	}
	if o.Start != "" && o.End != "" && o.Start > o.End {
		return newErr(OpScan, "", KindInvalid,
			wrapf(ErrInvalidArgument, "scan range start is after end"))
	}
	return nil
}

// WatchOptions describes a subscription to changes.
type WatchOptions struct {
	// Prefix restricts the subscription to keys beginning with it.
	Prefix string
	// Keys restricts the subscription to specific keys. When both Prefix and
	// Keys are set, an event must match both.
	Keys []string

	// FromVersion resumes from a version, on stores whose watches are
	// revisioned. A version the backend no longer retains yields an
	// [EventResyncRequired] rather than a silent gap.
	FromVersion Version

	// WithValues requests the new value with each event.
	WithValues bool
	// PrevValue requests the previous value with each event, where the store
	// can provide it.
	PrevValue bool

	// Buffer is the number of events held for this subscriber before the
	// oldest are dropped. Zero selects [DefaultWatchBuffer].
	//
	// The buffer is bounded on purpose. An unbounded one turns a slow consumer
	// into unbounded memory growth, and blocking the writer instead turns an
	// observability feature into an outage on the write path. Dropping the
	// oldest events and saying so is the only option that fails safely.
	Buffer int
}

// DefaultWatchBuffer is the number of pending events a subscriber holds when
// [WatchOptions.Buffer] is zero.
const DefaultWatchBuffer = 1024

// TxnOptions tunes transaction retries.
type TxnOptions struct {
	// MaxAttempts bounds how many times the transaction function may run.
	// Zero selects [DefaultTxnMaxAttempts]. The bound exists because an
	// unbounded optimistic retry under contention is an infinite loop that
	// looks like a hang.
	MaxAttempts int
}

// DefaultTxnMaxAttempts is the retry bound when [TxnOptions.MaxAttempts] is
// zero.
const DefaultTxnMaxAttempts = 8

// newErr builds an *OpError for a failure the core itself detects.
//
// The retry class follows from the kind rather than being passed separately:
// for the failures the core raises, the two are not independent, and letting a
// caller choose them apart is how an invalid argument acquires a retry class
// that tells middleware to try it again.
//
// Drivers do not use this. They classify the backend's own error through
// internal/driverutil, where the mapping is per-backend and much richer.
func newErr(op Operation, driver string, kind ErrorKind, err error) error {
	return &OpError{
		Operation: op,
		Driver:    driver,
		Kind:      kind,
		Retry:     retryForKind(kind),
		Err:       err,
	}
}

// retryForKind gives the retry class implied by an error kind.
func retryForKind(kind ErrorKind) RetryClass {
	switch kind {
	case KindNotAvailable, KindTimeout:
		return RetryBackoff
	case KindConflict, KindCapacity:
		return RetryImmediate
	case KindInvalid, KindUnsupported, KindCorrupt, KindClosed, KindInternal, KindUnknown:
		return RetryNever
	default:
		return RetryNever
	}
}
