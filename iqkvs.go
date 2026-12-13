package iqkvs

import (
	"context"
	"io"
	"iter"
	"time"
)

// Reader reads a value by key.
type Reader interface {
	// Get returns the value stored under key.
	//
	// A missing key is reported by found, not by err. That is the single most
	// consequential choice in this interface: a miss is an ordinary outcome,
	// and conflating it with a failure is how callers end up retrying,
	// alerting on, or logging the normal case. When err is non-nil, found is
	// false and value is nil.
	//
	// The returned bytes belong to the caller and may be modified. Stores that
	// can return a value without copying offer that separately, under names
	// that say so, because the saving comes with an obligation.
	Get(ctx context.Context, key string) (value []byte, found bool, err error)
}

// Writer stores a value.
type Writer interface {
	// Set stores value under key, without an expiry.
	//
	// If the key had an expiry, this removes it. A write that means "keep the
	// existing expiry" is a different operation, and asking for it explicitly
	// is what stops a routine update from silently making a temporary key
	// permanent.
	//
	// The store copies or fully consumes value before returning; modifying the
	// slice afterwards does not affect what was stored.
	Set(ctx context.Context, key string, value []byte) error
}

// Deleter removes a key.
type Deleter interface {
	// Delete removes key. Deleting a key that is not present is not an error:
	// the caller's intent, that the key should not exist, is satisfied either
	// way.
	Delete(ctx context.Context, key string) error
}

// Store is the portable interface every backend implements. It is deliberately
// three methods: anything larger cannot be implemented faithfully by every
// backend, and anything a backend cannot do faithfully does not belong here.
//
// Everything beyond these three is an optional interface. A store implements
// exactly what it can honour, publishes that in its descriptor, and returns
// [ErrUnsupported] for nothing it advertises.
type Store interface {
	Reader
	Writer
	Deleter
}

// ManagedStore is a store that owns resources.
//
// Close is not on [Store] because most stores own nothing, and putting it there
// would make every fake, wrapper and test double implement a method with
// nothing to do. Stores that hold connections, files or goroutines implement
// this, and [Close] closes a store when it can.
type ManagedStore interface {
	Store

	// Close releases the store's resources. It is idempotent, safe to call
	// concurrently, never deadlocks, stops any goroutines the store started,
	// and closes only clients the store owns rather than ones it borrowed.
	// Operations after Close return [ErrClosed].
	Close() error
}

// AppendReader reads a value into a caller-supplied buffer.
//
// This is the allocation-aware read: with a buffer pool, reading a value costs
// nothing per operation.
type AppendReader interface {
	// Append appends the value stored under key to dst and returns the result.
	// It allocates only when dst lacks the capacity. The result belongs to the
	// caller.
	Append(ctx context.Context, key string, dst []byte) (out []byte, found bool, err error)
}

// ImmutableReader reads a value as a string.
//
// Where the store holds values immutably, the result can alias stored memory
// and cost nothing to produce.
type ImmutableReader interface {
	// GetString returns the value stored under key as a string.
	//
	// Retention hazard: a zero-copy result keeps the backing memory alive. With
	// arena or struct-of-arrays layouts a 20-byte value may pin a
	// multi-megabyte arena or a whole superseded table for as long as the
	// result is referenced. Copy (Get/Append) before long-term storage.
	GetString(ctx context.Context, key string) (value string, found bool, err error)
}

// StringWriter stores a value given as a string, so that a caller holding a
// string need not convert it.
type StringWriter interface {
	// SetString stores value under key, without an expiry.
	SetString(ctx context.Context, key, value string) error
}

// Viewer examines a value without copying it.
//
// This is the zero-copy read that carries no retention hazard: the borrow ends
// when the callback returns, so nothing outlives the call, and it needs no
// unsafe code. Its cost is one indirect call.
type Viewer interface {
	// View calls fn with the value stored under key, if present.
	//
	// The slice passed to fn is borrowed for the duration of the call only. fn
	// must not retain it and must not modify it; either would corrupt the store
	// or produce a value that changes underneath its holder. Copy what is
	// needed before returning.
	//
	// If fn returns an error, View returns it unchanged.
	View(ctx context.Context, key string, fn func(value []byte) error) (found bool, err error)
}

// TTLWriter stores a value with an expiry.
type TTLWriter interface {
	// SetTTL stores value under key and sets its expiry.
	//
	// ttl must be strictly positive: zero is [ErrInvalidTTL], not "no expiry".
	// Backends disagreed about what zero meant, and the disagreement was
	// silent, so this interface refuses it.
	//
	// The expiry is rounded up to the store's declared resolution, never down,
	// and a key never disappears before the caller asked; see
	// [TTLDescriptor.Resolution]. It begins when the backend accepts the
	// write, not when the call was made.
	SetTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error
}

// Toucher extends a key's expiry without rewriting its value.
type Toucher interface {
	// Touch sets a new expiry on an existing key. ttl must be strictly
	// positive. A missing key reports found false, not an error.
	Touch(ctx context.Context, key string, ttl time.Duration) (found bool, err error)
}

// Persister removes a key's expiry.
type Persister interface {
	// Persist removes the expiry from key, making it permanent. A missing key
	// reports found false, not an error.
	Persist(ctx context.Context, key string) (found bool, err error)
}

// GetToucher reads a value and extends its expiry in one operation, saving a
// round trip for the session-refresh pattern.
type GetToucher interface {
	// GetAndTouch returns the value stored under key and sets a new expiry on
	// it. ttl must be strictly positive.
	GetAndTouch(ctx context.Context, key string, ttl time.Duration) (value []byte, found bool, err error)
}

// ExpirationState says whether a key exists and whether it expires.
type ExpirationState uint8

// The expiration states. These replace the convention of encoding "missing"
// and "no expiry" as negative durations, which was compact, undiscoverable,
// and different on every backend.
const (
	// ExpirationMissing means the key does not exist.
	ExpirationMissing ExpirationState = iota
	// ExpirationPersistent means the key exists and has no expiry.
	ExpirationPersistent
	// ExpirationScheduled means the key exists and will expire.
	ExpirationScheduled
)

// String returns the state's name.
func (e ExpirationState) String() string {
	switch e {
	case ExpirationPersistent:
		return "persistent"
	case ExpirationScheduled:
		return "scheduled"
	case ExpirationMissing:
		return "missing"
	default:
		return "expiration-state(" + itoa(uint64(e)) + ")"
	}
}

// ExpirationInfo describes when a key expires.
type ExpirationInfo struct {
	// State says whether the key exists and whether it expires.
	State ExpirationState
	// Remaining is the time until expiry, when State is ExpirationScheduled.
	Remaining time.Duration
	// ExpiresAt is the moment of expiry, when the store can report one.
	ExpiresAt time.Time
	// Precision is how accurate Remaining and ExpiresAt are. A backend that
	// stores expiries in seconds cannot report milliseconds, and saying so is
	// more useful than implying a precision that does not exist.
	Precision time.Duration
}

// ExpirationReader reports when a key expires.
type ExpirationReader interface {
	// Expiration returns the expiry state of key. A missing key is reported
	// through the state, not as an error.
	Expiration(ctx context.Context, key string) (ExpirationInfo, error)
}

// ConditionalWriter writes only when a condition on the key's existence holds.
//
// The condition and the write are one indivisible operation. A store that
// cannot do that does not implement this interface, because a read followed by
// a write is not the same thing and the difference only shows up under
// concurrency.
type ConditionalWriter interface {
	// Create stores value under key only if the key does not exist.
	// A false condition returns (false, nil): the condition not holding is an
	// outcome, not a failure.
	Create(ctx context.Context, key string, value []byte, o WriteOptions) (created bool, err error)

	// Replace stores value under key only if the key already exists.
	// A false condition returns (false, nil).
	Replace(ctx context.Context, key string, value []byte, o WriteOptions) (replaced bool, err error)
}

// VersionedReader reads a value together with a token identifying its version.
type VersionedReader interface {
	// GetVersioned returns the value stored under key with its version.
	GetVersioned(ctx context.Context, key string) (VersionedValue, bool, error)
}

// CompareAndSwapper writes only if the key still holds the version the caller
// saw, which is how a read-modify-write is made safe without a lock.
type CompareAndSwapper interface {
	// CompareAndSwap replaces the value under key if its current version equals
	// expected. It returns whether the swap happened and, if it did, the new
	// version, so that a caller looping over a value need not read it back.
	//
	// A version from another store or another driver is [ErrInvalidVersion],
	// not a silent failure to match.
	CompareAndSwap(ctx context.Context, key string, expected Version, replacement []byte, o WriteOptions) (swapped bool, next Version, err error)

	// CompareAndDelete removes key if its current version equals expected.
	CompareAndDelete(ctx context.Context, key string, expected Version) (deleted bool, err error)
}

// ValueCompareAndSwapper writes only if the key still holds a given value.
//
// It exists separately because some backends compare values natively but expose
// no version token, and because a caller who already knows the current value
// should not have to read it again to obtain one.
type ValueCompareAndSwapper interface {
	// CompareAndSwapValue replaces the value under key if the current value
	// equals old. An absent key does not match any old value, including an
	// empty one.
	CompareAndSwapValue(ctx context.Context, key string, old, replacement []byte, o WriteOptions) (swapped bool, err error)
}

// NumericVersion is implemented by stores whose versions really are increasing
// integers, so that a caller can compare them without decoding an opaque token
// and without the allocation a token costs.
type NumericVersion interface {
	// Revision returns the current revision of key. Revisions increase with
	// every change to that key; nothing is implied about revisions of different
	// keys.
	Revision(ctx context.Context, key string) (revision uint64, found bool, err error)
}

// BatchReader reads several keys in one operation.
type BatchReader interface {
	// GetMany reads keys and appends one result per key to dst, in the order
	// the keys were given, including duplicates.
	//
	// The dst parameter exists so that a caller with a reusable buffer performs
	// no allocation per batch. Passing nil is fine.
	//
	// A per-key failure appears in that key's result rather than failing the
	// batch. The returned error covers failures of the batch as a whole.
	GetMany(ctx context.Context, keys []string, dst []GetResult) ([]GetResult, error)
}

// BatchWriter writes or deletes several keys in one operation.
//
// The operations are not atomic with respect to each other unless the store
// also implements [AtomicBatcher]. Drivers may split a batch into several round
// trips, and document when they do.
type BatchWriter interface {
	// SetMany stores each item. A partial failure is reported through a
	// [BatchError] naming the failing positions.
	SetMany(ctx context.Context, items []SetItem) error

	// DeleteMany removes each key.
	DeleteMany(ctx context.Context, keys []string) error
}

// AtomicBatcher writes several keys indivisibly.
//
// A store implements this only when it can also roll back: partial application
// with an error is not atomicity. The scope within which atomicity holds is in
// the descriptor, since several backends offer it only within a partition.
type AtomicBatcher interface {
	// AtomicSetMany stores every item or none.
	AtomicSetMany(ctx context.Context, items []SetItem) error
	// AtomicDeleteMany removes every key or none.
	AtomicDeleteMany(ctx context.Context, keys []string) error
}

// Scanner enumerates keys, and optionally values, as a sequence.
//
// Scans are bounded by default: [ScanOptions] with a non-positive limit is an
// error unless the caller opts out explicitly. An unbounded scan over a
// production keyspace is one of the two easiest ways to take a system down with
// this library, and the other is an unbounded watch buffer.
type Scanner interface {
	// Scan yields entries matching o. Because a sequence cannot report an error
	// before iteration begins, an invalid option is yielded as the first and
	// only element with a non-nil error.
	Scan(ctx context.Context, o ScanOptions) iter.Seq2[ScanEntry, error]

	// Keys yields only the keys matching o, so that a caller who does not need
	// values does not pay for transferring them.
	Keys(ctx context.Context, o ScanOptions) iter.Seq2[string, error]
}

// Iterator is the cursor-shaped enumeration, for callers and backends that
// prefer it. Both styles ship because both have real users, and adapters
// convert between them.
type Iterator interface {
	// Next advances to the next entry, returning false when the enumeration
	// ends or fails. Check Err afterwards to tell those apart.
	Next(ctx context.Context) bool
	// Key returns the current key. Valid until the next call to Next.
	Key() string
	// Value returns the current value, which belongs to the caller.
	Value() []byte
	// Version returns the current entry's version, if the store has versions.
	Version() Version
	// Err returns the error that ended the enumeration, if any.
	Err() error
	// Close releases the iterator's resources. It is safe to call more than
	// once, and must be called even when the enumeration ran to completion.
	Close() error
}

// IteratorScanner creates iterators.
type IteratorScanner interface {
	// NewIterator returns an iterator over entries matching o. Unlike Scan, it
	// can report an invalid option immediately.
	NewIterator(ctx context.Context, o ScanOptions) (Iterator, error)
}

// Watcher observes changes as they happen.
//
// The tier in the descriptor says how much can be relied on, and the range is
// wide: a best-effort notification is a hint that something changed, while a
// revisioned one is a resumable record of what did. Treating the first as the
// second loses data silently.
type Watcher interface {
	// Watch yields events matching o until ctx is cancelled.
	//
	// A subscriber that falls behind loses its oldest events and receives one
	// [EventLagged] saying how many. A slow subscriber never blocks a writer:
	// the alternative, backpressure onto the write path, turns an observability
	// feature into an outage.
	Watch(ctx context.Context, o WatchOptions) iter.Seq2[Event, error]
}

// WatchStream is the channel-shaped subscription, for callers who want to
// select over it.
type WatchStream interface {
	// Events returns the channel of events. It is closed when the subscription
	// ends.
	Events() <-chan Event
	// Err returns the error that ended the subscription, if any. It is nil
	// while the subscription runs, is set by the time the channel closes, and
	// does not report Close as an error.
	Err() error
	// Close ends the subscription and releases its resources. It may be called
	// more than once, and from any goroutine.
	Close() error
}

// Exister tests whether a key is present.
//
// A driver implements this only when the backend can answer without
// transferring the value. Answering it with a discarded read is emulation, and
// emulation is the [emulate] wrapper's job, where it is recorded.
type Exister interface {
	// Exists reports whether key is present.
	Exists(ctx context.Context, key string) (bool, error)
}

// Counter atomically adds to an integer value.
type Counter interface {
	// Increment adds delta to the value under key and returns the result.
	//
	// A missing key starts at zero. Overflow returns [ErrOverflow] and, where
	// the backend can guarantee it, leaves the stored value unchanged. A value
	// that is not in the store's declared counter encoding returns
	// [ErrNotAnInteger] rather than being silently reset.
	//
	// ttl applies only when this call creates the key: zero leaves an existing
	// expiry alone, and a positive value sets an expiry on creation. Refreshing
	// an expiry on every increment is [Toucher.Touch], which is a different
	// intention and is spelled differently.
	Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error)
}

// Swapper replaces a value and returns the previous one atomically.
type Swapper interface {
	// Swap stores value under key and returns what was there before.
	Swap(ctx context.Context, key string, value []byte, o WriteOptions) (prev []byte, found bool, err error)
}

// Pinger checks that the backend is reachable now.
//
// It replaces the pattern of a boolean captured at construction, which reports
// whether the backend was reachable once, at a moment that has passed.
type Pinger interface {
	// Ping verifies that the backend responds. It never mutates data.
	Ping(ctx context.Context) error
}

// Sizer reports how much the store holds.
type Sizer interface {
	// Len returns the number of entries, or -1 if unknown. Whether it is exact
	// is in the descriptor: for several backends it is an estimate, and
	// treating an estimate as exact produces alerts that cannot be satisfied.
	Len(ctx context.Context) (int64, error)
	// Bytes returns the size in bytes, or -1 if unknown.
	Bytes(ctx context.Context) (int64, error)
}

// Clearer removes everything in this store's scope.
type Clearer interface {
	// Clear removes every entry this store is responsible for.
	//
	// A namespaced store clears only its own namespace. Nothing in this
	// repository flushes a shared backend on behalf of a caller who asked to
	// clear a prefix.
	Clear(ctx context.Context) error
}

// Flusher forces buffered writes to the durability the descriptor declares.
type Flusher interface {
	// Flush blocks until writes issued before the call have reached the
	// declared durability, or become visible for stores where durability does
	// not apply.
	Flush(ctx context.Context) error
}

// Statser reports the store's own statistics.
type Statser interface {
	// Stats returns a snapshot of the store's counters. Which fields are
	// populated depends on the store; read-side fields are zero when read
	// accounting is off, and zero there means unknown rather than none.
	Stats() Stats
}

// PrefixDeleter removes every key under a prefix in one operation.
//
// It exists so that a namespaced store can clear itself without enumerating,
// which for a large namespace is the difference between one request and
// millions.
type PrefixDeleter interface {
	// DeletePrefix removes every key beginning with prefix.
	DeletePrefix(ctx context.Context, prefix string) error
}

// PrefixCounter counts the keys under a prefix without enumerating them.
type PrefixCounter interface {
	// LenPrefix returns the number of keys beginning with prefix, or -1 if
	// unknown.
	LenPrefix(ctx context.Context, prefix string) (int64, error)
}

// Transactor groups operations with declared isolation.
//
// Most key-value backends have something called a transaction and almost none
// of them mean the same thing, so this interface is admitted only with fully
// specified semantics. A store that cannot honour all of them exposes its own
// transactions in its own package instead of approximating these.
type Transactor interface {
	// Txn runs fn within a transaction.
	//
	// fn may be called more than once: a conflict is retried optimistically,
	// bounded by [TxnOptions.MaxAttempts] and jittered. fn must therefore have
	// no side effects outside the [Tx] it is given. Anything else, including a
	// counter incremented in a closure, will be applied more than once.
	//
	// Isolation is declared in the descriptor. Starting a transaction inside
	// another is [ErrInvalidArgument]. Cancelling ctx before the commit aborts
	// and returns the context's error; after the commit it returns success,
	// because the work is done. A failed commit leaves no partial writes
	// visible. The Tx is confined to the goroutine that received it.
	Txn(ctx context.Context, fn func(Tx) error) error
}

// Tx is the handle inside a transaction.
//
// Its methods take no context: the transaction's context governs it, and
// passing a different one per operation would allow a caller to cancel half a
// transaction.
//
// It is [TypedTx] over bytes, so that a typed store of bytes, whose Txn hands
// its function a typed handle, is a [Transactor].
type Tx = TypedTx[[]byte]

// TypedTx is the handle inside a transaction, for values of type T.
//
// Its methods take no context: the transaction's context governs it, and
// passing a different one per operation would allow a caller to cancel half a
// transaction. Over bytes it is [Tx], the handle every store's Txn gives; a
// [TypedStore] gives it over its own value type, decoding on Get and encoding
// on Set.
type TypedTx[T any] interface {
	// Get returns the value under key, including anything this transaction has
	// already written to it.
	Get(key string) (value T, found bool, err error)
	// Set stores value under key within the transaction.
	Set(key string, value T, o WriteOptions) error
	// Delete removes key within the transaction.
	Delete(key string) error
}

// Imager writes the store's contents out and reads them back, so that a process
// restart does not have to rebuild what it already had.
//
// An image is a snapshot, not a journal: it records a moment, and the store's
// durability is unaffected by having taken one.
type Imager interface {
	// SaveImage writes a self-describing, versioned, checksummed image of a
	// consistent snapshot.
	SaveImage(ctx context.Context, w io.Writer) error
	// LoadImage replaces the store's contents with the image read from r, in
	// one publication. A corrupt image returns [ErrCorrupt] and leaves the
	// store unchanged. Watchers receive a reset event, since no sequence of
	// change notifications describes what happened.
	LoadImage(ctx context.Context, r io.Reader) error
}

// Unwrapper is implemented by wrappers, so that a caller can reach the store
// underneath.
//
// It is an escape hatch, and it escapes more than it looks: unwrapping a
// namespaced or encrypting store yields one without the namespace or the
// encryption, and writing through it produces data the wrapper's own reads will
// not find or cannot decode.
type Unwrapper interface {
	// Unwrap returns the store this one wraps.
	Unwrap() Store
}
