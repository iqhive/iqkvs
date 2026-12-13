package legacy

import "time"

// DefaultScanLimit is how many keys StoragePrefixScan returns before it
// refuses.
//
// The incumbent had no limit: memory copied the whole key space and filtered
// it, and Redis ran KEYS, which blocks the server for the duration. A limit is
// the one place this adapter declines to preserve behaviour without an
// equivalent, because the behaviour it would preserve is an outage. Above the
// limit the scan returns [iqkvs.ErrBatchTooLarge] rather than logging a
// warning and continuing, because a warning is a thing nobody reads and a
// truncated key list is a wrong answer that looks like a right one.
const DefaultScanLimit = 10000

// DefaultReadyTTL is how long [Adapt] trusts a successful ping before it makes
// another one.
const DefaultReadyTTL = 5 * time.Second

// DefaultReadyTimeout bounds the ping Ready makes. The incumbent's Ready read
// a boolean and could not block; this one can reach the network, so it is
// given a deadline rather than the caller's patience.
const DefaultReadyTimeout = time.Second

// Option configures [Adapt].
type Option func(*config)

type config struct {
	miss           func() error
	redisMiss      bool
	atomicExpire   bool
	nativeCounters bool
	scanLimit      int
	readyTTL       time.Duration
	readyTimeout   time.Duration
	now            func() time.Time
}

func defaults() config {
	return config{
		miss:         func() error { return ErrNotFound },
		scanLimit:    DefaultScanLimit,
		readyTTL:     DefaultReadyTTL,
		readyTimeout: DefaultReadyTimeout,
		now:          time.Now,
	}
}

// WithMissError sets what StorageLoad returns for a key that is not there.
//
// This is the option the migration turns on, because it is the one thing an
// adapter cannot get right by itself. The incumbent's callers test a miss with
// apierror.Is404Error, and no error constructed outside apierror satisfies it,
// so an application that already imports apierror passes its own here:
//
//	legacy.WithMissError(func() error {
//	        return apierror.NewAPIDebug(nil, 404, "KVSMemory", "not found")
//	})
//
// and every call site it is migrating keeps the miss test it has.
//
// The function takes no arguments on purpose. The incumbent's own miss errors
// carry no key — every one of them is a fixed subsystem string and the words
// "not found" — and a callback handed the key is a key handed to whatever the
// application does with the error, which is usually to log it. Keys never
// appear in anything this repository emits, and an option that made it easy to
// break that would be this repository's fault rather than the caller's.
func WithMissError(f func() error) Option {
	return func(c *config) {
		if f != nil {
			c.miss = f
			c.redisMiss = false
		}
	}
}

// WithRedisMissSemantics makes an absent key behave the way KVSRedis behaved
// rather than the way KVSMemory and KVSBigTable behaved.
//
// The incumbent had three miss representations behind one interface, which is
// the defect this repository's (value, found, err) exists to remove, and an
// adapter has to pick one. The default is the memory and Bigtable shape, an
// error, because two backends of three used it and because a call site that
// tests err is the common one. A call site migrating off KVSRedis tests
// value == nil instead, and this is how it keeps doing that.
//
// It changes more than StorageLoad, because the backends differed in more than
// one place: with this set, StorageExpire on an absent key returns nil the way
// Redis's EXPIRE did, and StorageExpire with a non-positive number of seconds
// deletes the key the way Redis's EXPIRE did, rather than making it permanent
// the way go-cache did. One option selects one incumbent backend, because a
// mixture of two is a fourth behaviour nobody ever ran.
func WithRedisMissSemantics() Option {
	return func(c *config) {
		c.redisMiss = true
		c.miss = func() error { return nil }
	}
}

// WithAtomicExpire closes the window between a save and the expiry that
// follows it, by deferring the save until the adapter knows whether an expiry
// is coming.
//
// The incumbent had no way to write a value and its expiry in one operation,
// so every caller that wanted one wrote StorageSave followed by
// StorageExpire, and a crash or a reader between them saw a permanent key.
// This repository's [iqkvs.TTLWriter] does both in one call, and this option
// uses it: StorageSave records the write instead of performing it, and a
// StorageExpire for the same key immediately afterwards becomes one SetTTL.
//
// It is off by default because it changes when a write happens and when its
// error is reported. With it on, StorageSave returns nil without having
// written, and the error from that write is returned by whichever call flushes
// it: the next call on the adapter, of any kind. A save that is never followed
// by another call is never written. If a caller needs the flush without making
// another call, the value [Adapt] returns satisfies
//
//	interface{ FlushPendingSave() error }
//
// which performs it.
//
// Saves of one key are written in the order they were made, whichever calls
// write them. A save flushed while an earlier save of its key is still being
// written is written next by the call writing that one, which also returns its
// error, and a save replaced by a newer one while it waits is not written at
// all. StorageLoad and StorageExists answer for a key being written with the
// value saved, without waiting. StorageExpire, StorageDelete, StorageIncr and
// StorageDecr wait for that key's write, so a hook the store calls from inside
// a write must not use them on the key being written. StoragePrefixScan does
// not wait either, and can miss a key another goroutine is still writing.
//
// Nothing in the incumbent behaved this way, so nothing
// should turn this on without reading the register row for it.
func WithAtomicExpire() Option {
	return func(c *config) { c.atomicExpire = true }
}

// WithNativeCounters lets StorageIncr and StorageDecr through over a store
// whose counters are native, the way KVSBigTable's were.
//
// Without it the adapter refuses them over such a store, because the
// incumbent's memory and Redis backends kept a counter as decimal text and
// their callers increment values they saved as text (the register's Q-08),
// which a native counter cannot do. KVSBigTable was the exception: its
// StorageIncrX was Bigtable's own increment of an eight-byte big-endian
// integer (storage_bigtable.go:253-:254), and a value saved as text was not a
// counter there either. Migrating that representation requires opting into
// native counters; decimal-text callers must continue to be refused.
func WithNativeCounters() Option {
	return func(c *config) { c.nativeCounters = true }
}

// WithScanLimit sets how many keys StoragePrefixScan returns before it refuses
// with [iqkvs.ErrBatchTooLarge]. Zero restores the incumbent's behaviour, which
// was to return however many there were.
func WithScanLimit(n int) Option {
	return func(c *config) {
		if n >= 0 {
			c.scanLimit = n
		}
	}
}

// WithReadyTTL sets how long a successful ping is trusted. Zero means every
// call to Ready pings.
//
// The incumbent's Ready returned a boolean fixed at construction, so a backend
// that went away stayed ready for ever. This one pings, at most once per TTL,
// and a store with no [iqkvs.Pinger] reports ready always, which is the
// incumbent's behaviour and is the honest answer for an in-process store.
func WithReadyTTL(d time.Duration) Option {
	return func(c *config) {
		if d >= 0 {
			c.readyTTL = d
		}
	}
}

// WithReadyTimeout bounds the ping Ready makes. Zero means no deadline, which
// is what a caller wants only when the store is in this process.
func WithReadyTimeout(d time.Duration) Option {
	return func(c *config) {
		if d >= 0 {
			c.readyTimeout = d
		}
	}
}

// ImportOption configures [Import].
type ImportOption func(*importConfig)

type importConfig struct {
	isMiss  func(error) bool
	backend Backend
	name    string
}

func importDefaults() importConfig {
	return importConfig{
		isMiss:  IsIncumbentMiss,
		backend: BackendUnknown,
		name:    BackendUnknown.String(),
	}
}

// WithMissTest sets how [Import] tells an incumbent miss from an incumbent
// failure.
//
// It has to be settable because the incumbent answered the question three
// ways, and it has a usable default because two of the three can be recognised
// without importing anything: see [IsIncumbentMiss].
func WithMissTest(f func(error) bool) ImportOption {
	return func(c *importConfig) {
		if f != nil {
			c.isMiss = f
		}
	}
}

// WithIncumbentBackend says which of the incumbent's three implementations is
// underneath, so that the descriptor can answer the questions the interface
// cannot: whether reads may be stale, whether data outlives the process,
// whether entries are discarded, and whether an expiry works at all. See
// [Backend].
//
// It is not a hint. Naming KVSBigTable removes [iqkvs.CapTTL] from the
// descriptor, because that backend's StorageExpire fails for every key, and a
// caller that needs expiries is then refused by [iqkvs.Require] at startup
// rather than at the write.
func WithIncumbentBackend(b Backend) ImportOption {
	return func(c *importConfig) {
		c.backend = b
		c.name = b.String()
	}
}

// WithIncumbentName overrides the name the imported store's descriptor reports
// as its implementation, so that two stores of the same backend can be told
// apart in a log line or on a dashboard. It is never a location and never a
// credential.
func WithIncumbentName(name string) ImportOption {
	return func(c *importConfig) {
		if name != "" {
			c.name = name
		}
	}
}
