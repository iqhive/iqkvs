package redis

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// CASMode names one of the five ways Redis affords a compare-and-swap.
//
// Redis has no single command that replaces a value only if nobody changed it,
// so a driver that offers one has chosen how to build it, and the choice is
// visible to the caller: it decides what is stored, how many round trips a swap
// costs, which servers it runs on and which other capabilities survive. That is
// why it is a mode a caller selects rather than an implementation detail, and
// why criterion 34 compares the five rather than picking one here.
type CASMode uint8

// The five candidates of criterion 34.
const (
	// CASOff is no compare-and-swap at all, which is the store [Open] returns.
	CASOff CASMode = iota

	// CASEnvelope is a Lua script over the value envelope, which carries the
	// version in the value itself.
	//
	// It costs one round trip and no extra key, and it changes what is stored:
	// a value written this way is not one a plain GET reads, and INCRBY cannot
	// be applied to it. That is why a versioned store in this mode does not
	// advertise the counter.
	CASEnvelope

	// CASSidecar is a Lua script over a version key beside each value.
	//
	// The value is stored exactly as the caller gave it, so anything else
	// reading the key sees what it expects. What it costs is the second key,
	// which doubles the number of keys, has to be expired with the value and
	// is counted by DBSIZE, so a versioned store in this mode does not
	// advertise the count or the size.
	CASSidecar

	// CASFunction is the sidecar algorithm delivered as a Redis Function.
	//
	// It costs one round trip like the script and needs a deployment step: the
	// library is loaded by an operator, because loading it from a constructor
	// is provisioning and the read-only diagnostics rule forbids that. A store in this mode
	// refuses to open where the probe did not find the library.
	CASFunction

	// CASTransaction is WATCH, MULTI and EXEC, which needs no scripting and
	// runs on every server.
	//
	// It costs several round trips, a bounded retry loop and one connection
	// pinned for the length of the attempt, and it cannot span hash slots.
	CASTransaction

	// CASNative is the server's own value comparison, which exposes no
	// version.
	//
	// It is the modifier that makes SET conditional on the value already
	// there. A store in this mode has value comparison and no version token at
	// all, and it refuses to open against a server whose own command
	// documentation does not name the modifier.
	CASNative
)

// String returns the mode's name, which is what the descriptor, the mapping
// document and the benchmark identify a strategy by.
func (m CASMode) String() string {
	switch m {
	case CASOff:
		return "off"
	case CASEnvelope:
		return "envelope"
	case CASSidecar:
		return "sidecar"
	case CASFunction:
		return "function"
	case CASTransaction:
		return "transaction"
	case CASNative:
		return "native"
	default:
		return "cas-mode(" + itoa(uint64(m)) + ")"
	}
}

// itoa renders a small unsigned number without importing a formatter into a
// String method that must never allocate more than the string it returns.
func itoa(v uint64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	at := len(buf)
	for v > 0 {
		at--
		buf[at] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[at:])
}

// CASModes are the five candidates, in the order criterion 34 lists them.
//
// It is a function rather than a table because a package-level table is
// prohibited here, and it exists so that the conformance run, the contention
// generator and the benchmark drive the same five rather than three lists that
// drift apart.
func CASModes() []CASMode {
	return []CASMode{CASEnvelope, CASSidecar, CASFunction, CASTransaction, CASNative}
}

// WithCAS selects the compare-and-swap strategy [OpenCAS] builds.
//
// It has no effect on [Open], which returns a store with no compare-and-swap
// at all: the strategies change what is stored and which capabilities survive,
// so a caller asks for one by opening a different store rather than by setting
// a flag on this one.
func WithCAS(mode CASMode) Option { return func(c *Config) { c.CAS = mode } }

// WithVersioning asks for a version token, which is what turns a
// value-conditioned swap into a version-conditioned one.
//
// It is opt-in because keeping a version is what changes the representation: in
// the envelope mode the version travels inside the value, and in the other
// modes it is a second key. A caller who only needs to replace a value they
// have just read does not pay for either.
func WithVersioning() Option { return func(c *Config) { c.Versioning = true } }

// CASStore is a store whose compare-and-swap is one of criterion 34's five strategies.
//
// What it implements beyond this interface depends on the strategy, and is the
// point rather than an inconvenience: a mode that exposes no version has no
// version methods at all rather than methods that always fail, so a caller's
// type assertion is the truth. [iqkvs.CompareAndSwapper] and
// [iqkvs.VersionedReader] are present when the configuration asked for
// versioning and the mode can give it.
type CASStore interface {
	iqkvs.ManagedStore
	iqkvs.Inspector
	iqkvs.ValueCompareAndSwapper

	// Mode names which of the five strategies this store uses.
	Mode() CASMode

	// Client returns the rueidis client, which is the escape hatch section 6
	// requires. A write made through it does not go through the strategy, so
	// in a mode that keeps a version the version is not maintained for it.
	Client() rueidis.Client

	// Metrics reports what the strategy has cost so far, which is what Redis compare-and-swap
	// records beside throughput.
	Metrics() CASMetrics
}

// CASMetrics are what one strategy has cost since the store was opened.
//
// They are counted at the seam this driver owns rather than read from the
// server, because the comparison criterion 34 makes is between strategies rather than
// between deployments: round trips and stored bytes are what a strategy
// chooses, and a server's own counters would mix in everything else on it.
type CASMetrics struct {
	// RoundTrips is how many times the store waited for the server. A
	// pipelined batch that is sent and awaited once counts once, because that
	// is what the caller waits for.
	//
	// It counts the single-key and batch operations, which are what a
	// compare-and-swap is built from and what criterion 34 is about. An
	// enumeration is not counted: it is a walk whose length is the keyspace's
	// rather than the strategy's, and adding it would make the figure move
	// with what else the caller did.
	RoundTrips int64
	// ScriptReloads is how many times the server answered that it did not have
	// the script, so the source had to be sent again. It is the script cache
	// behaviour the criterion asks for, and it is zero on a warm server.
	ScriptReloads int64
	// Retries is how many attempts the strategy made beyond the first, which
	// only the transaction mode can produce.
	Retries int64
	// StoredBytes is the number of bytes this strategy has asked the server to
	// hold for the values written through it, and ValueBytes is what the
	// caller asked to store. The difference is the storage overhead, which
	// the envelope pays in the value and the sidecar pays in a second key.
	StoredBytes int64
	// ValueBytes is what the caller asked to store, in the same writes.
	ValueBytes int64
	// Writes is how many values those two counts are spread over, so that a
	// report can state the overhead per value rather than a total that grows
	// with the length of the run.
	Writes int64
}

// casCounters is the live form of [CASMetrics], shared by every store shape
// over one strategy.
type casCounters struct {
	roundTrips    atomic.Int64
	scriptReloads atomic.Int64
	retries       atomic.Int64
	storedBytes   atomic.Int64
	valueBytes    atomic.Int64
	writes        atomic.Int64
}

// snapshot reads the counters. It is not a consistent cut across all five, and
// does not need to be: each is reported on its own.
func (c *casCounters) snapshot() CASMetrics {
	return CASMetrics{
		RoundTrips:    c.roundTrips.Load(),
		ScriptReloads: c.scriptReloads.Load(),
		Retries:       c.retries.Load(),
		StoredBytes:   c.storedBytes.Load(),
		ValueBytes:    c.valueBytes.Load(),
		Writes:        c.writes.Load(),
	}
}

// trip records one wait on the server.
func (c *casCounters) trip() { c.roundTrips.Add(1) }

// stored records the bytes one write asked the server to hold.
func (c *casCounters) stored(value, overhead int) {
	c.valueBytes.Add(int64(value))
	c.storedBytes.Add(int64(value + overhead))
	c.writes.Add(1)
}

// OpenCAS opens a store whose compare-and-swap strategy is the one [WithCAS]
// names.
//
// It owns the client it builds, exactly as [Open] does, and closing the store
// closes it. The store it returns is not a [Store]: the strategies change what
// is stored and which capabilities survive, so what comes back implements the
// portable interfaces the strategy can honour and no others.
//
// It returns an error rather than a store with a disappointed capability where
// the backend cannot run the strategy: the function mode needs a library an
// operator loaded, and the native mode needs a server whose SET has the
// comparison modifier, and both are read by the probe rather than assumed.
func OpenCAS(ctx context.Context, cfg Config, opts ...Option) (CASStore, error) {
	store, err := Open(ctx, cfg, opts...)
	if err != nil {
		return nil, err
	}
	cas, err := casStoreFor(store)
	if err != nil {
		// The client was built here, so it is released here. A caller who has
		// an error and a store to close has been handed a leak.
		_ = store.Close()
		return nil, err
	}
	return cas, nil
}

// NewCAS builds a compare-and-swap store over a client the caller created and
// still owns.
//
// Probing is off by default over a borrowed client, and the function and native
// modes are refused without it, because both are claims about the server that
// this driver will not make from a default. [WithProbe] asks for the
// diagnostics anyway.
func NewCAS(ctx context.Context, client rueidis.Client, cfg Config, opts ...Option) (CASStore, error) {
	store, err := New(ctx, client, cfg, opts...)
	if err != nil {
		return nil, err
	}
	cas, err := casStoreFor(store)
	if err != nil {
		// The client is the caller's, and Close releases only what was owned,
		// so this closes the store and leaves their client open.
		_ = store.Close()
		return nil, err
	}
	return cas, nil
}

// casStoreFor builds the store shape the configuration's strategy affords.
//
// The three shapes are three Go types rather than one type with methods that
// sometimes refuse, which is the explicit-capability rule: a caller who asserts
// [iqkvs.CompareAndSwapper] against a store that exposes no version gets a
// failed assertion rather than a method that fails at the worst moment.
func casStoreFor(s *Store) (CASStore, error) {
	strategy, err := newCASStrategy(s)
	if err != nil {
		return nil, err
	}
	base := casBase{base: s, strategy: strategy, counters: strategy.counters()}
	base.desc = base.describe()

	switch {
	case !strategy.versioned():
		return &casValueStore{base}, nil
	case strategy.reserves():
		return &casSidecarStore{base}, nil
	default:
		return &casEnvelopeStore{base}, nil
	}
}

// casValueStore is the shape of a store that compares values and exposes no
// version.
//
// It stores exactly what the store from [Open] stores, so everything that store
// can do it can do: the count, the size and the counter are all here, and the
// one thing it adds is the value-conditioned swap.
type casValueStore struct{ casBase }

// Len returns the number of keys in the database, which this mode does not
// change.
func (c *casValueStore) Len(ctx context.Context) (int64, error) { return c.base.Len(ctx) }

// Bytes reports the documented unknown, as the underlying store does.
func (c *casValueStore) Bytes(ctx context.Context) (int64, error) { return c.base.Bytes(ctx) }

// Increment adds delta to the counter under key.
//
// It is here rather than in [casBase] because it is exactly the capability a
// versioned store cannot keep: this mode writes what the caller gave and keeps
// no version, so INCRBY is still the server's own arithmetic.
func (c *casValueStore) Increment(ctx context.Context, key string, delta int64, ttl time.Duration) (int64, error) {
	return c.base.Increment(ctx, key, delta, ttl)
}

// casEnvelopeStore is the shape of a versioned store that carries the version
// in the value.
//
// The count and the size are the database's and are unaffected by the envelope,
// so both stay. The counter does not: INCRBY against an enveloped value is a
// type error, and a counter carried through a script would be Lua arithmetic
// rather than the server's.
type casEnvelopeStore struct{ casBase }

// Len returns the number of keys in the database. The envelope adds no keys.
func (c *casEnvelopeStore) Len(ctx context.Context) (int64, error) { return c.base.Len(ctx) }

// Bytes reports the documented unknown, as the underlying store does.
func (c *casEnvelopeStore) Bytes(ctx context.Context) (int64, error) { return c.base.Bytes(ctx) }

// GetVersioned returns the value under key with the version it is at.
func (c *casEnvelopeStore) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	return c.getVersioned(ctx, key)
}

// CompareAndSwap replaces the value under key if its version is still expected.
func (c *casEnvelopeStore) CompareAndSwap(
	ctx context.Context, key string, expected iqkvs.Version, replacement []byte, o iqkvs.WriteOptions,
) (bool, iqkvs.Version, error) {
	return c.compareAndSwap(ctx, key, expected, replacement, o)
}

// CompareAndDelete removes key if its version is still expected.
func (c *casEnvelopeStore) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	return c.compareAndDelete(ctx, key, expected)
}

// Revision returns the key's version as the increasing integer it is.
func (c *casEnvelopeStore) Revision(ctx context.Context, key string) (uint64, bool, error) {
	return c.revision(ctx, key)
}

// casSidecarStore is the shape of a versioned store that keeps the version in a
// second key.
//
// It has no count and no size, and the reason is the second key: DBSIZE counts
// every key in the database, including the ones this strategy writes, so a
// count taken here would be the strategy's bookkeeping added to the caller's
// data. Reporting that as the number of keys would be wrong rather than
// approximate, and the descriptor drops the capability instead.
type casSidecarStore struct{ casBase }

// GetVersioned returns the value under key with the version it is at.
func (c *casSidecarStore) GetVersioned(ctx context.Context, key string) (iqkvs.VersionedValue, bool, error) {
	return c.getVersioned(ctx, key)
}

// CompareAndSwap replaces the value under key if its version is still expected.
func (c *casSidecarStore) CompareAndSwap(
	ctx context.Context, key string, expected iqkvs.Version, replacement []byte, o iqkvs.WriteOptions,
) (bool, iqkvs.Version, error) {
	return c.compareAndSwap(ctx, key, expected, replacement, o)
}

// CompareAndDelete removes key if its version is still expected.
func (c *casSidecarStore) CompareAndDelete(ctx context.Context, key string, expected iqkvs.Version) (bool, error) {
	return c.compareAndDelete(ctx, key, expected)
}

// Revision returns the key's version as the increasing integer it is.
func (c *casSidecarStore) Revision(ctx context.Context, key string) (uint64, bool, error) {
	return c.revision(ctx, key)
}

// The three shapes are stores, and each claims exactly the interfaces its
// strategy can honour. A line removed from here is a capability that stops
// being advertised, which is the only way to drop one: the descriptor is built
// from the same facts.
var (
	_ CASStore                = (*casValueStore)(nil)
	_ CASStore                = (*casEnvelopeStore)(nil)
	_ CASStore                = (*casSidecarStore)(nil)
	_ iqkvs.Sizer             = (*casValueStore)(nil)
	_ iqkvs.Counter           = (*casValueStore)(nil)
	_ iqkvs.Sizer             = (*casEnvelopeStore)(nil)
	_ iqkvs.CompareAndSwapper = (*casEnvelopeStore)(nil)
	_ iqkvs.VersionedReader   = (*casEnvelopeStore)(nil)
	_ iqkvs.CompareAndSwapper = (*casSidecarStore)(nil)
	_ iqkvs.VersionedReader   = (*casSidecarStore)(nil)
	_ iqkvs.NumericVersion    = (*casEnvelopeStore)(nil)
	_ iqkvs.NumericVersion    = (*casSidecarStore)(nil)
	_ driverutil.EscapeHatch  = (*casValueStore)(nil)
	_ driverutil.EscapeHatch  = (*casEnvelopeStore)(nil)
	_ driverutil.EscapeHatch  = (*casSidecarStore)(nil)
)
