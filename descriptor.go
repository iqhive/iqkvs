package iqkvs

import (
	"maps"
	"strings"
	"time"
)

// Profile is a one-word summary of what kind of store this is. It is a
// convenience for choosing between stores, never a substitute for the
// descriptor's individual fields, which is where the actual guarantees live.
type Profile uint8

// The profiles, from the kind of store that promises least to the kind that
// promises most. A combination of stores is the kind its weakest member is, and
// [IntersectDescriptors] finds that by taking the smaller, so a profile added
// here goes where its promises put it.
const (
	// ProfileUnknown means the profile was not declared.
	ProfileUnknown Profile = iota
	// ProfileCache means values may disappear through intentional eviction.
	ProfileCache
	// ProfileVolatileKV means nothing is evicted, but the data does not outlive
	// the process or is otherwise not durable.
	ProfileVolatileKV
	// ProfileDurableKV means persistence is available and spontaneous logical
	// deletion is not expected.
	ProfileDurableKV
	// ProfileCoordinationKV means revisions, watches, leases and strong
	// consistency are central.
	ProfileCoordinationKV
)

// String returns the profile's name.
func (p Profile) String() string {
	switch p {
	case ProfileCache:
		return "cache"
	case ProfileVolatileKV:
		return "volatile-kv"
	case ProfileDurableKV:
		return "durable-kv"
	case ProfileCoordinationKV:
		return "coordination-kv"
	case ProfileUnknown:
		return "unknown"
	default:
		return "profile(" + itoa(uint64(p)) + ")"
	}
}

// Retention says whether the store may discard data on its own.
type Retention uint8

// The retention behaviours.
const (
	// RetentionUnknown means retention was not declared.
	RetentionUnknown Retention = iota
	// NoEviction means nothing is discarded except by expiry or by request.
	NoEviction
	// MayEvict means the store may discard entries to stay within a limit.
	MayEvict
	// RetentionBackendConfigured means the answer depends on server settings
	// this store did not read or could not read.
	RetentionBackendConfigured
)

// String returns the retention's name.
func (r Retention) String() string {
	switch r {
	case NoEviction:
		return "no-eviction"
	case MayEvict:
		return "may-evict"
	case RetentionBackendConfigured:
		return "backend-configured"
	case RetentionUnknown:
		return "unknown"
	default:
		return "retention(" + itoa(uint64(r)) + ")"
	}
}

// Durability says how far a write has travelled before it is reported
// successful.
type Durability uint8

// The durability levels, ordered from weakest to strongest.
const (
	// DurabilityUnknown means durability was not declared.
	DurabilityUnknown Durability = iota
	// Volatile means the data is lost when the process ends.
	Volatile
	// ProcessLocal means the data lives only in this process.
	ProcessLocal
	// OSBuffered means the data reached the operating system but may not have
	// reached the storage device.
	OSBuffered
	// Fsynced means the data was flushed to the storage device.
	Fsynced
	// Replicated means the data was accepted by more than one machine.
	Replicated
)

// String returns the durability's name.
func (d Durability) String() string {
	switch d {
	case Volatile:
		return "volatile"
	case ProcessLocal:
		return "process-local"
	case OSBuffered:
		return "os-buffered"
	case Fsynced:
		return "fsynced"
	case Replicated:
		return "replicated"
	case DurabilityUnknown:
		return "unknown"
	default:
		return "durability(" + itoa(uint64(d)) + ")"
	}
}

// WeakerDurability returns the weaker of two durability levels, for wrappers
// that combine stores.
func WeakerDurability(a, b Durability) Durability {
	if a == DurabilityUnknown || b == DurabilityUnknown {
		return DurabilityUnknown
	}
	if a < b {
		return a
	}
	return b
}

// Consistency says what a read may observe relative to writes elsewhere.
type Consistency uint8

// The consistency models, ordered from weakest to strongest.
const (
	// ConsistencyUnknown means consistency was not declared.
	ConsistencyUnknown Consistency = iota
	// Eventual means a read may observe a stale value.
	Eventual
	// Sequential means operations appear in a consistent order, which may not
	// match real time.
	Sequential
	// ProcessLinearizable means operations within this process appear to happen
	// instantaneously and in real-time order. It is the strongest guarantee an
	// in-process store can offer, and it says nothing about other processes.
	ProcessLinearizable
	// Linearizable means operations appear instantaneously and in real-time
	// order across every client.
	Linearizable
)

// String returns the consistency model's name.
func (c Consistency) String() string {
	switch c {
	case Eventual:
		return "eventual"
	case Sequential:
		return "sequential"
	case ProcessLinearizable:
		return "process-linearizable"
	case Linearizable:
		return "linearizable"
	case ConsistencyUnknown:
		return "unknown"
	default:
		return "consistency(" + itoa(uint64(c)) + ")"
	}
}

// WeakerConsistency returns the weaker of two models, for wrappers that combine
// stores.
func WeakerConsistency(a, b Consistency) Consistency {
	if a == ConsistencyUnknown || b == ConsistencyUnknown {
		return ConsistencyUnknown
	}
	if a < b {
		return a
	}
	return b
}

// Atomicity says how many keys one operation can change indivisibly.
type Atomicity uint8

// The atomicity scopes.
const (
	// AtomicityUnknown means atomicity was not declared.
	AtomicityUnknown Atomicity = iota
	// SingleKey means only one key changes indivisibly.
	SingleKey
	// MultiKeyScoped means several keys change indivisibly, provided they share
	// a scope the backend defines, such as a hash slot or a partition.
	MultiKeyScoped
	// MultiKey means several keys change indivisibly regardless of placement.
	MultiKey
)

// String returns the atomicity's name.
func (a Atomicity) String() string {
	switch a {
	case SingleKey:
		return "single-key"
	case MultiKeyScoped:
		return "multi-key-scoped"
	case MultiKey:
		return "multi-key"
	case AtomicityUnknown:
		return "unknown"
	default:
		return "atomicity(" + itoa(uint64(a)) + ")"
	}
}

// Ordering says whether enumeration follows a key order.
type Ordering uint8

// The orderings.
const (
	// OrderingUnknown means ordering was not declared.
	OrderingUnknown Ordering = iota
	// Unordered means enumeration order is arbitrary and may change between
	// calls.
	Unordered
	// Bytewise means keys are enumerated in lexicographic byte order.
	Bytewise
	// CustomOrder means a defined order that is not bytewise; the driver
	// documents it.
	CustomOrder
)

// String returns the ordering's name.
func (o Ordering) String() string {
	switch o {
	case Unordered:
		return "unordered"
	case Bytewise:
		return "bytewise"
	case CustomOrder:
		return "custom"
	case OrderingUnknown:
		return "unknown"
	default:
		return "ordering(" + itoa(uint64(o)) + ")"
	}
}

// ExpirationModel says how an expiry is enforced, which decides what a caller
// can rely on when a key's time is up.
type ExpirationModel uint8

// The expiration models.
const (
	// ExpirationUnsupported means the store has no expiry.
	ExpirationUnsupported ExpirationModel = iota
	// NativeExact means the backend expires keys itself, to the declared
	// precision.
	NativeExact
	// NativeCoarse means the backend expires keys itself, at a coarser
	// granularity than the caller asked for. Rounding is always up.
	NativeCoarse
	// LogicallyEnforced means the store filters expired entries on read; they
	// may occupy space until something reclaims them, and they may still appear
	// in an enumeration that does not filter.
	LogicallyEnforced
	// ApproximateExpiration means expiry happens near the requested time but
	// the exact moment is not guaranteed, typically because expiries are pooled.
	ApproximateExpiration
)

// String returns the expiration model's name.
func (e ExpirationModel) String() string {
	switch e {
	case NativeExact:
		return "native-exact"
	case NativeCoarse:
		return "native-coarse"
	case LogicallyEnforced:
		return "logically-enforced"
	case ApproximateExpiration:
		return "approximate"
	case ExpirationUnsupported:
		return "unsupported"
	default:
		return "expiration(" + itoa(uint64(e)) + ")"
	}
}

// CounterEncoding says how a counter is stored, which decides whether an
// ordinary read of a counter key is meaningful and whether counters written by
// one backend can be read by another.
type CounterEncoding uint8

// The counter encodings.
const (
	// CounterEncodingNone means the store has no counters.
	CounterEncodingNone CounterEncoding = iota
	// DecimalASCII is the portable encoding: the value in canonical decimal
	// text, as strconv would write it. An ordinary read returns text a caller
	// can parse, and counters are portable between backends that use it.
	DecimalASCII
	// CounterEncodingNative means the backend requires its own representation,
	// such as a big-endian 64-bit cell. Counters written this way are not
	// interchangeable with decimal ones, and moving them needs conversion by
	// something that knows they are counters.
	CounterEncodingNative
)

// String returns the counter encoding's name.
func (c CounterEncoding) String() string {
	switch c {
	case DecimalASCII:
		return "decimal-ascii"
	case CounterEncodingNative:
		return "native"
	case CounterEncodingNone:
		return "none"
	default:
		return "counter-encoding(" + itoa(uint64(c)) + ")"
	}
}

// TxnIsolation says what a transaction is protected from.
type TxnIsolation uint8

// The isolation levels.
const (
	// TxnNone means the store has no transactions.
	TxnNone TxnIsolation = iota
	// SnapshotRead means reads observe a consistent snapshot, but concurrent
	// writes to keys that were only read are not detected.
	SnapshotRead
	// Serializable means the outcome is equivalent to some serial order of the
	// transactions.
	Serializable
)

// String returns the isolation level's name.
func (t TxnIsolation) String() string {
	switch t {
	case SnapshotRead:
		return "snapshot-read"
	case Serializable:
		return "serializable"
	case TxnNone:
		return "none"
	default:
		return "isolation(" + itoa(uint64(t)) + ")"
	}
}

// WatchTier says how much a caller can rely on a change notification. The
// differences between these are large and are routinely papered over: a
// best-effort notification is not a change log, and treating it as one loses
// data silently.
type WatchTier uint8

// The watch tiers, ordered from weakest to strongest.
const (
	// WatchUnsupported means the store has no notifications.
	WatchUnsupported WatchTier = iota
	// WatchBestEffort means notifications may be lost, reordered across keys,
	// or duplicated. They are a hint that something changed, not a record of
	// what did.
	WatchBestEffort
	// WatchCompleteWhileConnected means no change is missed while the
	// subscription is live, but a disconnection loses whatever happened during
	// it.
	WatchCompleteWhileConnected
	// WatchResumable means a subscription can resume from where it stopped.
	WatchResumable
	// WatchRevisioned means every change carries a revision, and a subscription
	// can resume from any revision the backend still retains.
	WatchRevisioned
)

// String returns the watch tier's name.
func (w WatchTier) String() string {
	switch w {
	case WatchBestEffort:
		return "best-effort"
	case WatchCompleteWhileConnected:
		return "complete-while-connected"
	case WatchResumable:
		return "resumable"
	case WatchRevisioned:
		return "revisioned"
	case WatchUnsupported:
		return "unsupported"
	default:
		return "watch-tier(" + itoa(uint64(w)) + ")"
	}
}

// TTLDescriptor describes what expiries this store accepts and how precisely it
// honours them.
type TTLDescriptor struct {
	// Min is the shortest accepted expiry. Zero means no minimum.
	Min time.Duration
	// Max is the longest accepted expiry. Zero means no maximum.
	Max time.Duration
	// Resolution is the granularity of expiry. A requested expiry is rounded
	// up to a multiple of it, never down, and a key never disappears earlier
	// than the caller asked. The second is a promise of its own rather than a
	// result of the first: an expiry measured from a clock that lags is early
	// by the lag however it was rounded.
	Resolution time.Duration
}

// ScanDescriptor describes what an enumeration guarantees. Every field here is
// a way that scans differ between backends, and each one has caused a
// production surprise somewhere.
type ScanDescriptor struct {
	// Ordered means keys arrive in the order the descriptor's Ordering field
	// declares.
	Ordered bool
	// Snapshot means the enumeration observes one point in time: every
	// enumeration that asks for it with [ScanOptions.Consistent], and on a
	// store whose every walk is a snapshot, every enumeration. It agrees
	// with [CapConsistentScan].
	Snapshot bool
	// MayDuplicate means a key may be yielded more than once, typically because
	// the backend's cursor is not stable across concurrent changes.
	MayDuplicate bool
	// MayMiss means a key present throughout the enumeration may not be
	// yielded.
	MayMiss bool
	// Resumable means an interrupted enumeration can continue from a cursor.
	Resumable bool
	// ServerSide means filtering happens at the backend rather than by
	// fetching everything and discarding.
	ServerSide bool
}

// WatchDescriptor describes what change notifications carry and guarantee.
type WatchDescriptor struct {
	// Tier says how reliable notifications are.
	Tier WatchTier
	// ValueBearing means a notification carries the new value.
	ValueBearing bool
	// PrevBearing means a notification can carry the previous value.
	PrevBearing bool
	// SubjectToCompaction means history can be discarded by the backend, so a
	// resuming subscriber may be told to resynchronise rather than given the
	// changes it missed.
	SubjectToCompaction bool
}

// Limits describes the sizes this store accepts. They are published rather than
// discovered by trial, so that a caller can validate before doing work and a
// driver can reject before spending a round trip.
type Limits struct {
	// MaxKeyBytes is the longest accepted key. Zero means no known limit.
	MaxKeyBytes int
	// MaxValueBytes is the largest accepted value. Zero means no known limit.
	MaxValueBytes int
	// MaxBatchOps is the most operations in one batch. Zero means no known
	// limit.
	MaxBatchOps int
	// MaxBatchBytes is the largest total batch payload. Zero means no known
	// limit.
	MaxBatchBytes int
	// MaxTxnOps is the most operations in one transaction. Zero means no known
	// limit.
	MaxTxnOps int
	// MaxEntries is the most entries the store holds. Zero means no known
	// limit.
	MaxEntries int64
	// ConfigDependent is true when one or more limits depend on backend
	// configuration that was not read. A caller that must not exceed a limit
	// should treat unknown limits as unknown rather than as absent.
	ConfigDependent bool
}

// Descriptor is the full, honest description of a store.
//
// It is the answer to "what does this backend actually do", and it exists
// because the alternative is a portable interface that lies: every backend
// answering every call, with the differences hidden until one of them surfaces
// in production. Every field here is a difference that would otherwise be
// silent.
//
// A descriptor performs no input or output and does not change over a store's
// lifetime. Capabilities that depend on live backend configuration are settled
// once, by a bounded read-only probe at open time, and are reported as
// [Unknown] when probing was disabled or refused.
type Descriptor struct {
	// Driver names the driver, for example "memory" or "redis".
	Driver string
	// Implementation names the concrete engine, wrapper stack or client, with
	// enough detail to tell two configurations apart.
	Implementation string
	// Revision is an optional version for the implementation.
	Revision string

	// Profile summarises the kind of store.
	Profile Profile

	// Capabilities is the set of optional operations this store performs.
	Capabilities Capability
	// Support gives the level for each capability present in Capabilities.
	// Every bit set there has an entry here, and no entry here is Unsupported.
	Support map[Capability]SupportLevel

	// Probed is true when server-dependent fields were verified against the
	// live backend when the store was opened.
	Probed bool
	// Notes carries facts that no other field can express, such as an
	// unusual data layout adopted for compatibility. Callers display them;
	// nothing branches on them.
	Notes []string

	// CounterEncoding says how counters are stored.
	CounterEncoding CounterEncoding
	// TxnIsolation says what a transaction protects against.
	TxnIsolation TxnIsolation
	// Retention says whether the store discards data on its own.
	Retention Retention
	// Durability says how far a write travels before it is reported successful.
	Durability Durability
	// Consistency says what a read may observe.
	Consistency Consistency
	// Atomicity says how many keys change indivisibly.
	Atomicity Atomicity
	// Ordering says whether enumeration follows a key order.
	Ordering Ordering
	// Expiration says how expiry is enforced.
	Expiration ExpirationModel

	// TTL describes accepted expiries and their precision.
	TTL TTLDescriptor
	// Scan describes what an enumeration guarantees.
	Scan ScanDescriptor
	// Watch describes what change notifications guarantee.
	Watch WatchDescriptor
	// Limits describes accepted sizes.
	Limits Limits
}

// SupportFor returns the support level for a capability, or [Unsupported] if
// the store does not have it.
func (d Descriptor) SupportFor(c Capability) SupportLevel {
	if d.Capabilities&c == 0 {
		return Unsupported
	}
	if level, ok := d.Support[c]; ok {
		return level
	}
	// A capability advertised without a level is a bug in the driver, not a
	// silent Native: reporting Unknown makes a strict requirement fail rather
	// than letting an unverified claim through.
	return Unknown
}

// Clone returns a deep copy, so that a wrapper can modify a descriptor without
// changing the one its inner store returns.
func (d Descriptor) Clone() Descriptor {
	out := d
	if d.Support != nil {
		out.Support = maps.Clone(d.Support)
	}
	if d.Notes != nil {
		out.Notes = append([]string(nil), d.Notes...)
	}
	return out
}

// String returns a compact one-line summary for diagnostics.
func (d Descriptor) String() string {
	var b strings.Builder
	b.WriteString(d.Driver)
	if d.Implementation != "" {
		b.WriteString("/")
		b.WriteString(d.Implementation)
	}
	b.WriteString(" [")
	b.WriteString(d.Profile.String())
	b.WriteString(" ")
	b.WriteString(d.Consistency.String())
	b.WriteString(" ")
	b.WriteString(d.Durability.String())
	if !d.Probed {
		b.WriteString(" unprobed")
	}
	b.WriteString("]")
	return b.String()
}

// Inspector is implemented by stores that publish a descriptor.
type Inspector interface {
	// Descriptor returns the store's description. It performs no input or
	// output and returns the same value for the store's lifetime.
	Descriptor() Descriptor
}

// silenceDropped takes out what a descriptor says about capabilities that have
// just been removed from it.
//
// It is the write half of [Descriptor.Claims], kept beside it so that the two
// cannot drift: a field the one refuses and the other never clears would make
// every wrapper dropping that capability panic.
func (d *Descriptor) silenceDropped(dropped Capability) {
	if dropped.HasAny(CapTTL) {
		d.Expiration = ExpirationUnsupported
		d.TTL = TTLDescriptor{}
	}
	if dropped.HasAny(CapScan) {
		d.Capabilities &^= CapOrderedScan | CapConsistentScan
		delete(d.Support, CapOrderedScan)
		delete(d.Support, CapConsistentScan)
		d.Scan = ScanDescriptor{}
	}
	// The two qualifiers are stated in the scan descriptor and, for the order,
	// in the ordering as well, and a wrapper can drop either while keeping the
	// enumeration. Only a dropped CapScan used to clear anything, so a store
	// withholding the order kept a scan descriptor and an ordering that both
	// said keys arrive sorted, and the conformance suite, which read the order
	// from the scan descriptor, held it to answering the ranges it had just
	// stopped advertising and never checked that it refused a reverse walk. An
	// ordering nobody declared is left undeclared rather than made into a
	// claim.
	if dropped.HasAny(CapScan|CapOrderedScan) && d.Ordering != OrderingUnknown {
		d.Ordering = Unordered
	}
	if dropped.HasAny(CapOrderedScan) {
		d.Scan.Ordered = false
	}
	if dropped.HasAny(CapConsistentScan) {
		d.Scan.Snapshot = false
	}
	if dropped.HasAny(CapWatch) {
		d.Capabilities &^= CapWatchValues | CapWatchPrev
		delete(d.Support, CapWatchValues)
		delete(d.Support, CapWatchPrev)
		d.Watch = WatchDescriptor{}
	}
	if dropped.HasAny(CapCounter) {
		d.CounterEncoding = CounterEncodingNone
	}
	if dropped.HasAny(CapTxn) {
		d.TxnIsolation = TxnNone
	}
}

// Claims returns each thing this descriptor says about a capability it does not
// advertise.
//
// A capability is stated in more than one place: expiry in CapTTL, in the
// expiration model and in the TTL descriptor; enumeration in CapScan, in two
// qualifier bits and in the scan descriptor; notification in CapWatch, in two
// qualifier bits and in the watch descriptor; counters in CapCounter and in the
// counter encoding; transactions in CapTxn and in the isolation. A caller reads
// whichever of them it happens to look at, so the capability being absent while
// the rest still speak is a store making a promise through a field nobody
// thought of as a promise. [Require] and [Caps] read the bits, a page renders
// the fields, and the two then say different things about the same store.
//
// Intersecting a store that expires nothing with one that expires exactly
// produced exactly that: no CapTTL, and a model saying expiry happens near the
// time requested. The capability set was right and the field alone was the lie,
// which is why this is about the fields rather than about the set.
//
// It returns the contradictions rather than panicking, because the same rule
// serves three callers: [RebuildDescriptor] and the composites refuse a
// descriptor they are about to hand out, the conformance suite reports one a
// driver published, and a driver's own report lists them beside its other
// items.
func (d Descriptor) Claims() []string {
	var claims []string
	say := func(what, unless string) { claims = append(claims, what+", and it does not advertise "+unless) }

	if !d.Capabilities.Has(CapTTL) {
		if d.Expiration != ExpirationUnsupported {
			say("the expiration model is "+d.Expiration.String(), "expiry")
		}
		if d.TTL != (TTLDescriptor{}) {
			say("the expiry descriptor states a minimum, a maximum or a resolution", "expiry")
		}
	}
	if !d.Capabilities.Has(CapScan) {
		if extra := d.Capabilities & (CapOrderedScan | CapConsistentScan); extra != 0 {
			say("the capability set carries "+extra.String(), "enumeration")
		}
		if d.Scan != (ScanDescriptor{}) {
			say("the scan descriptor states how enumeration behaves", "enumeration")
		}
	}
	if !d.Capabilities.Has(CapWatch) {
		if extra := d.Capabilities & (CapWatchValues | CapWatchPrev); extra != 0 {
			say("the capability set carries "+extra.String(), "watching")
		}
		if d.Watch != (WatchDescriptor{}) {
			say("the watch descriptor states a tier or what a notification carries", "watching")
		}
	}
	if !d.Capabilities.Has(CapCounter) && d.CounterEncoding != CounterEncodingNone {
		say("counters are declared to be stored as "+d.CounterEncoding.String(), "counters")
	}
	if !d.Capabilities.Has(CapTxn) && d.TxnIsolation != TxnNone {
		say("the transaction isolation is "+d.TxnIsolation.String(), "transactions")
	}
	return claims
}

// Inspect returns a store's descriptor, or a descriptor in which everything is
// unknown if the store does not publish one.
//
// An unknown descriptor is deliberately unhelpful: a store that says nothing
// about itself fails every strict requirement, which is safer than assuming it
// behaves like the others.
func Inspect(store Store) Descriptor {
	if i, ok := store.(Inspector); ok {
		return i.Descriptor()
	}
	return Descriptor{
		Driver:         "unknown",
		Implementation: "store does not publish a descriptor",
	}
}
