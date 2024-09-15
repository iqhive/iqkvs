package kvtest

import (
	"time"

	"github.com/iqhive/iqkvs"
)

// Contract is what a store promises, in the terms a test needs.
//
// Stores differ in ways that are legitimate and documented: one enumerates in
// order and another does not, one may yield a key twice, one rounds expiries to
// the nearest second. A suite that ignored those differences would either fail
// correct stores or pass incorrect ones. This is how a test knows which
// outcomes are acceptable for the store in front of it, derived from the
// store's own descriptor rather than configured by hand, so that a driver
// cannot quietly relax the rules it is checked against.
type Contract struct {
	// TTLResolution is the granularity of expiry. A test that needs a key to
	// have expired advances the clock by at least this much beyond the expiry.
	TTLResolution time.Duration

	// MinTTL is the shortest expiry the store accepts.
	MinTTL time.Duration

	// Ordered means enumeration order is defined, so a test may compare
	// sequences rather than sets, and a range or a reverse walk must be
	// answered rather than refused.
	//
	// It is read from [iqkvs.CapOrderedScan], because that is what the rule is
	// stated in: [iqkvs.Reverse] requires the capability, and [iqkvs.Require]
	// and every caller checking for an order read the bit. It used to be read
	// from [iqkvs.ScanDescriptor.Ordered], a second statement of the same
	// thing, so a store whose two statements disagreed was held to the one
	// callers do not check. The Descriptor case fails such a store outright.
	Ordered bool

	// MayDuplicate means an enumeration may yield a key more than once.
	MayDuplicate bool

	// MayMiss means an enumeration may omit a key that was present throughout.
	MayMiss bool

	// MayEvict means the store may discard entries on its own, so a value that
	// disappears without being deleted is not necessarily a defect.
	MayEvict bool

	// VersionsMonotonic means a key's versions increase with every change.
	VersionsMonotonic bool

	// WatchComplete means no change is missed while a subscription is live, so
	// a test may assert on the exact event sequence.
	WatchComplete bool

	// WatchValues and WatchPrev mean events can carry the new and previous
	// values.
	WatchValues bool
	WatchPrev   bool

	// CounterEncoding says how counters are stored, which decides whether an
	// ordinary read of a counter can be checked against a decimal string.
	CounterEncoding iqkvs.CounterEncoding

	// Limits are the store's published sizes.
	Limits iqkvs.Limits

	// MaxTTLWait bounds how long a test will wait for a real-time expiry, for
	// stores whose clock cannot be controlled.
	MaxTTLWait time.Duration

	// AllowEmptyKey means the empty string is a valid key here.
	AllowEmptyKey bool

	// AllowBinaryKey means keys may contain arbitrary bytes.
	AllowBinaryKey bool

	// ScanSnapshot means an enumeration observes one point in time, so a write
	// committed after it began is not in its answer.
	ScanSnapshot bool

	// ScanResumable means an interrupted enumeration can continue from a
	// cursor, so the two halves together are the whole enumeration with nothing
	// repeated and nothing lost.
	ScanResumable bool

	// WatchRevisioned means a subscription can resume from a version, so a
	// consumer that stopped and started again is given what happened while it
	// was away rather than only what happens next.
	WatchRevisioned bool

	// WatchSubjectToCompaction means the backend may discard the history a
	// resuming subscriber asks for, in which case the resumption must say so
	// rather than deliver a gap.
	WatchSubjectToCompaction bool

	// Atomicity is the scope within which a multi-key write is indivisible.
	Atomicity iqkvs.Atomicity

	// TxnIsolation is what a transaction protects against.
	TxnIsolation iqkvs.TxnIsolation
}

// ContractOf derives a contract from a store's descriptor.
//
// Deriving rather than declaring is deliberate. A hand-written contract is a
// second description of the store that can drift from the first, and when it
// drifts it always drifts towards whatever makes the tests pass.
func ContractOf(d iqkvs.Descriptor) Contract {
	c := Contract{
		TTLResolution:     d.TTL.Resolution,
		MinTTL:            d.TTL.Min,
		Ordered:           d.Capabilities.Has(iqkvs.CapOrderedScan),
		MayDuplicate:      d.Scan.MayDuplicate,
		MayMiss:           d.Scan.MayMiss,
		MayEvict:          d.Retention == iqkvs.MayEvict || d.Retention == iqkvs.RetentionBackendConfigured,
		VersionsMonotonic: d.Capabilities.Has(iqkvs.CapVersion),
		WatchComplete:     d.Watch.Tier >= iqkvs.WatchCompleteWhileConnected,
		WatchValues:       d.Watch.ValueBearing,
		WatchPrev:         d.Watch.PrevBearing,
		CounterEncoding:   d.CounterEncoding,
		Limits:            d.Limits,
		MaxTTLWait:        5 * time.Second,
		AllowEmptyKey:     d.Capabilities.Has(iqkvs.CapEmptyKey),
		AllowBinaryKey:    d.Capabilities.Has(iqkvs.CapBinaryKey),
		Atomicity:         d.Atomicity,
		TxnIsolation:      d.TxnIsolation,
		// The four fields a revision buys, derived from the descriptor like
		// every other. Nothing in the tree could turn them on until a store
		// arrived whose enumeration is pinned to a revision and whose watch
		// resumes from one, which is why the cases they gate are newer than the
		// suite around them.
		ScanSnapshot:             d.Scan.Snapshot,
		ScanResumable:            d.Scan.Resumable,
		WatchRevisioned:          d.Watch.Tier >= iqkvs.WatchRevisioned,
		WatchSubjectToCompaction: d.Watch.SubjectToCompaction,
	}
	if c.TTLResolution <= 0 {
		c.TTLResolution = time.Millisecond
	}
	return c
}

// ExpiryWait returns how far past an expiry a test must go before the key is
// certainly gone.
//
// It is one resolution period plus a margin. Waiting exactly the resolution
// would be a coin flip on a store that rounds, and a coin flip in a test is a
// flake waiting for a busy afternoon.
func (c Contract) ExpiryWait() time.Duration {
	return c.TTLResolution*2 + time.Millisecond
}

// TTLFor returns an expiry long enough for this store to accept and to
// represent, given a nominal duration.
func (c Contract) TTLFor(nominal time.Duration) time.Duration {
	ttl := max(nominal, c.MinTTL, c.TTLResolution*2)
	return ttl
}
