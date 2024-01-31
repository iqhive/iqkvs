package iqkvs

import "strings"

// Capability is a set of the optional operations a store performs.
//
// The bitmask is one of five views of the same underlying fact, all derived
// from a single description per driver: a type assertion on an optional
// interface, a [FeatureSet] accessor, this mask, a [Requirements] check, and the
// full [Descriptor]. They exist together because they answer different
// questions cheaply, and they can never disagree: the conformance suite fails
// any store whose answers differ.
type Capability uint64

// The capabilities. Each corresponds to an optional interface, an operation, or
// a property a caller may depend on.
const (
	// CapTTL means values can carry an expiry.
	CapTTL Capability = 1 << iota
	// CapExists means existence can be tested without transferring the value.
	CapExists
	// CapBatch means several keys can be read or written in one call.
	CapBatch
	// CapAtomicBatch means a multi-key write is all-or-nothing.
	CapAtomicBatch
	// CapConditional means create-if-absent and replace-if-present are atomic
	// with their condition.
	CapConditional
	// CapVersion means reads return a token that a later write can be
	// conditioned on.
	CapVersion
	// CapValueCAS means a write can be conditioned on the current value rather
	// than on a version token.
	CapValueCAS
	// CapCounter means values can be atomically incremented.
	CapCounter
	// CapSwap means a write can return the previous value atomically.
	CapSwap
	// CapScan means keys can be enumerated.
	CapScan
	// CapOrderedScan means enumeration follows a defined key order.
	CapOrderedScan
	// CapConsistentScan means an enumeration observes a single point in time.
	CapConsistentScan
	// CapWatch means changes can be observed as they happen.
	CapWatch
	// CapWatchValues means change notifications carry the new value.
	CapWatchValues
	// CapWatchPrev means change notifications carry the previous value.
	CapWatchPrev
	// CapSnapshot means a point-in-time view can be taken and read from.
	CapSnapshot
	// CapImage means the contents can be written out and read back.
	CapImage
	// CapLen means the number of entries can be reported.
	CapLen
	// CapExactLen means that number is exact rather than an estimate.
	CapExactLen
	// CapBytes means the size in bytes can be reported.
	CapBytes
	// CapExactBytes means that size is exact rather than an estimate.
	CapExactBytes
	// CapClear means everything in this store's scope can be removed.
	CapClear
	// CapFlush means writes can be forced to the durability the descriptor
	// declares.
	CapFlush
	// CapTxn means several operations can be grouped with declared isolation.
	CapTxn
	// CapView means a value can be examined without copying it.
	CapView
	// CapPersistent means data outlives the process.
	CapPersistent
	// CapDistributed means data is shared with other processes.
	CapDistributed
	// CapEmptyKey means the empty string is a valid key.
	CapEmptyKey
	// CapBinaryKey means keys may contain arbitrary bytes.
	CapBinaryKey
	// CapPrefixDelete means every key under a prefix can be removed in one
	// operation, rather than by enumerating and deleting.
	CapPrefixDelete
	// CapPrefixLen means entries under a prefix can be counted without
	// enumerating them.
	CapPrefixLen
)

// capabilityEntry pairs a capability with its name.
type capabilityEntry struct {
	cap  Capability
	name string
}

// capabilityEntries returns every named capability.
//
// It is a function rather than a package-level table because the restriction on mutable package state
// forbids package-level state in the core. Every caller is on a cold path
// (rendering a name, checking requirements), so building the slice per call
// costs nothing that matters.
func capabilityEntries() []capabilityEntry {
	return []capabilityEntry{
		{CapTTL, "ttl"},
		{CapExists, "exists"},
		{CapBatch, "batch"},
		{CapAtomicBatch, "atomic_batch"},
		{CapConditional, "conditional"},
		{CapVersion, "version"},
		{CapValueCAS, "value_cas"},
		{CapCounter, "counter"},
		{CapSwap, "swap"},
		{CapScan, "scan"},
		{CapOrderedScan, "ordered_scan"},
		{CapConsistentScan, "consistent_scan"},
		{CapWatch, "watch"},
		{CapWatchValues, "watch_values"},
		{CapWatchPrev, "watch_prev"},
		{CapSnapshot, "snapshot"},
		{CapImage, "image"},
		{CapLen, "len"},
		{CapExactLen, "exact_len"},
		{CapBytes, "bytes"},
		{CapExactBytes, "exact_bytes"},
		{CapClear, "clear"},
		{CapFlush, "flush"},
		{CapTxn, "txn"},
		{CapView, "view"},
		{CapPersistent, "persistent"},
		{CapDistributed, "distributed"},
		{CapEmptyKey, "empty_key"},
		{CapBinaryKey, "binary_key"},
		{CapPrefixDelete, "prefix_delete"},
		{CapPrefixLen, "prefix_len"},
	}
}

// Has reports whether every capability in want is present.
//
// It takes a set rather than a single bit so that a caller can ask one question
// about several related capabilities, which is usually what they mean.
func (c Capability) Has(want Capability) bool { return c&want == want }

// HasAny reports whether any capability in want is present.
func (c Capability) HasAny(want Capability) bool { return c&want != 0 }

// String lists the capabilities by name, separated by "|", for diagnostics and
// documentation. The empty set renders as "none".
func (c Capability) String() string {
	if c == 0 {
		return "none"
	}
	var b strings.Builder
	for _, e := range capabilityEntries() {
		if c&e.cap != 0 {
			if b.Len() > 0 {
				b.WriteByte('|')
			}
			b.WriteString(e.name)
		}
	}
	// Bits with no name would otherwise vanish silently, which would make a
	// forgotten name look like a missing capability.
	if unknown := c &^ namedCapabilities(); unknown != 0 {
		if b.Len() > 0 {
			b.WriteByte('|')
		}
		b.WriteString("unnamed(")
		b.WriteString(itoa(uint64(unknown)))
		b.WriteByte(')')
	}
	return b.String()
}

// namedCapabilities is the union of every capability that has a name, so that a
// bit without one can be reported rather than silently omitted.
func namedCapabilities() Capability {
	var all Capability
	for _, e := range capabilityEntries() {
		all |= e.cap
	}
	return all
}

// SupportLevel says how well a store performs a capability. Presence alone is
// not enough: an operation that a wrapper emulates with several round trips is
// not the same as one the backend performs atomically, and a caller that needs
// the difference must be able to see it.
type SupportLevel uint8

// The support levels, ordered from weakest to strongest so that they can be
// compared directly.
const (
	// Unsupported means the store does not perform this operation.
	Unsupported SupportLevel = iota
	// Unknown means support depends on backend configuration that could not be
	// determined, typically because probing was disabled or refused. A strict
	// requirement treats this as unsupported: an unverified capability is not a
	// capability.
	Unknown
	// EmulatedWeak means the operation is composed from others and is not
	// atomic. It may take several round trips and may interleave with
	// concurrent changes.
	EmulatedWeak
	// EmulatedStrong means the operation is composed from others but retains
	// its atomicity guarantee, typically through a bounded compare-and-swap
	// loop or a server-side script.
	EmulatedStrong
	// Native means the backend performs the operation directly.
	Native
)

// String returns the level's name.
func (s SupportLevel) String() string {
	switch s {
	case Native:
		return "native"
	case EmulatedStrong:
		return "emulated-strong"
	case EmulatedWeak:
		return "emulated-weak"
	case Unknown:
		return "unknown"
	case Unsupported:
		return "unsupported"
	default:
		return "support(" + itoa(uint64(s)) + ")"
	}
}

// AtLeast reports whether s is at least as strong as min.
func (s SupportLevel) AtLeast(minLevel SupportLevel) bool { return s >= minLevel }

// WeakerSupport returns the weaker of two levels.
//
// Wrappers use it when combining stores: a stack is only as strong as its
// weakest member, and claiming otherwise is how a capability becomes a lie.
func WeakerSupport(a, b SupportLevel) SupportLevel {
	if a < b {
		return a
	}
	return b
}
