package iqkvs

import "strings"

// FeatureSet is a store's optional interfaces, already resolved.
//
// It exists because a type assertion is not composable. A wrapper that forwards
// [Store] but forgets one optional interface silently removes a capability from
// everything beneath it, and the loss shows up as an unsupported error at a
// call site far from the wrapper. A wrapper that builds a FeatureSet cannot
// forget: each accessor is a field it must populate deliberately.
//
// The fields are unexported so that the set can only be built through
// [FeaturesOf] or by a wrapper that assembles one, which is what keeps it
// consistent with the descriptor.
type FeatureSet struct {
	appendReader     AppendReader
	immutableReader  ImmutableReader
	stringWriter     StringWriter
	viewer           Viewer
	ttlWriter        TTLWriter
	toucher          Toucher
	persister        Persister
	getToucher       GetToucher
	expirationReader ExpirationReader
	conditional      ConditionalWriter
	versionedReader  VersionedReader
	cas              CompareAndSwapper
	valueCAS         ValueCompareAndSwapper
	numericVersion   NumericVersion
	batchReader      BatchReader
	batchWriter      BatchWriter
	atomicBatcher    AtomicBatcher
	scanner          Scanner
	iteratorScanner  IteratorScanner
	watcher          Watcher
	exister          Exister
	counter          Counter
	swapper          Swapper
	pinger           Pinger
	sizer            Sizer
	clearer          Clearer
	flusher          Flusher
	statser          Statser
	transactor       Transactor
	imager           Imager
	prefixDeleter    PrefixDeleter
	prefixCounter    PrefixCounter
	managed          ManagedStore
}

// FeatureProvider is implemented by stores that assemble their own feature set,
// which wrappers must do so that nothing is lost in forwarding.
type FeatureProvider interface {
	// Features returns the store's optional interfaces.
	Features() FeatureSet
}

// FeaturesOf returns a store's optional interfaces.
//
// A store that provides its own set is asked for it; otherwise the set is built
// by type assertion. Both paths must agree with the descriptor, which the
// conformance suite checks: a capability claimed in one view and absent from
// another is a defect, not a preference.
func FeaturesOf(store Store) FeatureSet {
	if p, ok := store.(FeatureProvider); ok {
		return p.Features()
	}
	return FeatureSetOf(store)
}

// FeatureSetOf builds a feature set from a store's own method set, ignoring any
// Features method it has.
//
// Wrappers need it, and getting this wrong is a subtle and serious mistake. A
// wrapper that builds its feature set from the store it wraps hands callers
// interfaces that point at the inner store, so a caller who obtains, say, a
// Scanner from the feature set bypasses the wrapper completely: a namespaced
// store returns unprefixed keys, an encrypting store returns ciphertext, a
// fault-injecting store injects no faults. Every one of those looks like the
// wrapper working until somebody uses the feature set instead of the concrete
// type.
//
// A wrapper therefore builds its set from itself and then removes whatever its
// descriptor does not advertise:
//
//	s.features = iqkvs.FeatureSetOf(s).Without(^s.desc.Capabilities)
//
// which keeps the wrapper's own implementations and drops the capabilities the
// inner store cannot support.
//
// A wrapper needs a second set for its own use, built from the store it wraps,
// because that is what its methods forward through. Using the exposed set to
// forward makes every method call itself, and the program does not fail with a
// clear message: it recurses until the stack is exhausted.
func FeatureSetOf(store Store) FeatureSet {
	var f FeatureSet
	f.appendReader, _ = store.(AppendReader)
	f.immutableReader, _ = store.(ImmutableReader)
	f.stringWriter, _ = store.(StringWriter)
	f.viewer, _ = store.(Viewer)
	f.ttlWriter, _ = store.(TTLWriter)
	f.toucher, _ = store.(Toucher)
	f.persister, _ = store.(Persister)
	f.getToucher, _ = store.(GetToucher)
	f.expirationReader, _ = store.(ExpirationReader)
	f.conditional, _ = store.(ConditionalWriter)
	f.versionedReader, _ = store.(VersionedReader)
	f.cas, _ = store.(CompareAndSwapper)
	f.valueCAS, _ = store.(ValueCompareAndSwapper)
	f.numericVersion, _ = store.(NumericVersion)
	f.batchReader, _ = store.(BatchReader)
	f.batchWriter, _ = store.(BatchWriter)
	f.atomicBatcher, _ = store.(AtomicBatcher)
	f.scanner, _ = store.(Scanner)
	f.iteratorScanner, _ = store.(IteratorScanner)
	f.watcher, _ = store.(Watcher)
	f.exister, _ = store.(Exister)
	f.counter, _ = store.(Counter)
	f.swapper, _ = store.(Swapper)
	f.pinger, _ = store.(Pinger)
	f.sizer, _ = store.(Sizer)
	f.clearer, _ = store.(Clearer)
	f.flusher, _ = store.(Flusher)
	f.statser, _ = store.(Statser)
	f.transactor, _ = store.(Transactor)
	f.imager, _ = store.(Imager)
	f.prefixDeleter, _ = store.(PrefixDeleter)
	f.prefixCounter, _ = store.(PrefixCounter)
	f.managed, _ = store.(ManagedStore)
	return f
}

// The accessors. Each returns the interface and whether the store has it, so
// that a caller writes the same two-value idiom as a type assertion without
// being able to lose the capability by forgetting a case.

// AppendReader returns the store's allocation-aware read, if it has one.
func (f FeatureSet) AppendReader() (AppendReader, bool) { return f.appendReader, f.appendReader != nil }

// ImmutableReader returns the store's string read, if it has one.
func (f FeatureSet) ImmutableReader() (ImmutableReader, bool) {
	return f.immutableReader, f.immutableReader != nil
}

// StringWriter returns the store's string write, if it has one.
func (f FeatureSet) StringWriter() (StringWriter, bool) { return f.stringWriter, f.stringWriter != nil }

// Viewer returns the store's borrowing read, if it has one.
func (f FeatureSet) Viewer() (Viewer, bool) { return f.viewer, f.viewer != nil }

// TTLWriter returns the store's expiring write, if it has one.
func (f FeatureSet) TTLWriter() (TTLWriter, bool) { return f.ttlWriter, f.ttlWriter != nil }

// Toucher returns the store's expiry extension, if it has one.
func (f FeatureSet) Toucher() (Toucher, bool) { return f.toucher, f.toucher != nil }

// Persister returns the store's expiry removal, if it has one.
func (f FeatureSet) Persister() (Persister, bool) { return f.persister, f.persister != nil }

// GetToucher returns the store's read-and-extend, if it has one.
func (f FeatureSet) GetToucher() (GetToucher, bool) { return f.getToucher, f.getToucher != nil }

// ExpirationReader returns the store's expiry query, if it has one.
func (f FeatureSet) ExpirationReader() (ExpirationReader, bool) {
	return f.expirationReader, f.expirationReader != nil
}

// ConditionalWriter returns the store's conditional writes, if it has them.
func (f FeatureSet) ConditionalWriter() (ConditionalWriter, bool) {
	return f.conditional, f.conditional != nil
}

// VersionedReader returns the store's versioned read, if it has one.
func (f FeatureSet) VersionedReader() (VersionedReader, bool) {
	return f.versionedReader, f.versionedReader != nil
}

// CompareAndSwapper returns the store's version-conditioned writes, if it has
// them.
func (f FeatureSet) CompareAndSwapper() (CompareAndSwapper, bool) { return f.cas, f.cas != nil }

// ValueCompareAndSwapper returns the store's value-conditioned write, if it has
// one.
func (f FeatureSet) ValueCompareAndSwapper() (ValueCompareAndSwapper, bool) {
	return f.valueCAS, f.valueCAS != nil
}

// NumericVersion returns the store's revision query, if its versions are
// integers.
func (f FeatureSet) NumericVersion() (NumericVersion, bool) {
	return f.numericVersion, f.numericVersion != nil
}

// BatchReader returns the store's batch read, if it has one.
func (f FeatureSet) BatchReader() (BatchReader, bool) { return f.batchReader, f.batchReader != nil }

// BatchWriter returns the store's batch write, if it has one.
func (f FeatureSet) BatchWriter() (BatchWriter, bool) { return f.batchWriter, f.batchWriter != nil }

// AtomicBatcher returns the store's indivisible batch write, if it has one.
func (f FeatureSet) AtomicBatcher() (AtomicBatcher, bool) {
	return f.atomicBatcher, f.atomicBatcher != nil
}

// Scanner returns the store's sequence enumeration, if it has one.
func (f FeatureSet) Scanner() (Scanner, bool) { return f.scanner, f.scanner != nil }

// IteratorScanner returns the store's cursor enumeration, if it has one.
func (f FeatureSet) IteratorScanner() (IteratorScanner, bool) {
	return f.iteratorScanner, f.iteratorScanner != nil
}

// Watcher returns the store's change notifications, if it has them.
func (f FeatureSet) Watcher() (Watcher, bool) { return f.watcher, f.watcher != nil }

// Exister returns the store's existence test, if it has one.
func (f FeatureSet) Exister() (Exister, bool) { return f.exister, f.exister != nil }

// Counter returns the store's atomic increment, if it has one.
func (f FeatureSet) Counter() (Counter, bool) { return f.counter, f.counter != nil }

// Swapper returns the store's returning write, if it has one.
func (f FeatureSet) Swapper() (Swapper, bool) { return f.swapper, f.swapper != nil }

// Pinger returns the store's health check, if it has one.
func (f FeatureSet) Pinger() (Pinger, bool) { return f.pinger, f.pinger != nil }

// Sizer returns the store's size query, if it has one.
func (f FeatureSet) Sizer() (Sizer, bool) { return f.sizer, f.sizer != nil }

// Clearer returns the store's clear, if it has one.
func (f FeatureSet) Clearer() (Clearer, bool) { return f.clearer, f.clearer != nil }

// Flusher returns the store's flush, if it has one.
func (f FeatureSet) Flusher() (Flusher, bool) { return f.flusher, f.flusher != nil }

// Statser returns the store's statistics, if it has them.
func (f FeatureSet) Statser() (Statser, bool) { return f.statser, f.statser != nil }

// Transactor returns the store's transactions, if it has them.
func (f FeatureSet) Transactor() (Transactor, bool) { return f.transactor, f.transactor != nil }

// Imager returns the store's image support, if it has it.
func (f FeatureSet) Imager() (Imager, bool) { return f.imager, f.imager != nil }

// PrefixDeleter returns the store's prefix removal, if it has one.
func (f FeatureSet) PrefixDeleter() (PrefixDeleter, bool) {
	return f.prefixDeleter, f.prefixDeleter != nil
}

// PrefixCounter returns the store's prefix count, if it has one.
func (f FeatureSet) PrefixCounter() (PrefixCounter, bool) {
	return f.prefixCounter, f.prefixCounter != nil
}

// ManagedStore returns the store's Close, if it owns resources.
func (f FeatureSet) ManagedStore() (ManagedStore, bool) { return f.managed, f.managed != nil }

// Without returns a copy of the set with the interfaces for the given
// capabilities removed.
//
// It is the companion to [Rebuild.Drop]: a wrapper that drops a capability from
// its descriptor must drop it from its feature set too, or the two views
// disagree and a caller who consults the feature set is told the capability is
// present after the descriptor said it was gone.
//
// Removing an interface here does not stop a direct type assertion from finding
// the method. A wrapper that drops a capability must also make the
// corresponding method return [ErrUnsupported], so that all three views agree
// with each other and with what actually happens.
func (f FeatureSet) Without(drop Capability) FeatureSet {
	if drop == 0 {
		return f
	}
	out := f
	clear := func(bit Capability, fields ...func()) {
		if drop&bit == 0 {
			return
		}
		for _, fn := range fields {
			fn()
		}
	}
	clear(CapTTL, func() { out.ttlWriter = nil }, func() { out.toucher = nil },
		func() { out.persister = nil }, func() { out.getToucher = nil },
		func() { out.expirationReader = nil })
	clear(CapExists, func() { out.exister = nil })
	clear(CapBatch, func() { out.batchReader = nil }, func() { out.batchWriter = nil })
	clear(CapAtomicBatch, func() { out.atomicBatcher = nil })
	clear(CapConditional, func() { out.conditional = nil })
	clear(CapVersion, func() { out.versionedReader = nil }, func() { out.cas = nil },
		func() { out.numericVersion = nil })
	clear(CapValueCAS, func() { out.valueCAS = nil })
	clear(CapCounter, func() { out.counter = nil })
	clear(CapSwap, func() { out.swapper = nil })
	clear(CapScan, func() { out.scanner = nil }, func() { out.iteratorScanner = nil })
	clear(CapWatch, func() { out.watcher = nil })
	clear(CapLen|CapBytes, func() { out.sizer = nil })
	clear(CapClear, func() { out.clearer = nil })
	clear(CapFlush, func() { out.flusher = nil })
	clear(CapTxn, func() { out.transactor = nil })
	clear(CapView, func() { out.viewer = nil })
	clear(CapImage, func() { out.imager = nil })
	clear(CapPrefixDelete, func() { out.prefixDeleter = nil })
	clear(CapPrefixLen, func() { out.prefixCounter = nil })
	return out
}

// Capabilities returns the capability bits implied by the interfaces present.
//
// It is what the conformance suite compares against the descriptor. A
// difference means a store advertises something it cannot do, or can do
// something it does not advertise; both are defects, and both are invisible
// without this comparison.
//
// Capabilities that no interface implies, such as durability or key rules, are
// not included: they cannot be derived from a method set.
func (f FeatureSet) Capabilities() Capability {
	var c Capability
	set := func(present bool, bit Capability) {
		if present {
			c |= bit
		}
	}
	set(f.ttlWriter != nil, CapTTL)
	set(f.exister != nil, CapExists)
	set(f.batchReader != nil || f.batchWriter != nil, CapBatch)
	set(f.atomicBatcher != nil, CapAtomicBatch)
	set(f.conditional != nil, CapConditional)
	set(f.versionedReader != nil || f.cas != nil, CapVersion)
	set(f.valueCAS != nil, CapValueCAS)
	set(f.counter != nil, CapCounter)
	set(f.swapper != nil, CapSwap)
	set(f.scanner != nil || f.iteratorScanner != nil, CapScan)
	set(f.watcher != nil, CapWatch)
	set(f.sizer != nil, CapLen|CapBytes)
	set(f.clearer != nil, CapClear)
	set(f.flusher != nil, CapFlush)
	set(f.transactor != nil, CapTxn)
	set(f.viewer != nil, CapView)
	set(f.imager != nil, CapImage)
	set(f.prefixDeleter != nil, CapPrefixDelete)
	set(f.prefixCounter != nil, CapPrefixLen)
	return c
}

// interfaceImpliedCapabilities is the set of capabilities that a method set can
// imply, and therefore the set over which the descriptor and the feature set
// must agree. The rest describe behaviour rather than presence, and no method
// set can confirm or deny them.
const interfaceImpliedCapabilities = CapTTL | CapExists | CapBatch | CapAtomicBatch |
	CapConditional | CapVersion | CapValueCAS | CapCounter | CapSwap | CapScan |
	CapWatch | CapLen | CapBytes | CapClear | CapFlush | CapTxn | CapView |
	CapImage | CapPrefixDelete | CapPrefixLen

// CheckDescriptorConsistency reports whether a store's descriptor agrees with
// the interfaces it actually implements.
//
// There are five ways to ask what a store can do, and they are useful only
// because they cannot disagree. This is what enforces that. Two failures are
// possible and both are serious:
//
//   - The descriptor advertises a capability the store has no method for. A
//     caller checks the capability, proceeds, and fails at the call.
//   - The store has a method the descriptor does not advertise. A caller checks
//     the capability, takes a slower path, and never learns that the fast one
//     was available. Worse, a wrapper that dropped a capability from its
//     descriptor while still forwarding the method has made its own descriptor
//     a lie.
//
// The conformance suite calls this for every store and every wrapper stack. A
// store may legitimately implement a method and advertise the capability as
// [Unknown] or as emulated; only presence is compared here, since how well
// something works is not visible in a method set.
func CheckDescriptorConsistency(store Store) error {
	d := Inspect(store)
	implied := FeaturesOf(store).Capabilities()

	declared := d.Capabilities & interfaceImpliedCapabilities
	implied &= interfaceImpliedCapabilities

	if declared == implied {
		return nil
	}

	var problems []string
	for _, e := range capabilityEntries() {
		if e.cap&interfaceImpliedCapabilities == 0 {
			continue
		}
		switch {
		case declared&e.cap != 0 && implied&e.cap == 0:
			problems = append(problems, e.name+
				" is advertised in the descriptor but the store implements no method for it")
		case declared&e.cap == 0 && implied&e.cap != 0:
			problems = append(problems, e.name+
				" is implemented by the store but missing from the descriptor")
		}
	}

	var msg strings.Builder
	msg.WriteString("the descriptor and the implemented interfaces disagree:")
	for _, p := range problems {
		msg.WriteString("\n  - ")
		msg.WriteString(p)
	}
	return newErr(OpUnknown, d.Driver, KindInternal, wrapf(ErrInvalidArgument, msg.String()))
}
