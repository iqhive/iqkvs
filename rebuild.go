package iqkvs

import "sort"

// Rebuild describes how a wrapper changes the store it wraps.
//
// Every wrapper rebuilds its descriptor, and this is how. The alternative,
// forwarding the inner descriptor unchanged, is what makes a wrapped store lie:
// an encrypting wrapper that keeps the counter capability advertises an atomic
// increment of ciphertext, and a namespaced wrapper that keeps the length
// capability reports the whole backend's size as its own.
//
// Weakening is always allowed. Strengthening never is: a wrapper cannot make a
// backend do something it could not do, and a Rebuild that tries panics at
// construction, because it is a programming error and finding it at the call
// site that depended on it would be far worse.
type Rebuild struct {
	// Wrapper names this wrapper, for the rebuilt implementation string.
	Wrapper string

	// Drop removes capabilities the wrapper invalidates.
	Drop Capability

	// Downgrade weakens the support level of capabilities that survive but are
	// no longer as strong, typically because the wrapper adds a round trip or
	// loses atomicity.
	Downgrade map[Capability]SupportLevel

	// Add introduces capabilities the wrapper provides itself. The level must
	// be emulated: a wrapper cannot make an operation native.
	Add map[Capability]SupportLevel

	// Limits transforms the published limits. A wrapper that adds a prefix to
	// every key, or an envelope to every value, reduces what the caller can
	// store, and a caller validating against the old limit would be validating
	// against the wrong number.
	Limits func(Limits) Limits

	// Mutate makes any remaining changes to the descriptor, for wrappers whose
	// effect the fields above cannot express, such as degrading consistency.
	Mutate func(*Descriptor)
}

// RebuildDescriptor applies a wrapper's changes to the inner store's
// descriptor.
//
// The result always satisfies the invariant that the capability set and the
// support map agree: every advertised capability has a level, and no level is
// [Unsupported]. A [Rebuild] that would break it panics, which is the right
// moment to find out.
func RebuildDescriptor(inner Store, r Rebuild) Descriptor {
	d := Inspect(inner).Clone()

	if d.Support == nil {
		d.Support = map[Capability]SupportLevel{}
	}

	if r.Wrapper != "" {
		if d.Implementation == "" {
			d.Implementation = r.Wrapper
		} else {
			d.Implementation = r.Wrapper + "(" + d.Implementation + ")"
		}
	}

	if r.Drop != 0 {
		d.Capabilities &^= r.Drop
		for c := range d.Support {
			if c&r.Drop != 0 {
				delete(d.Support, c)
			}
		}
	}

	for c, level := range r.Downgrade {
		if d.Capabilities&c == 0 {
			// Downgrading something the inner store does not have is a
			// statement about a capability that is not there. Ignoring it
			// silently would hide a wrapper that thinks it wraps something else.
			panic("iqkvs: " + r.Wrapper + " downgrades " + c.String() +
				", which the wrapped store does not have")
		}
		if level == Unsupported {
			panic("iqkvs: " + r.Wrapper + " downgrades " + c.String() +
				" to unsupported; use Drop instead, so the capability leaves the set as well")
		}
		if current := d.SupportFor(c); level > current {
			panic("iqkvs: " + r.Wrapper + " raises " + c.String() + " from " +
				current.String() + " to " + level.String() +
				"; a wrapper cannot strengthen what the backend does")
		}
		d.Support[c] = level
	}

	for c, level := range r.Add {
		if level > EmulatedStrong {
			panic("iqkvs: " + r.Wrapper + " adds " + c.String() + " as " + level.String() +
				"; a wrapper's own implementation is emulation, never native")
		}
		if level == Unsupported {
			panic("iqkvs: " + r.Wrapper + " adds " + c.String() + " as unsupported")
		}
		d.Capabilities |= c
		d.Support[c] = level
	}

	if r.Limits != nil {
		d.Limits = r.Limits(d.Limits)
	}
	if r.Mutate != nil {
		r.Mutate(&d)
	}

	validateDescriptor(&d, r.Wrapper)
	return d
}

// IntersectDescriptors combines several stores' descriptors into one describing
// what is true of all of them.
//
// Wrappers that spread work across stores, or fail over between them, can only
// promise what every member promises. Capabilities intersect, support levels
// and guarantees take the weakest, and limits take the smallest. A caller of
// such a wrapper sees the guarantees it actually has rather than those of
// whichever member happened to be first.
func IntersectDescriptors(descriptors ...Descriptor) Descriptor {
	if len(descriptors) == 0 {
		return Descriptor{Driver: "unknown", Implementation: "no stores"}
	}

	out := descriptors[0].Clone()
	if out.Support == nil {
		out.Support = map[Capability]SupportLevel{}
	}

	for _, d := range descriptors[1:] {
		out.Capabilities &= d.Capabilities

		for c := range out.Support {
			if out.Capabilities&c == 0 {
				delete(out.Support, c)
				continue
			}
			out.Support[c] = WeakerSupport(out.Support[c], d.SupportFor(c))
		}

		out.Consistency = WeakerConsistency(out.Consistency, d.Consistency)
		out.Durability = WeakerDurability(out.Durability, d.Durability)

		if d.Atomicity < out.Atomicity || d.Atomicity == AtomicityUnknown {
			out.Atomicity = d.Atomicity
		}
		if d.Retention != out.Retention {
			// Differing retention means at least one member may discard data,
			// so the combination may.
			out.Retention = MayEvict
		}
		if d.Ordering != out.Ordering {
			out.Ordering = Unordered
		}
		if d.Expiration != out.Expiration {
			out.Expiration = ApproximateExpiration
		}
		if d.CounterEncoding != out.CounterEncoding {
			// Members that encode counters differently cannot share them.
			out.Capabilities &^= CapCounter
			delete(out.Support, CapCounter)
			out.CounterEncoding = CounterEncodingNone
		}

		out.Probed = out.Probed && d.Probed
		out.Limits = intersectLimits(out.Limits, d.Limits)

		out.Scan = ScanDescriptor{
			Ordered:      out.Scan.Ordered && d.Scan.Ordered,
			Snapshot:     out.Scan.Snapshot && d.Scan.Snapshot,
			MayDuplicate: out.Scan.MayDuplicate || d.Scan.MayDuplicate,
			MayMiss:      out.Scan.MayMiss || d.Scan.MayMiss,
			Resumable:    out.Scan.Resumable && d.Scan.Resumable,
			ServerSide:   out.Scan.ServerSide && d.Scan.ServerSide,
		}
		watchTier := out.Watch.Tier
		if d.Watch.Tier < watchTier {
			watchTier = d.Watch.Tier
		}
		out.Watch = WatchDescriptor{
			Tier:                watchTier,
			ValueBearing:        out.Watch.ValueBearing && d.Watch.ValueBearing,
			PrevBearing:         out.Watch.PrevBearing && d.Watch.PrevBearing,
			SubjectToCompaction: out.Watch.SubjectToCompaction || d.Watch.SubjectToCompaction,
		}
		if d.TxnIsolation < out.TxnIsolation {
			out.TxnIsolation = d.TxnIsolation
		}
	}

	out.Notes = mergeNotes(descriptors)
	validateDescriptor(&out, "IntersectDescriptors")
	return out
}

func intersectLimits(a, b Limits) Limits {
	return Limits{
		MaxKeyBytes:     smallestPositive(a.MaxKeyBytes, b.MaxKeyBytes),
		MaxValueBytes:   smallestPositive(a.MaxValueBytes, b.MaxValueBytes),
		MaxBatchOps:     smallestPositive(a.MaxBatchOps, b.MaxBatchOps),
		MaxBatchBytes:   smallestPositive(a.MaxBatchBytes, b.MaxBatchBytes),
		MaxTxnOps:       smallestPositive(a.MaxTxnOps, b.MaxTxnOps),
		MaxEntries:      smallestPositive64(a.MaxEntries, b.MaxEntries),
		ConfigDependent: a.ConfigDependent || b.ConfigDependent,
	}
}

// smallestPositive returns the smaller of two limits, treating zero as "no
// limit" rather than as the smallest possible one.
func smallestPositive(a, b int) int {
	switch {
	case a == 0:
		return b
	case b == 0:
		return a
	default:
		if a < b {
			return a
		}
		return b
	}
}

func smallestPositive64(a, b int64) int64 {
	switch {
	case a == 0:
		return b
	case b == 0:
		return a
	default:
		if a < b {
			return a
		}
		return b
	}
}

func mergeNotes(descriptors []Descriptor) []string {
	seen := map[string]bool{}
	var out []string
	for _, d := range descriptors {
		for _, n := range d.Notes {
			if !seen[n] {
				seen[n] = true
				out = append(out, n)
			}
		}
	}
	sort.Strings(out)
	return out
}

// validateDescriptor enforces the invariant that the capability set and the
// support map describe the same thing. A mismatch is a driver or wrapper defect
// that would otherwise show up as a capability check disagreeing with the call
// it guards.
func validateDescriptor(d *Descriptor, who string) {
	for c, level := range d.Support {
		if level == Unsupported {
			panic("iqkvs: " + who + " left " + c.String() +
				" in the support map as unsupported; remove the entry instead")
		}
		if d.Capabilities&c != c {
			panic("iqkvs: " + who + " gives a support level for " + c.String() +
				", which is not in the capability set")
		}
	}
	for _, e := range capabilityEntries() {
		if d.Capabilities&e.cap == 0 {
			continue
		}
		if _, ok := d.Support[e.cap]; !ok {
			panic("iqkvs: " + who + " advertises " + e.name +
				" without a support level; say how well it is supported")
		}
	}
}
