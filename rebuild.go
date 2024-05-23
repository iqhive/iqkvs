package iqkvs

import (
	"slices"
	"sort"
	"strconv"
	"strings"
)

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
//
// It is [ApplyRebuild] over what [Inspect] returns for the inner store, so the
// two refuse the same things and cannot drift apart.
func RebuildDescriptor(inner Store, r Rebuild) Descriptor {
	return ApplyRebuild(Inspect(inner), r)
}

// ApplyRebuild applies a wrapper's changes to a descriptor the wrapper already
// holds, rather than to one it reads from a store.
//
// A wrapper that spreads work across several stores, or fails over between
// them, has no single inner store to hand [RebuildDescriptor]. Its floor is
// what [IntersectDescriptors] says is true of every member, and on top of that
// it must drop and downgrade what its own shape invalidates, under the same
// refusal of anything that strengthens a member and the same final check that
// the capability set and the support map agree. This is that second step, and
// it refuses everything RebuildDescriptor refuses because RebuildDescriptor is
// this function over [Inspect].
//
// Two other ways of getting there work and are refused by name. Editing the
// fields of the value IntersectDescriptors returned by hand is how namespace
// came to advertise a transaction it did not implement: nothing stands between
// a hand-edited descriptor and a capability no member performs, and nothing
// panics when a level is raised. And a shim type implementing [Store] and
// [Inspector] whose data methods panic, built only so that RebuildDescriptor
// will accept a descriptor, is a store that is not one, and it is a trick
// rather than a design.
//
// The descriptor passed in is not modified.
func ApplyRebuild(d Descriptor, r Rebuild) Descriptor {
	d = d.Clone()

	if d.Support == nil {
		d.Support = map[Capability]SupportLevel{}
	}

	if r.Wrapper != "" {
		switch d.Implementation {
		case "":
			d.Implementation = r.Wrapper
		default:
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
	if r.Drop != 0 {
		// A wrapper that takes a capability away takes what the descriptor says
		// about it too. A model and a precision left beside a capability set
		// without CapTTL tell a caller that a key expires in a store where none
		// will; a watch tier left beside one without CapWatch says
		// notifications carry values in a store that sends none; and the same
		// goes for the enumeration, the counters and the transactions. The
		// capability set is what [Require] reads and the fields are what a page
		// renders, and a wrapper is the one thing that routinely makes them
		// disagree, because it removes a capability and forwards everything
		// else.
		d.silenceDropped(r.Drop)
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
		if current := supportOfSet(d, c); level > current {
			panic("iqkvs: " + r.Wrapper + " raises " + c.String() + " from " +
				current.String() + " to " + level.String() +
				"; a wrapper cannot strengthen what the backend does")
		}
		d.Support[c] = level
		// Every key that shares a bit with this one is weakened with it. A
		// support key may carry several capabilities, and one left at its old
		// level after a bit inside it was downgraded is a descriptor that
		// answers two different things about the same capability depending on
		// which key a caller happens to ask with. The composites reach this
		// path by design: they intersect first and downgrade afterwards.
		for key := range d.Support {
			if key != c && key&c != 0 {
				d.Support[key] = WeakerSupport(d.Support[key], level)
			}
		}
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

	// What the two hooks are held to is settled before they run, because both
	// are handed the descriptor and can write anything into it. Add is how a
	// wrapper says it supplies a capability, and it refuses to claim more than
	// emulation; a wrapper that instead wrote the capability into Mutate could
	// claim it as native, which is the hand-edit this function refuses by name
	// three paragraphs above and could not refuse in fact.
	before := d.Clone()

	if r.Limits != nil {
		d.Limits = r.Limits(d.Limits)
	}
	if r.Mutate != nil {
		r.Mutate(&d)
	}
	refuseStrengthening(before, d, r.Wrapper)

	validateDescriptor(&d, r.Wrapper)
	return d
}

// refuseStrengthening panics when a wrapper's own hooks made a descriptor
// promise more than the one they were given.
//
// A wrapper sits above a store and can only take away: it cannot make an
// eventually consistent backend linearizable, or a lossy one durable, or a
// limit larger than the store will accept. Drop, Downgrade and Add each refuse
// that in their own terms, and Limits and Mutate were checked by nothing.
//
// A limit of zero means no known limit, which is weaker than any number, so a
// hook that clears one is loosening what is published rather than strengthening
// what is promised: [MapKeys] clears the key limit because a mapper changes a
// key's length, and [Typed] clears the value limit because a codec changes a
// value's size.
func refuseStrengthening(before, after Descriptor, wrapper string) {
	refuse := func(what string) {
		panic("iqkvs: " + wrapper + " " + what +
			"; a wrapper can take away what a store promises and cannot add to it")
	}
	if added := after.Capabilities &^ before.Capabilities; added != 0 {
		refuse("adds " + added.String() + " in Mutate rather than in Add")
	}
	for c := range after.Support {
		if after.SupportFor(c) > before.SupportFor(c) {
			refuse("raises " + c.String() + " from " + before.SupportFor(c).String() +
				" to " + after.SupportFor(c).String())
		}
	}
	switch {
	case after.Consistency > before.Consistency:
		refuse("raises consistency from " + before.Consistency.String() + " to " + after.Consistency.String())
	case after.Durability > before.Durability:
		refuse("raises durability from " + before.Durability.String() + " to " + after.Durability.String())
	case after.Atomicity > before.Atomicity:
		refuse("raises atomicity from " + before.Atomicity.String() + " to " + after.Atomicity.String())
	}
	for _, l := range limitsRaised(before.Limits, after.Limits) {
		refuse("raises " + l)
	}
}

// limitsRaised names each limit a hook made larger, treating zero as no known
// limit and therefore as weaker than any number.
func limitsRaised(before, after Limits) []string {
	var raised []string
	check := func(name string, was, now int) {
		if was > 0 && now > was {
			raised = append(raised, name+" from "+strconv.Itoa(was)+" to "+strconv.Itoa(now))
		}
	}
	check("the key limit", before.MaxKeyBytes, after.MaxKeyBytes)
	check("the value limit", before.MaxValueBytes, after.MaxValueBytes)
	check("the batch limit", before.MaxBatchOps, after.MaxBatchOps)
	check("the batch size limit", before.MaxBatchBytes, after.MaxBatchBytes)
	return raised
}

// IntersectDescriptors combines several stores' descriptors into one describing
// what is true of all of them.
//
// Wrappers that spread work across stores, or fail over between them, can only
// promise what every member promises. Capabilities intersect, support levels
// and guarantees take the weakest, and limits take the smallest. Members that
// cannot be taken to share an order combine into a store without an ordered
// scan, whatever each of them offers on its own. They can be taken to share
// one only when every member declares a bytewise ordering, whatever their
// drivers, or all of them name one driver and either every one declares a
// custom ordering or every one declares none. A caller of such a wrapper sees
// the guarantees it actually has rather than those of whichever member
// happened to be first.
//
// That includes the fields that say what the store is. The driver of a
// combination is its members' distinct drivers joined by "+", and its
// implementation lists every member, because the wrappers that refuse an
// operation attribute the refusal to the driver they were given, and a
// combination that inherited its first member's name would attribute its own
// refusals to that member. The revision is kept only when every member states
// the same one, because a revision versions one implementation and a
// combination of implementations at different versions has none. The profile
// is the weakest member's, for the same reason every guarantee is.
//
// The result is the floor, not the answer. A wrapper whose shape weakens it
// further applies its own [Rebuild] to it with [ApplyRebuild].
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

		// The profiles are declared from the kind of store that promises least
		// to the kind that promises most, with the undeclared one below them
		// all, so the smaller is the weaker and a member that said nothing
		// leaves the combination saying nothing.
		out.Profile = min(out.Profile, d.Profile)
		out.Consistency = WeakerConsistency(out.Consistency, d.Consistency)
		out.Durability = WeakerDurability(out.Durability, d.Durability)

		if d.Atomicity < out.Atomicity || d.Atomicity == AtomicityUnknown {
			out.Atomicity = d.Atomicity
		}
		if d.Retention != out.Retention {
			// Differing retention means at least one member may discard data,
			// so the combination may. That is right for a combination that
			// spreads keys across its members and for one that fails over
			// between them, and it is not a defect that it is wrong for a
			// tiered store, where an entry leaving the first tier is a miss and
			// a refill rather than a loss: checkpoint 4.7b records that the
			// tiered shape is not an intersection and does not use this rule.
			out.Retention = MayEvict
		}
		if !shareAnOrder(out, d) {
			// Members that cannot be taken to share an order leave the
			// combination no order it can promise: each member that answers
			// an enumeration answers in its own order, and nothing says those
			// orders agree. The ordering alone used to go, and only when the
			// members' orderings differed, so the combination kept an ordered
			// scan from members that each had one, advertising a sorted
			// enumeration nothing said its members share. The support entry
			// goes with the bit in the loop below. An ordering neither member
			// declared stays undeclared. out still carries the first member's
			// driver here, because the combination is named after the loop.
			if out.Ordering != OrderingUnknown || d.Ordering != OrderingUnknown {
				out.Ordering = Unordered
			}
			out.Capabilities &^= CapOrderedScan
			out.Scan.Ordered = false
		}
		if d.CounterEncoding != out.CounterEncoding {
			// Members that encode counters differently cannot share them.
			out.Capabilities &^= CapCounter
			out.CounterEncoding = CounterEncodingNone
		}
		intersectExpiry(&out, d)

		// The support map is settled after everything above has had its say
		// about the capability set, so a capability a rule removed loses its
		// level too. A key leaves when any bit it carries has left, which is
		// the rule a Rebuild's Drop applies: a key is a statement about every
		// bit in it, and keeping it with some of them gone would describe a
		// capability the set no longer has. A key carrying several bits that
		// only this member states is taken in as well, so that which member
		// happened to be first does not decide whether the combination says
		// anything about that set.
		for c, level := range d.Support {
			if _, ok := out.Support[c]; !ok && c&(c-1) != 0 && out.Capabilities.Has(c) {
				out.Support[c] = WeakerSupport(level, supportOfSet(out, c))
			}
		}
		for c := range out.Support {
			if !out.Capabilities.Has(c) {
				delete(out.Support, c)
				continue
			}
			out.Support[c] = WeakerSupport(out.Support[c], supportOfSet(d, c))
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
		out.Watch = WatchDescriptor{
			Tier:                min(out.Watch.Tier, d.Watch.Tier),
			ValueBearing:        out.Watch.ValueBearing && d.Watch.ValueBearing,
			PrevBearing:         out.Watch.PrevBearing && d.Watch.PrevBearing,
			SubjectToCompaction: out.Watch.SubjectToCompaction || d.Watch.SubjectToCompaction,
		}
		if out.TxnIsolation != d.TxnIsolation {
			out.TxnIsolation = min(out.TxnIsolation, d.TxnIsolation)
		}
	}

	if len(descriptors) > 1 {
		out.Driver, out.Implementation, out.Revision = nameCombination(descriptors)
	}
	// Whatever the intersection took out takes its claims with it, by the same
	// rule a wrapper's Drop follows: a member without CapWatch leaves a
	// combination without it, and a watch tier inherited from the first member
	// would be the combination promising notifications no member of it sends.
	out.silenceDropped(^out.Capabilities)

	out.Notes = mergeNotes(descriptors)
	validateDescriptor(&out, "IntersectDescriptors")
	return out
}

// shareAnOrder reports whether two members of a combination can be taken to
// enumerate in one order, which is what lets the combination keep an ordered
// scan.
//
// A bytewise ordering is the same order whichever driver declares it. A custom
// order is the one its driver documents, and an ordering nobody declared is
// whatever its driver does, so two custom orderings, or two undeclared ones,
// are taken to be one order only when both members name the same driver; a
// member naming no driver names nobody who documents its order. An unordered
// member has no order to share.
func shareAnOrder(a, b Descriptor) bool {
	if a.Ordering != b.Ordering {
		return false
	}
	switch a.Ordering {
	case Bytewise:
		return true
	case CustomOrder, OrderingUnknown:
		return a.Driver != "" && a.Driver == b.Driver
	default:
		return false
	}
}

// intersectExpiry combines what two members say about expiry into out.
//
// A combination expires a key only if every member would, so a member that has
// no expiry, by its capability set or by its model, leaves the combination
// with none, and with no claim about it either: a model or a precision beside
// a capability set without [CapTTL] would tell a caller that a key expires
// near the requested time in a store where it may never expire at all.
func intersectExpiry(out *Descriptor, d Descriptor) {
	if out.Capabilities.Has(CapTTL) &&
		out.Expiration != ExpirationUnsupported && d.Expiration != ExpirationUnsupported {
		if d.Expiration != out.Expiration {
			out.Expiration = ApproximateExpiration
		}
		out.TTL = intersectTTL(out.TTL, d.TTL)
		// An expiry shorter than one member's minimum is refused by that
		// member, and one longer than another's maximum by the other, so when
		// the minimum passes the maximum nothing is accepted by both and the
		// combination does not accept expiries at all.
		if out.TTL.Max == 0 || out.TTL.Min <= out.TTL.Max {
			return
		}
	}
	out.Capabilities &^= CapTTL
	out.Expiration = ExpirationUnsupported
	out.TTL = TTLDescriptor{}
}

// intersectTTL returns the expiries both members accept, at the precision both
// can honour. The coarser resolution is the one a caller must wait out before
// an expired key is certainly gone, which is what kvtest.ContractOf reads it
// for, and a combination that published the finer one would have a
// conformance run expecting a key gone while one member still held it.
func intersectTTL(a, b TTLDescriptor) TTLDescriptor {
	return TTLDescriptor{
		Min:        max(a.Min, b.Min),
		Max:        smallestPositive(a.Max, b.Max),
		Resolution: max(a.Resolution, b.Resolution),
	}
}

// supportOfSet returns how well a member supports every capability in c
// together.
//
// A key carrying several bits is a statement about them as a set. A member
// that made the same statement is taken at its word, and one that gave only
// each bit its own level supports the set as well as it supports the weakest
// of them, because the set is only as strong as its weakest part.
func supportOfSet(d Descriptor, c Capability) SupportLevel {
	if !d.Capabilities.Has(c) {
		return Unsupported
	}
	weakest := Native
	for bit := Capability(1); bit != 0 && bit <= c; bit <<= 1 {
		if c&bit != 0 {
			weakest = WeakerSupport(weakest, d.SupportFor(bit))
		}
	}
	// A level stated for the whole set is taken at the weaker of what it says
	// and what its parts say. A set is only as strong as its weakest part, and
	// taking the stated level at its word let a key survive a downgrade of one
	// of the bits inside it: a descriptor then answered native for len and
	// exact len together while answering emulated for exact len alone.
	if level, ok := d.Support[c]; ok {
		return WeakerSupport(level, weakest)
	}
	return weakest
}

// nameCombination names a combination of stores by its members, in the order
// they were given, since for a failover or a tier that order is the one thing
// about the combination a reader most needs to see.
func nameCombination(descriptors []Descriptor) (driver, implementation, revision string) {
	drivers := make([]string, 0, len(descriptors))
	members := make([]string, 0, len(descriptors))
	revision = descriptors[0].Revision
	for _, d := range descriptors {
		if d.Driver != "" && !slices.Contains(drivers, d.Driver) {
			drivers = append(drivers, d.Driver)
		}
		// The member is written the way Descriptor.String writes a driver and
		// its implementation, because an implementation alone often does not
		// say which driver it belongs to.
		switch {
		case d.Implementation == "":
			members = append(members, d.Driver)
		case d.Driver == "":
			members = append(members, d.Implementation)
		default:
			members = append(members, d.Driver+"/"+d.Implementation)
		}
		if d.Revision != revision {
			revision = ""
		}
	}
	return strings.Join(drivers, "+"), strings.Join(members, ", "), revision
}

func intersectLimits(a, b Limits) Limits {
	return Limits{
		MaxKeyBytes:     smallestPositive(a.MaxKeyBytes, b.MaxKeyBytes),
		MaxValueBytes:   smallestPositive(a.MaxValueBytes, b.MaxValueBytes),
		MaxBatchOps:     smallestPositive(a.MaxBatchOps, b.MaxBatchOps),
		MaxBatchBytes:   smallestPositive(a.MaxBatchBytes, b.MaxBatchBytes),
		MaxTxnOps:       smallestPositive(a.MaxTxnOps, b.MaxTxnOps),
		MaxEntries:      smallestPositive(a.MaxEntries, b.MaxEntries),
		ConfigDependent: a.ConfigDependent || b.ConfigDependent,
	}
}

// smallestPositive returns the smaller of two limits, treating zero as "no
// limit" rather than as the smallest possible one. It is generic because an
// expiry's maximum follows the same convention as a size and is a duration.
func smallestPositive[T ~int | ~int64](a, b T) T {
	switch {
	case a == 0:
		return b
	case b == 0:
		return a
	default:
		return min(a, b)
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
	// The other direction: a field still speaking for a capability the set does
	// not carry. A caller reads the bits or reads the fields, and this is where
	// a descriptor about to be handed out stops them disagreeing.
	for _, claim := range d.Claims() {
		panic("iqkvs: " + who + ": " + claim)
	}
}
