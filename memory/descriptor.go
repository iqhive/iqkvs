package memory

import (
	"strconv"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/memory/internal/engine"
)

// descriptor builds the store's honest description of itself.
//
// It is assembled from the table's traits and the store's configuration rather
// than written out per engine, so a capability cannot be claimed by one engine
// and forgotten by another, and a configuration that removes a capability
// removes it from the descriptor too.
func (s *store) descriptor(kind string) iqkvs.Descriptor {
	traits := s.table.Traits()

	caps := storeCapabilities()

	expiration := iqkvs.ExpirationUnsupported
	ttl := iqkvs.TTLDescriptor{}
	if !s.cfg.Expiration.Disabled {
		caps |= iqkvs.CapTTL
		res := s.clock.Resolution()
		switch res {
		case 0:
			expiration = iqkvs.NativeExact
			ttl = iqkvs.TTLDescriptor{Resolution: time.Nanosecond}
		default:
			// The clock ticks rather than being read, so an expiry is honoured
			// to within one tick while the tick keeps time. A deadline is
			// measured from a reading taken at the write and rounds up, so
			// the imprecision can only keep a value alive too long, and the
			// answers about a deadline take a reading of their own; see
			// [store.Expiration].
			expiration = iqkvs.NativeCoarse
			ttl = iqkvs.TTLDescriptor{Min: res, Resolution: res}
		}
		if !s.reclaimsInBackground {
			// The clock decides when an entry stops being visible, and the two
			// models above are about that. Which of them applies is a different
			// question from whether the backend removes anything, and this
			// store answers no: the strategy [ExpirationConfig.Sweeper] named
			// reclaims nothing of its own accord, so an expired entry is
			// filtered out of every read and goes on occupying space until it
			// is overwritten or somebody calls Sweep. That is the whole of what
			// [iqkvs.LogicallyEnforced] says, and saying native instead told a
			// caller the backend was expiring keys that it was not. The clock's
			// resolution stays in the TTL descriptor because it still decides
			// when a read stops seeing the entry.
			expiration = iqkvs.LogicallyEnforced
		}
	}

	if traits.Snapshot {
		caps |= iqkvs.CapSnapshot | iqkvs.CapConsistentScan
	}

	// Ordered iteration is the caller having asked for it and the table
	// actually doing it, which is one question rather than two; see
	// [orderedScan]. Everything below that describes an enumeration reads this
	// one answer, because a capability set that offered an ordered scan while
	// the ordering field said unordered would be a store disagreeing with
	// itself in the one document a caller reads instead of the source.
	ordered := orderedScan(s.cfg, traits)

	var notes []string
	if !s.cfg.Expiration.Disabled && !s.reclaimsInBackground {
		// What a caller has to do differently is not in any field of the
		// descriptor, so it is said here. The model above tells them the
		// backend reclaims nothing; this tells them what to do about it.
		notes = append(notes, "expiry is enforced on read only: the configured reclamation "+
			"strategy never frees an expired entry by itself, so memory is returned when the "+
			"key is overwritten, when Sweep is called, or when a bound would otherwise have "+
			"refused a write")
	}
	if s.cfg.Admission != "" {
		// The read cost is here because no field of the descriptor carries one,
		// and because this is the one option in this package that a caller pays
		// for on the read path rather than on the write path. What it buys is in
		// [Config.Admission]; what it costs is a word written per read that
		// finds an entry, plus the filter's own counting on a sample of those.
		// The figure belongs to the machine it was taken on, so the suite is
		// named instead of quoted.
		notes = append(notes, "admission filter "+strconv.Quote(s.cfg.Admission)+
			": a write that would displace a resident entry is weighed against it and may be "+
			"refused with ErrNotAdmitted, and a read that finds an entry pays the filter's read "+
			"sampling; BenchmarkGetWithAndWithoutAnAdmissionFilter is what measures the read")
	}
	if note := s.counters.Note(); note != "" {
		// What a caller who reads Stats gets on the read side is in no field
		// of the descriptor, so the mode that counts says it here, in its own
		// words: what a read paid, and whether the figures are counts or
		// estimates. A sampled Hits read as a count is the misreading the note
		// exists to prevent, and a store with statistics off carries no note
		// because it reports nothing and Stats.ReadAccounting already says so.
		notes = append(notes, note)
	}
	if ordered {
		caps |= iqkvs.CapOrderedScan
		// What the order costs is stated here because no field of the
		// descriptor carries a write cost, and a caller comparing an ordered
		// store with an unordered one is choosing between two write costs
		// whether or not anybody has told them so. It says which way the cost
		// moves and names the suite that measures it rather than quoting a
		// figure, because a figure belongs to the machine and the configuration
		// it was taken on.
		notes = append(notes, "ordered scan: keys are enumerated in bytewise order, and a write "+
			"maintains that order as well as storing the entry, so this store is in the ordered "+
			"write-cost class; the B-RM suites measure what the order costs a write")
	}

	support := map[iqkvs.Capability]iqkvs.SupportLevel{}
	for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
		if caps&bit != 0 {
			support[bit] = iqkvs.Native
		}
	}

	implementation := kind + " (" + traits.Name + ")"
	if s.cfg.Name != "" {
		implementation = s.cfg.Name + ": " + implementation
	}

	// A bound alone is not eviction. A store that rejects at its bound loses
	// nothing it accepted, so a caller who required no eviction should still be
	// given it; a store that discards to make room does lose things, and that
	// caller must be refused. The two are told apart by whether the table this
	// configuration selects evicts, not by whether a bound was set.
	//
	// That is the same question [newStore] asks before it stands the store's
	// own admission gate down, and asking it here through the same function is
	// what stops the store being gated as one thing and described as the other.
	// A policy named alongside a table that never evicts described a store as a
	// cache that then kept every key it was given; [Config.Validate] refuses
	// that pair now, so this cannot be reached with a policy the table will not
	// run.
	retention := iqkvs.NoEviction
	if s.cfg.evicts() {
		retention = iqkvs.MayEvict
	}

	return iqkvs.Descriptor{
		Driver:          "memory",
		Implementation:  implementation,
		Profile:         profileOf(s.cfg),
		Capabilities:    caps,
		Support:         support,
		Probed:          true,
		CounterEncoding: iqkvs.DecimalASCII,
		TxnIsolation:    iqkvs.TxnNone,
		Retention:       retention,
		// The data lives in this process and nowhere else. It is not durable in
		// any sense, and a store that said otherwise would be inviting somebody
		// to rely on it.
		Durability: iqkvs.ProcessLocal,
		// Every operation is linearizable within this process, which is the
		// strongest an in-process store can offer and says nothing about any
		// other process.
		Consistency: iqkvs.ProcessLinearizable,
		Atomicity:   atomicityOf(traits),
		Ordering:    orderingOf(ordered),
		Expiration:  expiration,
		TTL:         ttl,
		Notes:       notes,
		Scan: iqkvs.ScanDescriptor{
			Ordered:  ordered,
			Snapshot: traits.Snapshot,
			// A walk that is not a snapshot may miss a key written into a shard
			// it has already passed. Saying so is the difference between a scan
			// a caller can reason about and one they will be surprised by.
			MayMiss:    !traits.RangeIsConsistent && !traits.Snapshot,
			ServerSide: true,
		},
		Watch: iqkvs.WatchDescriptor{
			// Nothing is missed while a subscription is live. Nothing is
			// retained for one that is not: there is no history to resume from.
			Tier:         iqkvs.WatchCompleteWhileConnected,
			ValueBearing: true,
			PrevBearing:  true,
		},
		// Not the configured limits alone. A store that reported no limit and
		// then refused a value at sixteen megabytes was taking what it could
		// not save, and a caller reads a zero here as permission to send
		// anything. [maxItemBytes] is the same function the write path refuses
		// on, so what is published here is what is actually enforced.
		Limits: iqkvs.Limits{
			MaxKeyBytes:   maxItemBytes(s.cfg.MaxKeyBytes, caps),
			MaxValueBytes: maxItemBytes(s.cfg.MaxValueBytes, caps),
			MaxEntries:    s.cfg.MaxEntries,
		},
	}
}

// storeCapabilities is what every store this package builds offers, whatever
// its engine, its constructor and its configuration.
//
// It is separate from [store.descriptor] because the write path needs one bit
// of it. A store whose contents can be written out as an image is bound by what
// an image can name, and the refusal at the write and the limit in the
// descriptor have to be the same answer to the same question rather than two
// answers that agree until somebody edits one of them.
//
// It is a function and not a package-level variable, because a package-level
// table is mutable state whatever the intention, and a constant expression is
// something the compiler can fold away at every call.
func storeCapabilities() iqkvs.Capability {
	return iqkvs.CapExists | iqkvs.CapBatch | iqkvs.CapAtomicBatch |
		iqkvs.CapConditional | iqkvs.CapVersion | iqkvs.CapValueCAS |
		iqkvs.CapCounter | iqkvs.CapSwap | iqkvs.CapScan |
		iqkvs.CapWatch | iqkvs.CapWatchValues | iqkvs.CapWatchPrev |
		iqkvs.CapLen | iqkvs.CapExactLen | iqkvs.CapBytes | iqkvs.CapExactBytes |
		iqkvs.CapClear | iqkvs.CapFlush | iqkvs.CapView |
		iqkvs.CapEmptyKey | iqkvs.CapBinaryKey |
		iqkvs.CapPrefixDelete | iqkvs.CapPrefixLen |
		iqkvs.CapImage
}

// maxItemBytes is the largest key, or the largest value, a store with these
// capabilities and this configured limit will accept.
//
// Zero in means the caller configured no limit of their own, and zero out would
// mean the store has none, which is what both [Config.MaxKeyBytes] and
// [iqkvs.Limits] mean by zero. A store whose contents can be written out as an
// image has one whatever the caller configured: it cannot keep a key or a value
// of more than [MaxImageItemBytes] bytes, because an index record names one by
// packing a length into twenty-four bits. An item of exactly that many bytes is
// kept, returned at full length and saved, and one byte more is refused, so the
// bound is the largest length that works rather than the first that does not.
// Publishing zero was publishing permission to send what the store would refuse.
//
// A configured limit larger than the bound does not arrive here at all, because
// [Config.Validate] refuses it and every constructor panics on it rather than
// narrowing a caller's number in silence. The bound is still applied to what
// does arrive, so that the number published can never be one the image format
// could not name, whatever door is added next.
//
// The image bound is read from the capability rather than applied
// unconditionally, because a store that does not offer imaging is not
// constrained by the image format and should not publish its limit. Every store
// this package builds does offer it, since SaveImage and LoadImage are methods
// on the shared front end rather than on one engine, so the bound is in force
// on all four constructors today. Asking the capability is what keeps that an
// observation about the capability set rather than an assumption about the
// package.
func maxItemBytes(configured int, caps iqkvs.Capability) int {
	bound, _ := itemBound(caps)
	if bound == 0 {
		return configured
	}
	if configured > 0 && configured < bound {
		return configured
	}
	return bound
}

// itemBound is the largest key, or the largest value, that a store with these
// capabilities can keep however it is configured, together with the reason it
// can keep no more. Zero, with an empty reason, means that nothing about these
// capabilities bounds an item.
//
// The number and the reason are returned together because they are one fact. A
// refusal that takes the number from here and writes the reason out by hand is
// false from the moment a second capability bounds an item: the number would
// follow the new capability and the sentence would go on explaining the image
// format. That is a check asking one question and reporting the answer to
// another, which is the defect [Config.Validate] was carrying one level up, and
// keeping the pair together is what stops it reappearing one level down.
//
// A second bounding capability is added as another arm here, keeping whichever
// bound is the smaller along with the reason that goes with it, and both
// [maxItemBytes] and [checkItemBytes] follow it without being touched.
//
// The reason is a clause and not a sentence, because it is quoted inside a
// sentence that names the caller's field and their number.
func itemBound(caps iqkvs.Capability) (bound int, why string) {
	if caps&iqkvs.CapImage != 0 {
		return MaxImageItemBytes, "a store whose contents can be written out as an image " +
			"names an item by a length packed into twenty-four bits"
	}
	return 0, ""
}

// A configured item limit must agree with the capabilities of the store being
// constructed. Reading a package-wide byte-store constant would impose image
// bounds even on a representation that cannot save or load an image.
func checkItemBytes(cfg Config, caps iqkvs.Capability) error {
	bound, why := itemBound(caps)
	if bound == 0 {
		return nil
	}
	if cfg.MaxKeyBytes > bound {
		return configErr("MaxKeyBytes is " + strconv.Itoa(cfg.MaxKeyBytes) + ", and " + why +
			", so this store holds at most " + strconv.Itoa(bound) + " bytes in a key")
	}
	if cfg.MaxValueBytes > bound {
		return configErr("MaxValueBytes is " + strconv.Itoa(cfg.MaxValueBytes) + ", and " + why +
			", so this store holds at most " + strconv.Itoa(bound) + " bytes in a value")
	}
	return nil
}

// atomicityOf reports what a multi-key write actually promises.
//
// An atomic batch here is indivisible against other writers on every engine.
// Whether a concurrent reader can observe it half applied depends on the
// table: one that partitions its data publishes one partition at a time, so a
// reader walking between two publications sees the earlier ones changed and
// the later ones not.
//
// This used to be MultiKey unconditionally. That is a promise to a caller,
// through a field whose documentation says several keys change indivisibly
// regardless of placement, and it was not true of the shipping engine.
// MultiKeyScoped is the honest answer for a partitioned table: the scope is the
// shard, and a batch inside one shard is indivisible to everybody.
func atomicityOf(traits engine.Traits) iqkvs.Atomicity {
	if traits.BatchIsolated {
		return iqkvs.MultiKey
	}
	return iqkvs.MultiKeyScoped
}

// profileOf summarises what kind of store this is in one word.
//
// A store that discards entries to make room is a cache and says so, because
// the profile is the first thing a caller reads and "volatile key-value" reads
// as "nothing disappears unless you delete it". It is the selected table that
// decides, through [Config.evicts], and not the policy field on its own, for
// the reason the retention above gives.
func profileOf(cfg Config) iqkvs.Profile {
	if cfg.evicts() {
		return iqkvs.ProfileCache
	}
	return iqkvs.ProfileVolatileKV
}

// orderedScan reports whether this store really does enumerate keys in bytewise
// order, which is the caller having asked for it and the table being able to do
// it.
//
// Both halves are needed and the conjunction is the whole of it.
// [Config.OrderedScan] on its own is a request, and a descriptor built from a
// request claims an ordering from a table that visits keys in whatever order it
// holds them, which is a capability taken from the configuration rather than
// from what the store does; that is the finding the last round opened with, in
// this file. The trait on its own is the other half, and it is not enough
// either, because ordering is paid for on every write and a store should not be
// described as having bought something its caller did not ask for.
//
// [store.refuseScan] asks this same function when it decides whether a reverse
// enumeration can be served, so what a store serves and what its descriptor
// claims are one answer rather than two that can drift apart. That stopped
// being hypothetical the day [EngineRMK] landed: a table that orders because
// some other configuration asked it to, under a store whose caller did not ask,
// is a store whose capability set offers no ordered scan while the trait alone
// would accept a reverse one. TestAStoreDoesNotServeAnOrderItsDescriptorDoesNotClaim
// builds that store and holds the two together.
func orderedScan(cfg Config, traits engine.Traits) bool {
	return cfg.OrderedScan && traits.Ordered
}

func orderingOf(ordered bool) iqkvs.Ordering {
	if ordered {
		return iqkvs.Bytewise
	}
	return iqkvs.Unordered
}
