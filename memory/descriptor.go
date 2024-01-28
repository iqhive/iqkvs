package memory

import (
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

	caps := iqkvs.CapExists | iqkvs.CapBatch | iqkvs.CapAtomicBatch |
		iqkvs.CapConditional | iqkvs.CapVersion | iqkvs.CapValueCAS |
		iqkvs.CapCounter | iqkvs.CapSwap | iqkvs.CapScan |
		iqkvs.CapWatch | iqkvs.CapWatchValues | iqkvs.CapWatchPrev |
		iqkvs.CapLen | iqkvs.CapExactLen | iqkvs.CapBytes | iqkvs.CapExactBytes |
		iqkvs.CapClear | iqkvs.CapFlush | iqkvs.CapView |
		iqkvs.CapEmptyKey | iqkvs.CapBinaryKey |
		iqkvs.CapPrefixDelete | iqkvs.CapPrefixLen |
		iqkvs.CapImage

	expiration := iqkvs.ExpirationUnsupported
	ttl := iqkvs.TTLDescriptor{}
	if !s.cfg.Expiration.Disabled {
		caps |= iqkvs.CapTTL
		res := s.clock.Resolution()
		if res == 0 {
			expiration = iqkvs.NativeExact
			ttl = iqkvs.TTLDescriptor{Resolution: time.Nanosecond}
		} else {
			// The clock ticks rather than being read, so an expiry is honoured
			// to within one tick. Rounding is up, so the imprecision can only
			// keep a value alive slightly too long.
			expiration = iqkvs.NativeCoarse
			ttl = iqkvs.TTLDescriptor{Min: res, Resolution: res}
		}
	}

	if traits.Snapshot {
		caps |= iqkvs.CapSnapshot | iqkvs.CapConsistentScan
	}
	if traits.Ordered {
		caps |= iqkvs.CapOrderedScan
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
	// caller must be refused. The two are told apart by whether a policy was
	// named, not by whether a bound was set.
	retention := iqkvs.NoEviction
	if s.cfg.Eviction != "" {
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
		Ordering:    orderingOf(traits.Ordered),
		Expiration:  expiration,
		TTL:         ttl,
		Scan: iqkvs.ScanDescriptor{
			Ordered:  traits.Ordered,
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
		Limits: iqkvs.Limits{
			MaxKeyBytes:   s.cfg.MaxKeyBytes,
			MaxValueBytes: s.cfg.MaxValueBytes,
			MaxEntries:    s.cfg.MaxEntries,
		},
	}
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
// as "nothing disappears unless you delete it".
func profileOf(cfg Config) iqkvs.Profile {
	if cfg.Eviction != "" {
		return iqkvs.ProfileCache
	}
	return iqkvs.ProfileVolatileKV
}

func orderingOf(ordered bool) iqkvs.Ordering {
	if ordered {
		return iqkvs.Bytewise
	}
	return iqkvs.Unordered
}
