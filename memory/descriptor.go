package memory

import (
	"time"

	"github.com/iqhive/iqkvs"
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
		iqkvs.CapPrefixDelete | iqkvs.CapPrefixLen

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

	retention := iqkvs.NoEviction
	if s.cfg.MaxEntries > 0 {
		// A bounded store rejects rather than evicting, so nothing disappears
		// on its own and this is still NoEviction. Saying otherwise would make
		// a caller who requires no eviction reject a store that never evicts.
		retention = iqkvs.NoEviction
	}

	return iqkvs.Descriptor{
		Driver:          "memory",
		Implementation:  implementation,
		Profile:         iqkvs.ProfileVolatileKV,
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
		Atomicity:   iqkvs.MultiKey,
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

func orderingOf(ordered bool) iqkvs.Ordering {
	if ordered {
		return iqkvs.Bytewise
	}
	return iqkvs.Unordered
}
