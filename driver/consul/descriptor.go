package consul

import "github.com/iqhive/iqkvs"

// descriptor describes the store from its configuration.
func (s *Store) descriptor() iqkvs.Descriptor {
	caps := iqkvs.CapBatch | iqkvs.CapAtomicBatch | iqkvs.CapConditional | iqkvs.CapVersion | iqkvs.CapValueCAS |
		iqkvs.CapCounter | iqkvs.CapSwap | iqkvs.CapScan | iqkvs.CapOrderedScan | iqkvs.CapConsistentScan |
		iqkvs.CapWatch | iqkvs.CapWatchValues | iqkvs.CapLen | iqkvs.CapExactLen | iqkvs.CapBytes | iqkvs.CapExactBytes |
		iqkvs.CapPrefixLen |
		iqkvs.CapPersistent | iqkvs.CapDistributed
	if s.cfg.Prefix != "" {
		caps |= iqkvs.CapClear | iqkvs.CapPrefixDelete
	}
	support := map[iqkvs.Capability]iqkvs.SupportLevel{}
	for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
		if caps&bit != 0 {
			support[bit] = iqkvs.Native
		}
	}
	// A read and a check-and-set at the index read, repeated if refused.
	for _, c := range []iqkvs.Capability{iqkvs.CapValueCAS, iqkvs.CapCounter, iqkvs.CapSwap} {
		support[c] = iqkvs.EmulatedStrong
	}
	// Replace is the same loop; Create is the agent's check-and-set at zero.
	support[iqkvs.CapConditional] = iqkvs.EmulatedStrong

	consistency := iqkvs.Eventual
	notes := []string{
		"a key's version is its modify index; Create and compare-and-swap are the agent's check-and-set, and compare-and-delete is an index check and a delete in one transaction",
		"replace, value compare-and-swap, counters and swap are a read and a check-and-set at the index read",
		"a scan is one listing, answered at one index, so it is a snapshot",
		"a watch compares successive blocking-query listings, so a key written twice between two answers is one event",
		"there is no per-key expiry; a session's TTL releases locks and is not one",
	}
	switch {
	case s.cfg.Consistent:
		consistency = iqkvs.Linearizable
	default:
		notes = append(notes, "reads use the agent's default mode, which can be stale during a leader change; set Consistent for reads through a quorum")
	}
	if s.cfg.Prefix == "" {
		notes = append(notes, "the store has no prefix, so Clear and DeletePrefix of everything are refused")
	}
	implementation := "consul"
	if s.cfg.Prefix != "" {
		implementation += " (" + s.cfg.Prefix + ")"
	}
	if s.cfg.Name != "" {
		implementation = s.cfg.Name + ": " + implementation
	}
	return iqkvs.Descriptor{
		Driver:          driverName,
		Implementation:  implementation,
		Profile:         iqkvs.ProfileCoordinationKV,
		Capabilities:    caps,
		Support:         support,
		Probed:          true,
		Notes:           notes,
		CounterEncoding: iqkvs.DecimalASCII,
		TxnIsolation:    iqkvs.TxnNone,
		Retention:       iqkvs.NoEviction,
		Durability:      iqkvs.Replicated,
		Consistency:     consistency,
		Atomicity:       iqkvs.MultiKey,
		Ordering:        iqkvs.Bytewise,
		Expiration:      iqkvs.ExpirationUnsupported,
		Scan:            iqkvs.ScanDescriptor{Ordered: true, Snapshot: true, ServerSide: true},
		Watch:           iqkvs.WatchDescriptor{Tier: iqkvs.WatchBestEffort, ValueBearing: true},
		Limits:          s.limits(),
	}
}

// Features returns the interfaces this store offers, which excludes Clear and
// DeletePrefix over a store with no prefix.
func (s *Store) Features() iqkvs.FeatureSet {
	return iqkvs.FeatureSetOf(s).Without(^s.desc.Capabilities)
}
