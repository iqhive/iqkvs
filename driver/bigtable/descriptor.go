package bigtable

import "github.com/iqhive/iqkvs"

// descriptor describes the store from its configuration.
//
// Nothing here is asked of the server. The two things a server could settle
// are settled by configuration instead, and the descriptor says so: whether
// the app profile routes to one cluster or several, which the data API cannot
// report, and the table's garbage-collection policies, which only the admin
// API can read and this driver does not hold an admin client.
func (s *Store) descriptor() iqkvs.Descriptor {
	caps := iqkvs.CapExists | iqkvs.CapBatch | iqkvs.CapConditional | iqkvs.CapValueCAS | iqkvs.CapCounter |
		iqkvs.CapScan | iqkvs.CapOrderedScan | iqkvs.CapPersistent | iqkvs.CapDistributed | iqkvs.CapBinaryKey

	support := map[iqkvs.Capability]iqkvs.SupportLevel{}
	for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
		if caps&bit != 0 {
			support[bit] = iqkvs.Native
		}
	}

	consistency := iqkvs.Linearizable
	notes := []string{
		"a key is a row; its value is the latest cell of " + s.cfg.Family + ":" + s.cfg.Qualifier +
			", and every write replaces the column's cells with one written at the server's timestamp",
		"there is no per-key expiry; a column family's garbage-collection policy is not one and is never presented as one",
		"a scan is a sequence of row-range reads, not a snapshot",
		"a batch is ApplyBulk: each row is atomic, the batch is not",
		"the table's garbage-collection policies are not read; a policy that removes the latest cell removes the key",
	}
	switch {
	case s.cfg.IncumbentCounters:
		notes = append(notes, "counters are kept in the value column, as the incumbent kept them; "+
			"a value of exactly eight bytes can be incremented as a counter")
	default:
		notes = append(notes, "counters are kept in "+s.cfg.CounterFamily+":"+s.cfg.CounterQualifier+
			", a column of their own; an ordinary read of a counter returns its eight big-endian bytes")
	}
	if s.cfg.MultiCluster {
		consistency = iqkvs.Eventual
		notes = append(notes, "the app profile routes to several clusters, so a read may not see a write made through another")
	}

	implementation := "bigtable (" + s.Location().String() + ")"
	if s.cfg.Name != "" {
		implementation = s.cfg.Name + ": " + implementation
	}

	return iqkvs.Descriptor{
		Driver:          driverName,
		Implementation:  implementation,
		Profile:         iqkvs.ProfileDurableKV,
		Capabilities:    caps,
		Support:         support,
		Probed:          true,
		Notes:           notes,
		CounterEncoding: iqkvs.CounterEncodingNative,
		TxnIsolation:    iqkvs.TxnNone,
		Retention:       iqkvs.RetentionBackendConfigured,
		Durability:      iqkvs.Replicated,
		Consistency:     consistency,
		Atomicity:       iqkvs.SingleKey,
		Ordering:        iqkvs.Bytewise,
		Expiration:      iqkvs.ExpirationUnsupported,
		Scan: iqkvs.ScanDescriptor{
			Ordered:    true,
			MayMiss:    true,
			ServerSide: true,
		},
		Limits: s.limits(),
	}
}
