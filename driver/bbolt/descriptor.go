package bbolt

import (
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/envelope"
)

// descriptor describes the store from its configuration. Nothing here is a
// server's setting, so nothing is probed and nothing is unknown.
func (s *Store) descriptor() iqkvs.Descriptor {
	caps := iqkvs.CapTTL | iqkvs.CapExists | iqkvs.CapBatch | iqkvs.CapAtomicBatch |
		iqkvs.CapConditional | iqkvs.CapVersion | iqkvs.CapValueCAS | iqkvs.CapCounter |
		iqkvs.CapSwap | iqkvs.CapScan | iqkvs.CapOrderedScan | iqkvs.CapTxn | iqkvs.CapView |
		iqkvs.CapPersistent | iqkvs.CapLen | iqkvs.CapExactLen | iqkvs.CapBytes | iqkvs.CapExactBytes |
		iqkvs.CapClear | iqkvs.CapFlush | iqkvs.CapBinaryKey | iqkvs.CapPrefixDelete | iqkvs.CapPrefixLen

	support := map[iqkvs.Capability]iqkvs.SupportLevel{}
	for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
		if caps&bit != 0 {
			support[bit] = iqkvs.Native
		}
	}
	// Expiry is a deadline in the value's envelope, checked on every read in
	// the same transaction as the read. That keeps the guarantee — a key is
	// never served after its expiry — while the reclamation is a Sweep rather
	// than bbolt's own, so it is composed, and composed strongly.
	support[iqkvs.CapTTL] = iqkvs.EmulatedStrong

	durability := iqkvs.Fsynced
	notes := []string{
		"expiry is enforced on read from a deadline stored with the value; an expired record occupies the file until Sweep removes it",
		"a scan reads a page per transaction and is not a snapshot, so that a write made from inside the caller's loop cannot deadlock against it",
		"Txn's function must reach the store only through its Tx: bbolt's writer lock is not reentrant",
	}
	if s.cfg.NoSync {
		durability = iqkvs.OSBuffered
		notes = append(notes,
			"NoSync is on: a write that returned has reached the operating system, not the disk, and bbolt says a crash can corrupt the file")
	}
	if s.cfg.ReadOnly {
		notes = append(notes, "the store was opened read-only; every write returns an unsupported error")
	}

	implementation := "bbolt (" + s.path + ")"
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
		CounterEncoding: iqkvs.DecimalASCII,
		TxnIsolation:    iqkvs.Serializable,
		Retention:       iqkvs.NoEviction,
		Durability:      durability,
		Consistency:     iqkvs.ProcessLinearizable,
		Atomicity:       iqkvs.MultiKey,
		Ordering:        iqkvs.Bytewise,
		Expiration:      iqkvs.LogicallyEnforced,
		TTL: iqkvs.TTLDescriptor{
			Min:        envelope.Resolution,
			Resolution: envelope.Resolution,
		},
		Scan: iqkvs.ScanDescriptor{
			Ordered:    true,
			ServerSide: true,
		},
		Limits: s.limits(),
	}
}
