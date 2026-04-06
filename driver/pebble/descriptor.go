package pebble

import (
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/envelope"
)

// descriptor describes the store from its configuration. Nothing here is a
// server's setting, so nothing is probed and nothing is unknown.
func (s *Store) descriptor() iqkvs.Descriptor {
	caps := iqkvs.CapTTL | iqkvs.CapExists | iqkvs.CapBatch | iqkvs.CapAtomicBatch |
		iqkvs.CapConditional | iqkvs.CapVersion | iqkvs.CapValueCAS | iqkvs.CapCounter |
		iqkvs.CapSwap | iqkvs.CapScan | iqkvs.CapOrderedScan | iqkvs.CapConsistentScan | iqkvs.CapSnapshot | iqkvs.CapView |
		iqkvs.CapPersistent | iqkvs.CapLen | iqkvs.CapExactLen | iqkvs.CapBytes | iqkvs.CapExactBytes |
		iqkvs.CapClear | iqkvs.CapFlush | iqkvs.CapEmptyKey | iqkvs.CapBinaryKey |
		iqkvs.CapPrefixDelete | iqkvs.CapPrefixLen

	support := map[iqkvs.Capability]iqkvs.SupportLevel{}
	for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
		if caps&bit != 0 {
			support[bit] = iqkvs.Native
		}
	}
	// Pebble has no read-modify-write. These are a read and a write under a
	// lock on the key, which is atomic because Pebble's directory lock means no
	// other process writes: the lock covers every writer there is. Composed,
	// and composed strongly.
	for _, c := range []iqkvs.Capability{
		iqkvs.CapConditional, iqkvs.CapVersion, iqkvs.CapValueCAS, iqkvs.CapCounter, iqkvs.CapSwap,
	} {
		support[c] = iqkvs.EmulatedStrong
	}
	// Expiry is a deadline in the value's envelope, checked on every read.
	support[iqkvs.CapTTL] = iqkvs.EmulatedStrong

	durability := iqkvs.Fsynced
	notes := []string{
		"expiry is enforced on read from a deadline stored with the value; an expired record occupies space until Sweep removes it",
		"conditional writes, compare-and-swap, swap and counters are a read and a write under a lock on the key, which is atomic because Pebble's directory lock excludes every other writer",
	}
	if s.cfg.NoSync {
		durability = iqkvs.OSBuffered
		notes = append(notes,
			"NoSync is on: a write that returned is in the write-ahead log the operating system holds, not on the disk")
	}
	if s.cfg.ReadOnly {
		notes = append(notes, "the store was opened read-only; every write returns an unsupported error")
	}

	implementation := "pebble (" + s.dir + ")"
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
		TxnIsolation:    iqkvs.TxnNone,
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
			Snapshot:   true,
			ServerSide: true,
		},
		Limits: s.limits(),
	}
}
