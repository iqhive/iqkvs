package dynamodb

import (
	"time"

	"github.com/iqhive/iqkvs"
)

// descriptor describes the store from its configuration and the table's.
func (s *Store) descriptor() iqkvs.Descriptor {
	caps := iqkvs.CapTTL | iqkvs.CapExists | iqkvs.CapBatch | iqkvs.CapAtomicBatch | iqkvs.CapConditional |
		iqkvs.CapVersion | iqkvs.CapValueCAS | iqkvs.CapCounter | iqkvs.CapSwap | iqkvs.CapScan |
		iqkvs.CapPersistent | iqkvs.CapDistributed
	support := map[iqkvs.Capability]iqkvs.SupportLevel{}
	for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
		if caps&bit != 0 {
			support[bit] = iqkvs.Native
		}
	}
	// Expiry is judged by this driver on every read, in every condition and
	// in every scan's filter; DynamoDB's own deletion is asynchronous and can
	// take days. Counters are a read and a write conditioned on the version.
	support[iqkvs.CapTTL] = iqkvs.EmulatedStrong
	support[iqkvs.CapCounter] = iqkvs.EmulatedStrong

	consistency := iqkvs.Eventual
	notes := []string{
		"the table's key is a string partition key named pk; the value, the write counter, the key's life and the expiry are the attributes v, ver, life and exp",
		"expiry is judged on every read, condition and scan against this driver's clock; DynamoDB's time to live deletes a lapsed item when it gets to it, which can be days",
		"a scan reads the whole table and filters after reading, whatever its prefix",
		"a batch write puts whole items, which begins a new life for each key; an unprocessed item is reported at its position and not retried",
	}
	switch {
	case s.cfg.ConsistentRead:
		consistency = iqkvs.Linearizable
	default:
		notes = append(notes, "reads are eventually consistent: a read may not see a write that has returned; set ConsistentRead for strongly consistent ones")
	}
	if !s.ttlEnabled {
		notes = append(notes, "the table's time to live does not name exp, so a lapsed item is never physically removed")
	}
	implementation := "dynamodb (" + s.cfg.Table + ")"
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
		Durability:      iqkvs.Replicated,
		Consistency:     consistency,
		Atomicity:       iqkvs.MultiKey,
		Ordering:        iqkvs.Unordered,
		Expiration:      iqkvs.LogicallyEnforced,
		TTL:             iqkvs.TTLDescriptor{Min: time.Second, Resolution: time.Second},
		Scan:            iqkvs.ScanDescriptor{MayMiss: true, ServerSide: true},
		Limits:          s.limits(),
	}
}
