package firestore

import (
	"time"

	"github.com/iqhive/iqkvs"
)

// descriptor describes the store from its configuration and the three
// answers Open's probes gave. It performs no input or output and is computed
// once, so it is constant for the store's life.
func (s *Store) descriptor() iqkvs.Descriptor {
	caps := iqkvs.CapExists | iqkvs.CapBatch | iqkvs.CapAtomicBatch | iqkvs.CapConditional |
		iqkvs.CapVersion | iqkvs.CapValueCAS | iqkvs.CapCounter | iqkvs.CapSwap | iqkvs.CapScan |
		iqkvs.CapConsistentScan | iqkvs.CapTTL | iqkvs.CapLen | iqkvs.CapBytes | iqkvs.CapTxn |
		iqkvs.CapPersistent | iqkvs.CapDistributed
	// A raw key is a document ID, which is UTF-8 and never empty.
	if !s.keys.raw() {
		caps |= iqkvs.CapBinaryKey | iqkvs.CapEmptyKey
	}
	ordered := s.reverse != ReverseScanRefuse
	if ordered {
		caps |= iqkvs.CapOrderedScan
	}
	if s.exactLen {
		caps |= iqkvs.CapExactLen
	}

	support := map[iqkvs.Capability]iqkvs.SupportLevel{}
	for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
		if caps&bit != 0 {
			support[bit] = iqkvs.Native
		}
	}
	// Composed from a read and a commit on the update time the read saw,
	// which is atomic: the server's precondition cannot test whether a
	// document has lapsed, so absence and the value comparisons are decided
	// by the read and held by the update time.
	for _, c := range []iqkvs.Capability{
		iqkvs.CapConditional, iqkvs.CapVersion, iqkvs.CapValueCAS, iqkvs.CapCounter, iqkvs.CapSwap, iqkvs.CapTTL,
	} {
		support[c] = iqkvs.EmulatedStrong
	}
	if s.reverse == ReverseScanOffset {
		support[iqkvs.CapOrderedScan] = iqkvs.EmulatedStrong
	}
	// Sizer brings the bytes bit with it, and Firestore reports no size for a
	// collection, so Bytes returns -1 and says it does not know.
	support[iqkvs.CapBytes] = iqkvs.Unknown

	layout := "a key is a document whose ID is \"k\" and the key's " + string(s.cfg.KeyEncoding) +
		" encoding, which keeps byte order; its value is the bytes field v, its expiry the timestamp field e, absent for a persistent key, " +
		"and w a byte naming the key encoding and a nonce every write sets anew"
	if s.keys.raw() {
		layout = "a key is a document whose ID is the key itself; keys are UTF-8 of 1 to 1500 bytes without '/', not '.' or '..' " +
			"and not __x__ at five bytes or more, and others are refused before any request; its value is the bytes field v, " +
			"its expiry the timestamp field e, absent for a persistent key, and w a byte naming the key encoding and a nonce every write sets anew"
	}
	notes := []string{
		layout,
		"expiry is judged against this process's clock on every read, condition, scan and count; " +
			"a Firestore TTL policy on e only reclaims space, typically within a day, and is not needed for correctness",
		"a version is the document's update time; every write carries a fresh nonce, so every write moves it, rewriting identical content included",
		"conditional writes, compare-and-swap on a value, swaps, counters and expiry changes are a read and a commit on the update time it saw, repeated up to CASAttempts times when another writer got there first",
		"every scan reads at the read time of its first page, so it observes one point in time, and ends with a timeout rather than outlive Firestore's one-hour read window",
		"a non-atomic batch write may apply out of order; a key named twice is sent in a later request",
		"Config.Emulator is the only way to reach an emulator; Open refuses when FIRESTORE_EMULATOR_HOST is set and Emulator is empty, and never connects to the address that variable holds",
		"sequential keys become adjacent document IDs, which Firestore's guidance says to avoid under heavy write load; put a well-distributed prefix in front of them",
		"no client retries: a failed write is reported, ambiguous where it may have been applied, and never re-sent",
		"on a production database a write to a document an open transaction has read waits for the transaction, about twenty seconds when it was observed on one database, " +
			"and then fails as a conflict, not applied, or ends at a shorter caller deadline as ambiguous; a non-atomic batch write reports such a write as a timeout, ambiguous",
		"recommended index configuration, which this driver does not create: exempt v and w from single-field indexing, and keep e indexed if Len should be exact",
	}
	switch s.reverse {
	case ReverseScanNative:
		notes = append(notes, "a reverse scan is a descending query on the document name")
	case ReverseScanOffset:
		notes = append(notes, "a reverse scan counts its range and reads each page ascending with an offset, all at one read time; "+
			"Firestore reads every document it skips, so each page costs as much as the range below it; "+
			"a production database serves the native descending query once a __name__ descending index exists for the collection group, which this driver does not create")
	default:
		notes = append(notes, "reverse scans are refused by configuration, and with them ranges and the ordered-scan claim")
	}
	switch {
	case s.exactLen:
		notes = append(notes, "Len counts the key space and subtracts the lapsed documents, both at one read time")
	default:
		notes = append(notes, "the expiry field e is not queryable, so Len counts lapsed documents Firestore has not yet reclaimed and is not exact")
	}
	if s.keys.raw() {
		notes = append(notes, "every string document ID in the collection is in the key space: a write updates only the fields v, e and w, "+
			"which are this driver's, and keeps any other; a document that is not in this driver's layout is reported as corrupt by every read, "+
			"ends a scan that reaches it, is counted by Len and is never overwritten by a conditional write")
	}
	notes = append(notes, "a collection keeps one key encoding for its life; a document written under another encoding is reported as corrupt, "+
		"and Open refuses a collection whose first document shows one, or, under an encoded key, the w without an encoding byte an earlier build of this driver wrote")
	if s.cfg.Client != nil {
		notes = append(notes, "the client is lent: its own gRPC retry policy, its library logging, which writes keys and values, "+
			"and its OpenTelemetry instrumentation, whose spans carry the server's messages and so document names, are the lender's")
	}
	if s.lentConn {
		notes = append(notes, "the gRPC connection is lent through ClientOptions and Close leaves it open: "+
			"its transport security, its gRPC retry policy and its interceptors are the lender's")
	}

	ordering := iqkvs.Bytewise
	if !ordered {
		ordering = iqkvs.Unordered
	}
	implementation := "firestore (" + s.collection + ")"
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
		Durability:      iqkvs.Replicated,
		Consistency:     iqkvs.Linearizable,
		Atomicity:       iqkvs.MultiKey,
		Ordering:        ordering,
		Expiration:      iqkvs.LogicallyEnforced,
		TTL:             iqkvs.TTLDescriptor{Min: time.Millisecond, Resolution: time.Millisecond},
		Scan: iqkvs.ScanDescriptor{
			Ordered:    ordered,
			Snapshot:   true,
			ServerSide: true,
		},
		Limits: s.limits(),
	}
}
