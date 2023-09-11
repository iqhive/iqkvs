package file

import (
	"time"

	"github.com/iqhive/iqkvs"
)

// descriptor builds the store's honest description of itself.
//
// It is assembled from the configuration rather than written as a constant, so
// that a setting which removes a capability removes it from the descriptor too.
func (s *Store) descriptor() iqkvs.Descriptor {
	caps := iqkvs.CapExists | iqkvs.CapTTL | iqkvs.CapBatch |
		iqkvs.CapConditional | iqkvs.CapVersion | iqkvs.CapValueCAS |
		iqkvs.CapCounter | iqkvs.CapSwap | iqkvs.CapScan |
		iqkvs.CapLen | iqkvs.CapExactLen | iqkvs.CapBytes | iqkvs.CapExactBytes |
		iqkvs.CapClear | iqkvs.CapFlush | iqkvs.CapView |
		iqkvs.CapPersistent | iqkvs.CapEmptyKey | iqkvs.CapBinaryKey |
		iqkvs.CapPrefixDelete | iqkvs.CapPrefixLen

	notes := []string{
		"Every value is one file. One inode per key makes a store of many small keys expensive on disk and slow to enumerate.",
		"Enumeration is in digest order, not key order. Config.Ordered makes that order stable between runs; it does not make it sorted by key.",
		"Len, Bytes and Scan walk the whole directory tree, so they cost time proportional to the number of keys.",
		"There is no journal and no compaction. A crash leaves every value either wholly written or wholly absent, and nothing else is recovered.",
	}

	durability := iqkvs.Fsynced
	if !s.cfg.syncing() {
		durability = iqkvs.OSBuffered
		notes = append(notes,
			"Sync is off: a write that returned has reached the operating system, not the disk. A power loss can lose it.")
	}
	if s.cfg.ReadOnly {
		notes = append(notes, "The store was opened read-only; every write returns an unsupported error.")
	}

	support := map[iqkvs.Capability]iqkvs.SupportLevel{}
	for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
		if caps&bit != 0 {
			support[bit] = iqkvs.Native
		}
	}

	implementation := "file (" + s.dir + ")"
	if s.cfg.Name != "" {
		implementation = s.cfg.Name + ": " + implementation
	}

	return iqkvs.Descriptor{
		Driver:         driverName,
		Implementation: implementation,
		Profile:        iqkvs.ProfileDurableKV,
		Capabilities:   caps,
		Support:        support,
		// Nothing was probed because nothing needed to be: the capabilities
		// here are properties of this code, not of a server's configuration.
		Probed:          true,
		CounterEncoding: iqkvs.DecimalASCII,
		TxnIsolation:    iqkvs.TxnNone,
		Retention:       iqkvs.NoEviction,
		Durability:      durability,
		// One process holds the directory's lock, so every operation is
		// ordered by this process's own locks.
		Consistency: iqkvs.ProcessLinearizable,
		// Each key's file is replaced atomically. Nothing groups two keys.
		Atomicity: iqkvs.SingleKey,
		Ordering:  iqkvs.Unordered,
		// Expiry is stored as a unix second and is enforced on read, so a key
		// past its expiry is gone from the caller's point of view even though
		// its file is still there until a sweep or an overwrite.
		Expiration: iqkvs.NativeCoarse,
		TTL: iqkvs.TTLDescriptor{
			Min:        time.Second,
			Resolution: time.Second,
		},
		Scan: iqkvs.ScanDescriptor{
			Ordered:  false,
			Snapshot: false,
			// A walk reads directory entries as it goes, so a key written into
			// a directory already passed is not yielded.
			MayMiss: true,
			// Filtering happens here, over entries read from the filesystem.
			ServerSide: false,
		},
		Limits: iqkvs.Limits{
			MaxKeyBytes:   s.cfg.MaxKeyBytes,
			MaxValueBytes: int(min(s.cfg.MaxValueBytes, int64(maxValueBytes))),
		},
		Notes: notes,
	}
}
