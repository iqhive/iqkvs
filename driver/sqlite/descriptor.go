package sqlite

import (
	"strconv"

	"github.com/iqhive/iqkvs"
)

// What the store reports itself as.
const (
	// driverName is the descriptor's Driver, Version.Driver and the name in
	// every error.
	driverName = "sqlite"
	// ncrucesVersion is the go-sqlite3 release go.mod pins, for the
	// descriptor's implementation; a test holds it to go.mod.
	ncrucesVersion = "v0.35.6"
)

// descriptor composes the store's description: the base, what the core
// offers over this engine's statements, and the durability notes.
func (s *Store) descriptor() iqkvs.Descriptor {
	d := s.baseDescriptor()
	s.core.Describe(&d)
	s.describeDurability(&d)
	return d
}

// baseDescriptor describes what every store has. Nothing in it is a
// server's setting, so nothing is unknown: every pragma it rests on was set
// and read back at Open, and Probed says so.
func (s *Store) baseDescriptor() iqkvs.Descriptor {
	caps := iqkvs.CapEmptyKey | iqkvs.CapBinaryKey
	profile := iqkvs.ProfileDurableKV
	durability := iqkvs.Fsynced
	where := s.path
	switch {
	case s.cfg.Memory:
		profile, durability, where = iqkvs.ProfileVolatileKV, iqkvs.ProcessLocal, "in memory"
	default:
		caps |= iqkvs.CapPersistent
	}
	support := map[iqkvs.Capability]iqkvs.SupportLevel{}
	for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
		if caps&bit != 0 {
			support[bit] = iqkvs.Native
		}
	}

	implementation := "SQLite " + s.layout.version + " (ncruces go-sqlite3 " + ncrucesVersion + "), " +
		where + ", page_size " + strconv.FormatInt(s.layout.pageSize, 10)
	if s.cfg.Name != "" {
		implementation = s.cfg.Name + ": " + implementation
	}
	// The lock that makes one process the file's only owner, and the note
	// that says so, are the durability group's (describeDurability).
	notes := []string{
		"every write is BEGIN IMMEDIATE, the statement and COMMIT on the one writer connection, at synchronous=FULL; the store's clock is read after the write lock is taken",
		"reads run on reader connections over WAL and never block the writer",
	}
	return iqkvs.Descriptor{
		Driver:         driverName,
		Implementation: implementation,
		Profile:        profile,
		Capabilities:   caps,
		Support:        support,
		Probed:         true,
		Notes:          notes,
		Retention:      iqkvs.NoEviction,
		Durability:     durability,
		Consistency:    iqkvs.ProcessLinearizable,
		Atomicity:      iqkvs.SingleKey,
		Limits: iqkvs.Limits{
			MaxKeyBytes:   maxKeyBytes,
			MaxValueBytes: int(s.cfg.MaxValueBytes),
		},
	}
}
