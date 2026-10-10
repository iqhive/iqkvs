package redis

import (
	"runtime/debug"
	"time"

	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// describe builds the store's description of itself, before the probe runs.
//
// Everything here follows from this driver's own code and from the caller's
// configuration. What follows from the server instead is left for the probe to
// fill in, and is reported as unknown when the probe did not run or was
// refused, which is section 4's rule and the reason a caller can act on this
// value at all.
func (s *Store) describe() iqkvs.Descriptor {
	caps := iqkvs.CapTTL | iqkvs.CapExists | iqkvs.CapBatch | iqkvs.CapAtomicBatch |
		iqkvs.CapConditional | iqkvs.CapCounter | iqkvs.CapSwap | iqkvs.CapScan |
		// Len and Bytes are one interface, so a store that answers the count
		// advertises the size as well and cannot drop it: the descriptor has to
		// agree with the method set, and dropping the bit while keeping the
		// method is the disagreement the conformance suite reports. What it can
		// do is say how well it is supported, which settleSupport does.
		iqkvs.CapLen | iqkvs.CapBytes | iqkvs.CapPrefixDelete |
		iqkvs.CapBinaryKey | iqkvs.CapDistributed |
		// Whether the data outlives the process is the persistence
		// configuration's answer, so the bit is claimed here and the probe
		// either confirms it or removes it. A probe that was refused leaves it
		// claimed and unknown, which is what makes a strict requirement for it
		// fail rather than succeed on a guess.
		iqkvs.CapPersistent
	if s.cfg.AllowEmptyKey {
		caps |= iqkvs.CapEmptyKey
	}

	consistency := iqkvs.Linearizable
	switch {
	case s.own == driverutil.Borrowed:
		// The caller dialled, so the caller decided where a read goes. A client
		// built with a function that sends read-only commands to replicas
		// answers reads from a replica, and nothing this driver can ask reports
		// that it does, so stating the strongest of the values would be stating
		// what Open would have built rather than what this client is.
		// Undeclared is the field's own word for that, and Require refuses
		// every requirement made of it, which is the safe direction. It is
		// first in this list because it is weaker than anything the
		// configuration below could say.
		consistency = iqkvs.ConsistencyUnknown
	case s.cfg.ReadFromReplicas:
		// A replica may not yet hold the write the caller just made, and no
		// amount of care in this driver changes that.
		consistency = iqkvs.Eventual
	case s.cfg.ClientSideCacheTTL > 0:
		// A cached read is answered in this process from a value the server
		// sent earlier. The server invalidates the entry when the key changes,
		// so the configured bound is a ceiling on the staleness rather than the
		// staleness itself, and it is still a window: between a write somewhere
		// else and the invalidation arriving here, a read observes the old
		// value. Eventual is the field that says so, and a caller who cannot
		// have that states a stronger one in Require and is refused, rather
		// than being told about it in a note that nothing branches on.
		consistency = iqkvs.Eventual
	}

	return iqkvs.Descriptor{
		Driver:         driverName,
		Implementation: s.implementation(),
		Revision:       clientRevision(),
		// Eviction is a server setting this store does not control, so the
		// weaker of the two summaries is the honest one. A server configured
		// with noeviction and persistence on behaves as a durable key-value
		// store, which the retention and durability fields say and this word
		// cannot.
		Profile:      iqkvs.ProfileCache,
		Capabilities: caps,
		// Support is filled in after the probe, so that a capability the probe
		// could not verify keeps the Unknown the probe gave it.
		Support: map[iqkvs.Capability]iqkvs.SupportLevel{},

		CounterEncoding: iqkvs.DecimalASCII,
		// Section 16: this driver implements no Transactor, so there is no
		// isolation to declare.
		TxnIsolation: iqkvs.TxnNone,
		// maxmemory-policy decides whether the server discards entries to stay
		// within a limit, and an operator can change it while this store runs.
		// The probe reads it and reports it, and the field stays
		// backend-configured either way, because a descriptor is constant for
		// the store's lifetime and the setting is not.
		Retention: iqkvs.RetentionBackendConfigured,
		// Filled in by the probe from the persistence settings, and left
		// unknown when it did not run.
		Durability:  iqkvs.DurabilityUnknown,
		Consistency: consistency,
		// A batch is indivisible within the scope the deployment defines: one
		// hash slot in a cluster, the database on a single server. Nothing
		// here groups keys across that scope.
		Atomicity: iqkvs.MultiKeyScoped,
		Ordering:  iqkvs.Unordered,
		// Redis expires keys itself, and PEXPIRE and PX are milliseconds.
		Expiration: iqkvs.NativeExact,
		TTL: iqkvs.TTLDescriptor{
			Min:        time.Millisecond,
			Resolution: time.Millisecond,
		},
		Scan: iqkvs.ScanDescriptor{
			Ordered:  false,
			Snapshot: false,
			// SCAN's cursor is not stable across a rehash, so a key can be
			// returned twice in one enumeration.
			MayDuplicate: true,
			// A cluster is enumerated node by node, and a slot that moves
			// between two of those enumerations takes its keys with it. That
			// is a key present throughout the scan and never yielded.
			MayMiss: true,
			// A cursor belongs to one node, and an enumeration of a cluster
			// holds one per node, so there is no single token to resume from.
			Resumable: false,
			// MATCH and COUNT are applied by the server, so a prefix scan does
			// not transfer the keys it discards.
			ServerSide: true,
		},
		Limits: s.cfg.limits(),
		Notes:  s.notes(),
	}
}

// implementation names the engine precisely enough to tell two configurations
// apart, which is what the descriptor's field is for.
//
// Over a borrowed client it names what the client says about itself rather than
// what the configuration says, because the configuration was forbidden to say
// any of it: New refuses every field that describes how to dial. The deployment
// shape the client knows and reports; whether the connection is secured it does
// not, so that half is stated as the caller's rather than left out, which a
// reader would take for "off".
func (s *Store) implementation() string {
	out := "rueidis, " + s.shape()
	switch {
	case s.own == driverutil.Borrowed:
		out += ", transport security the caller's"
	case s.cfg.TLS.Enabled:
		out += ", transport security on"
	}
	if s.cfg.Name != "" {
		out = s.cfg.Name + ": " + out
	}
	return out
}

// shape is the deployment this store is talking to.
//
// A borrowed client is asked, because it is the only thing that knows: its
// caller built it and this driver's configuration carries none of that. A
// client this driver built is described from the configuration it was built
// from, which is the same answer and is available before there is a client to
// ask, so that a descriptor can be taken of a store that was never opened.
func (s *Store) shape() string {
	if s.own == driverutil.Borrowed && s.client != nil {
		switch s.client.Mode() {
		case rueidis.ClientModeCluster:
			return "cluster"
		case rueidis.ClientModeSentinel:
			return "sentinel"
		default:
			return "one server"
		}
	}
	switch {
	case s.cfg.Cluster:
		return "cluster"
	case s.cfg.SentinelMaster != "":
		return "sentinel"
	default:
		return "one server"
	}
}

// notes carries the facts no descriptor field can express.
//
// Callers display them and nothing branches on them, so each is a thing a
// person needs to know before they rely on this store and cannot find in a
// field.
func (s *Store) notes() []string {
	notes := []string{
		"The server is shared. Another client can change, expire or evict any key this store holds, and nothing here is notified of it.",
		"Bytes reports unknown, for ever. Redis can weigh the whole server and not this store's scope, and reporting the server's memory would be reporting somebody else's number. The capability is advertised because Len and Bytes are one interface and the descriptor must agree with the method set; its support level is the unknown that a strict Require refuses, and a Require that is not strict accepts a store whose Bytes answers minus one to every call.",
		"There is no Clear. This store's scope is a logical database it shares with whatever else the operator put there, so a clear would remove keys this store never wrote. DeletePrefix removes a scope that exists, which is what a namespaced store clears itself by, and Store.FlushDB empties the database under the name of the command it issues, refused unless Config.AllowFlush permits it.",
		"Len is DBSIZE, which counts keys the server has not yet reclaimed after their expiry, so it is an estimate rather than an exact count.",
		"There is no Transactor. Redis transactions have neither rollback nor the isolation this library's Txn declares, so section 16 leaves scripting to Client() rather than approximating one here.",
		"Compare-and-swap and versions are not claimed yet. Which of the strategies of section 34 this driver uses is criterion 34, and a version token published before that decision would change under the callers who stored it.",
	}
	if s.cfg.ClientSideCacheTTL > 0 {
		notes = append(notes,
			"Client-side caching is on for the single-key reads, Get and Append. A value may be served from this process for up to the configured bound, and the server invalidates it when the key changes, so the bound is a ceiling on staleness rather than the staleness itself. Consistency is reported as eventual for that reason. GetMany is not cached, so a batch read can be fresher than a single-key read of the same key.")
	}
	if s.cfg.AllowFlush {
		notes = append(notes,
			"FlushDB is permitted. It empties the whole database in one command, including keys this store did not write; Clear never uses it.")
	}
	return notes
}

// clientModule is the import path of the client library, which is what the
// revision is looked up by.
const clientModule = "github.com/redis/rueidis"

// clientVersionWrittenAgainst is the version this driver was written against,
// and the answer when the binary carries no build information.
//
// A test binary or one built from a source tree without module information has
// none, and publishing an empty revision would be a different fact from the one
// this states.
const clientVersionWrittenAgainst = "v1.0.77"

// clientRevision names the client library and the version this binary is
// actually linked against.
//
// It is read from the build information rather than written out, because a
// constant here says what somebody meant at the time and a caller reading a
// descriptor wants to know what is in the process. Reading it is not input or
// output: the information is in the binary, and it is read at Open rather than
// in Descriptor, which performs neither.
func clientRevision() string {
	version := clientVersionWrittenAgainst
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, dep := range info.Deps {
			if dep.Path == clientModule && dep.Version != "" {
				version = dep.Version
				break
			}
		}
	}
	return "rueidis " + version
}

// settleSupport gives every advertised capability a level, leaving whatever the
// probe marked as unknown alone.
//
// The levels are not decoration. A caller that must have an indivisible
// multi-key write reads the level rather than the bit, and a capability this
// driver composes from several commands is reported as emulated so that such a
// caller can refuse it.
func (s *Store) settleSupport() {
	if s.desc.Support == nil {
		s.desc.Support = map[iqkvs.Capability]iqkvs.SupportLevel{}
	}
	// A capability the probe removed keeps no entry, because the descriptor's
	// contract is that every entry describes a bit that is set.
	for capability := range s.desc.Support {
		if s.desc.Capabilities&capability == 0 {
			delete(s.desc.Support, capability)
		}
	}

	for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
		if s.desc.Capabilities&bit == 0 {
			continue
		}
		if _, settled := s.desc.Support[bit]; settled {
			// The probe could not verify it, and an unverified capability
			// stays unverified.
			continue
		}
		s.desc.Support[bit] = s.levelFor(bit)
	}
}

// levelFor says how well this driver performs one capability.
func (s *Store) levelFor(bit iqkvs.Capability) iqkvs.SupportLevel {
	switch bit {
	case iqkvs.CapPrefixDelete:
		// It is an enumeration and an unlink rather than one command, so it
		// takes several round trips and another client can write into the
		// prefix while it runs.
		return iqkvs.EmulatedWeak
	case iqkvs.CapBytes:
		// Nothing this driver can ask reports the size of its own scope, so
		// Bytes answers with the documented unknown for ever.
		//
		// Unknown is the weakest thing the descriptor can say about it. The bit
		// cannot be cleared, because Len and Bytes are one interface and a
		// descriptor that dropped the bit while the method stayed would be the
		// disagreement between the descriptor and the method set that the
		// conformance suite exists to report; and the level cannot be
		// Unsupported, because the descriptor's own contract is that no entry
		// for a bit that is set is Unsupported. So a strict requirement for a
		// byte count refuses this store and a requirement that is not strict
		// does not, which is stated in the notes and in the mapping document
		// rather than left for a caller to discover from a permanent minus one.
		return iqkvs.Unknown
	default:
		return iqkvs.Native
	}
}
