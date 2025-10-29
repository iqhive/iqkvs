package memcached

import (
	"runtime/debug"
	"strconv"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// describe builds the store's description of itself, before the probe runs.
//
// Everything here follows from this driver's code, from the caller's
// configuration and from what the chosen protocol can express. What follows
// from the server instead is left for the probe to fill in and is reported as
// unknown when the probe did not run or was refused, which is section 4's
// rule and the reason a caller can act on this value at all.
func (s *store) describe() iqkvs.Descriptor {
	features := s.tr.features()

	caps := iqkvs.CapTTL | iqkvs.CapBatch | iqkvs.CapConditional |
		iqkvs.CapCounter | iqkvs.CapLen | iqkvs.CapBytes | iqkvs.CapDistributed
	if features.casWrite && features.casDelete {
		// Both halves, because the portable compare-and-swap is one interface:
		// a protocol with a conditional write and no conditional delete gives a
		// caller half of a mechanism, and half of it is not something anybody
		// can build on.
		caps |= iqkvs.CapVersion
	}
	if features.exists {
		caps |= iqkvs.CapExists
	}
	if s.encoder != nil {
		// The encoder is what makes an arbitrary key acceptable to a server
		// that refuses whitespace, control bytes and anything over two hundred
		// and fifty bytes. Without one the capability would be a claim this
		// driver refuses on the caller's behalf.
		caps |= iqkvs.CapBinaryKey
	}

	return iqkvs.Descriptor{
		Driver:         driverName,
		Implementation: s.implementation(),
		Revision:       s.revision(),
		// A cache, and this is the one backend in the phase for which the word
		// is exactly right: it evicts to stay within its memory, it writes
		// nothing to a disk, and it has no enumeration.
		Profile:      iqkvs.ProfileCache,
		Capabilities: caps,
		// Filled in after the probe, so that a capability the probe could not
		// verify keeps the unknown the probe gave it.
		Support: map[iqkvs.Capability]iqkvs.SupportLevel{},

		CounterEncoding: iqkvs.DecimalASCII,
		TxnIsolation:    iqkvs.TxnNone,
		// memcached discards the least recently used item when it needs the
		// memory, whatever anybody configured, so this is a fact about the
		// backend rather than a setting the probe could read.
		Retention: iqkvs.MayEvict,
		// Nothing is written anywhere. A restart of the server loses every
		// item, which is not a failure mode but the design.
		Durability:  iqkvs.Volatile,
		Consistency: s.consistency(),
		// There is no multi-key write at all, so a batch is several writes and
		// the atomicity is one key's.
		Atomicity: iqkvs.SingleKey,
		Ordering:  iqkvs.Unordered,
		// The server expires items itself, and its expiry is a whole number of
		// seconds, so an expiry a caller asked for in milliseconds is rounded
		// up to the next second.
		Expiration: iqkvs.NativeCoarse,
		TTL: iqkvs.TTLDescriptor{
			Min:        time.Second,
			Resolution: time.Second,
		},
		// Scan and Watch are left at their zero values, which is what a store
		// with no enumeration and no change feed reports.
		Limits: s.cfg.limits(),
		Notes:  s.notes(caps),
	}
}

// consistency is what this store can promise about the order operations are
// observed in.
//
// One server is linearizable: every operation goes to it, it applies them one
// at a time, and every client sees the same real-time order. Several servers
// are not, and the reason is that they do not know about each other: each key
// lives on exactly one of them, so a key is still linearizable, but two
// operations on two keys held by two servers have no real-time order anybody
// can observe. Sequential is the strongest thing that remains true, because a
// client waits for each of its own operations and so its own order is kept.
//
// the conformance criteria writes this as "per node". The portable field has no such value,
// and choosing the weaker of the two whenever there is more than one server is
// what keeps a strict Require from accepting a promise this store cannot make.
//
// A borrowed client is always the weaker, whatever the addresses say. Those
// addresses configure the connection this driver opens for itself; the servers
// the store's own traffic reaches are inside the client, which does not
// disclose them, so a caller who lends a client holding three servers and names
// one has named nothing this field may be read off. The question is not how
// many servers were named but whether this driver can see that there is exactly
// one, and over a lent client it cannot.
func (s *store) consistency() iqkvs.Consistency {
	if s.own == driverutil.Borrowed || len(s.cfg.Addrs) > 1 {
		return iqkvs.Sequential
	}
	return iqkvs.Linearizable
}

// implementation names the protocol and the deployment precisely enough to tell
// two stores apart, which is what the descriptor's field is for.
//
// A borrowed client is described by what this driver knows about it rather than
// by a count it cannot take. The addresses belong to the connection this driver
// opened beside the client; how many servers the client itself holds is inside
// it and is not reachable, so a number here would be a number about the wrong
// thing.
func (s *store) implementation() string {
	out := string(s.tr.protocol()) + " protocol, "
	switch s.own {
	case driverutil.Borrowed:
		out += "the servers the caller's client holds, transport security the caller's"
	default:
		out += strconv.Itoa(len(s.cfg.Addrs)) + " server"
		if len(s.cfg.Addrs) != 1 {
			out += "s"
		}
		if s.cfg.TLS.Enabled {
			out += ", transport security on"
		}
	}
	if s.encoder != nil {
		out += ", keys encoded as " + s.encoder.Name()
	}
	if s.cfg.Name != "" {
		out = s.cfg.Name + ": " + out
	}
	return out
}

// adapterModule is the import path of the one client library this module
// requires, which is what the adapter's revision is looked up by.
const adapterModule = "github.com/bradfitz/gomemcache"

// adapterVersionWrittenAgainst is the version the adapter was written against,
// and the answer when the binary carries no build information.
//
// A test binary or one built from a source tree without module information has
// none, and publishing an empty revision would be a different fact from the one
// this states.
const adapterVersionWrittenAgainst = "v0.0.0-20250403213759-d7e81fcaebc2"

// revision names what is actually in the process.
//
// For the adapter that is the client library's version, read from the build
// information rather than written out, because a constant says what somebody
// meant at the time and a caller reading a descriptor wants to know what is
// linked. For the three protocols written here it is this package, because
// there is no library to name and a version somebody wrote down would be a
// second number to keep in step with the module's own.
func (s *store) revision() string {
	if s.tr.protocol() != ProtocolAdapter {
		return "in-house " + string(s.tr.protocol()) + " client"
	}
	version := adapterVersionWrittenAgainst
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, dep := range info.Deps {
			if dep.Path == adapterModule && dep.Version != "" {
				version = dep.Version
				break
			}
		}
	}
	return "gomemcache " + version
}

// notes carries the facts no descriptor field can express.
//
// Callers display them and nothing branches on them, so each is a thing a
// person needs to know before they rely on this store and cannot find in a
// field.
func (s *store) notes(caps iqkvs.Capability) []string {
	notes := []string{
		"The server is shared and it is a cache. Another client can change or delete any key this store holds, and the server itself discards the least recently used items when it needs the memory, so a value can disappear without anybody deleting it.",
		"Nothing is written to a disk. A restart of the server loses every item, which is why durability is volatile and why this store must never be the only copy of anything.",
		"There is no enumeration, no change feed and no transaction. memcached has no command for any of them, and there is no honest way to compose one from what it does have.",
		"There is no Clear. This store's scope is the servers it is connected to, which it shares with every other program using them, so the only clear it could perform is flush_all by another route. Store.FlushAll is that command under its own name, and Config.AllowFlush has to permit it.",
		"Len and Bytes are the servers' numbers rather than this store's. memcached has no scope smaller than a server, so they count every key every program sharing the servers has written, and they include items whose expiry has passed and which the server has not yet reclaimed. They are estimates, which is what the absence of the exact-count capabilities says.",
		"An expiry is a whole number of seconds and is rounded up, and a duration longer than thirty days is converted to an absolute time before it is sent. That conversion is not a nicety: the protocol reads anything above 2592000 as a Unix timestamp, so an unconverted duration would set an expiry in 1970 and delete the item at once.",
		"A batch is several commands. Reads of several keys are one command per server where the protocol allows it, writes are one command per item, and none of it is indivisible: a batch write that fails part way through has applied the part that succeeded.",
		"Two operations cost a meta command on every protocol. Every memcached storage command carries an expiry that replaces whatever the item had, so Replace with PreserveTTL has to read the item's own expiry first and write under the compare-and-swap token that came back with it, and Expiration is that read. The variants whose own protocol has no command for it ask over a small classic connection this driver opens beside theirs.",
	}
	if s.own == driverutil.Borrowed {
		notes = append(notes,
			"The client is the caller's, and this driver cannot see the servers inside it. Config.Addrs names the servers the connection this driver opened for itself reaches, which is where Len, Bytes, the probe and the remaining-expiry read go, and an item the lent client placed on a server nobody named is invisible to all four. That is also why the consistency here is the weaker of the two whatever the address list says: a store that cannot count its servers cannot promise that there is one.")
	}
	if caps.Has(iqkvs.CapVersion) {
		notes = append(notes,
			"A version token belongs to this store instance. memcached's compare-and-swap identifiers are per server and start a fresh sequence when a server restarts, so a token from another store, another process or the same store opened after a restart is refused as invalid rather than compared against a different item. What that means, and no suite here decides, is that versions are not monotonic across a restart of the server.")
	}
	if s.tr.protocol() == ProtocolBinary {
		notes = append(notes,
			"The binary protocol is deprecated upstream. memcached's own documentation calls it deprecated and says it receives no updates, and the 1.6.0 release notes say the same; MAPPING.md carries the upstream source links. This variant ships because a deprecated protocol is not a removed one, and it is the smallest of the four: it can neither ask whether a key exists without fetching it nor read a remaining expiry.")
	}
	if s.tr.protocol() == ProtocolAdapter {
		notes = append(notes,
			"The maintained client's methods take no context. A caller's cancellation and deadline are honoured by refusing a call before it starts and not by interrupting one in flight, which is bounded instead by Config.Timeout. That is a property of somebody else's API rather than a decision taken here.")
	}
	if s.cfg.AllowFlush {
		notes = append(notes,
			"FlushAll is permitted. It empties every server this store is connected to, including the keys of every other program sharing them.")
	}
	if s.encoder != nil && !s.encoder.Reversible() {
		notes = append(notes,
			"Keys are encoded one way, so the keys on the server cannot be turned back into the keys a caller passed. Nothing here enumerates, so nothing is lost by it that this store could otherwise have done.")
	}
	return notes
}

// settleSupport gives every advertised capability a level, leaving whatever the
// probe marked as unknown alone.
//
// The levels are not decoration. A caller that must have an indivisible
// multi-key write reads the level rather than the bit, and a capability this
// driver composes from several commands is reported as emulated so that such a
// caller can refuse it.
func (s *store) settleSupport() {
	if s.desc.Support == nil {
		s.desc.Support = map[iqkvs.Capability]iqkvs.SupportLevel{}
	}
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
func (s *store) levelFor(bit iqkvs.Capability) iqkvs.SupportLevel {
	switch bit {
	case iqkvs.CapBatch:
		// A batch read is one command per server and a batch write is one
		// command per item, and none of it is indivisible. The weakest member
		// decides the level, because a caller reading it is asking what they
		// can rely on rather than what the best part of it does.
		return iqkvs.EmulatedWeak
	case iqkvs.CapConditional:
		// Create and Replace are each one atomic command. PreserveTTL is not:
		// it reads the item's expiry and writes under the token that came with
		// it, which keeps the atomicity and costs a round trip, and that is
		// what this level means.
		return iqkvs.EmulatedStrong
	case iqkvs.CapCounter:
		// Section 7's two halves: the server's arithmetic is unsigned and
		// floors at zero, and it refuses a key that is not there. Both are
		// composed here, and every composition is either one atomic command or
		// a bounded compare-and-swap loop.
		return iqkvs.EmulatedStrong
	case iqkvs.CapBinaryKey:
		// The server accepts no such key. What makes one work is this driver
		// encoding it, which is composition rather than support.
		return iqkvs.EmulatedStrong
	default:
		return iqkvs.Native
	}
}
