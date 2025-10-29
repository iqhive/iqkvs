package memcached

import (
	"context"
	"errors"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// The failures a diagnostic can have that are worth telling apart.
var (
	// errItemSizeNotASize reports a server whose item size limit is not a
	// number, which leaves the published limit at its default and unverified.
	errItemSizeNotASize = errors.New("memcached: the server's item size limit is not a size")
	// errNoSettingsReturned reports a stats reply that carried none of the
	// settings this driver asked for.
	errNoSettingsReturned = errors.New("memcached: the server returned none of the settings this driver reads")
	// errServersDisagree reports a deployment whose servers answered the same
	// question differently.
	errServersDisagree = errors.New("memcached: the servers do not agree about a setting this store publishes")
)

// diagnostics are the read-only commands of section 4 that this driver
// issues inside the one bounded check Open performs.
//
// Section 4 makes two memcached facts probe-dependent and they are exactly
// these: the item size limit, which an operator sets with -I and which decides
// the largest value this store may accept, and whether the server speaks the
// meta protocol, which decides whether the protocol a caller asked for is one
// this server has. Both read the server's own configuration and change nothing,
// which is the read-only diagnostics rule and the reason a driver is allowed to issue them.
func (s *store) diagnostics() []driverutil.Diagnostic {
	return []driverutil.Diagnostic{
		{
			Name: "stats settings",
			// It decides no capability and one limit, which is why the
			// capabilities are empty: the limits are marked as depending on a
			// configuration nobody read whether or not a capability is named.
			Run: s.probeItemSize,
		},
		{
			Name: "mg",
			// Two things turn on the answer and they are not the same thing.
			// Whether the chosen protocol is one the server has is Open's to
			// act on: a store that cannot speak its own protocol is not a
			// store with an unknown capability, it is a store that must not
			// open. What the descriptor acts on is narrower and applies to the
			// variants that do open: every one of them reads a remaining
			// expiry with a meta get, so a server without the meta commands
			// takes part of the TTL family, of the conditional writes and of
			// the counter with it. Naming them here is what reports them as
			// unknown when this command does not run at all, which section 4
			// requires and which a strict Require then refuses.
			Capabilities: s.metaDependentMask(),
			Run:          s.probeMeta,
		},
	}
}

// probeItemSize reads the largest item the servers accept.
//
// It is what makes the published limits facts rather than defaults. A limit
// nobody read is published with Limits.ConfigDependent set, which a strict
// requirement refuses; reading it is how a store that was probed stops refusing
// every strict caller for a reason that has nothing to do with its
// capabilities.
//
// Several servers may be started with different limits, and the smallest of
// them is the one this store can promise: a value larger than that is one that
// would be refused whenever the key it belongs to happens to land on the
// smaller server. Disagreement is also worth an operator's attention, so it is
// reported as a refusal rather than quietly resolved.
func (s *store) probeItemSize(ctx context.Context, d *iqkvs.Descriptor) (map[string]string, error) {
	answers, err := s.readStats(ctx, "settings")
	if err != nil {
		return nil, err
	}

	fields := make(map[string]string, len(answers))
	smallest := int64(0)
	disagree := false
	for _, answer := range answers {
		raw, ok := answer.fields[statItemSizeMax]
		if !ok {
			continue
		}
		fields[answer.address+" "+statItemSizeMax] = raw
		size, ok := parseUint([]byte(raw))
		if !ok || size == 0 || size > uint64(maxRepresentableValueBytes) {
			return fields, driverutil.Denied("stats settings", errItemSizeNotASize)
		}
		switch {
		case smallest == 0:
			smallest = int64(size)
		case int64(size) != smallest:
			disagree = true
			smallest = min(smallest, int64(size))
		}
	}
	if smallest == 0 {
		return fields, driverutil.Denied("stats settings", errNoSettingsReturned)
	}

	d.Limits.MaxValueBytes = int(smallest)
	s.setValueLimit(smallest)
	if disagree {
		d.Notes = append(d.Notes,
			"The servers were started with different item size limits, and this store publishes the smallest of them, because a value larger than that is one that would be refused whenever its key happened to land on the smaller server.")
		return fields, driverutil.Denied("stats settings", errServersDisagree)
	}
	return fields, nil
}

// probeMeta asks whether the server speaks the meta protocol.
//
// The question is put through the helper, which is the classic text connection
// every variant either is or borrows, and it is put about a key that is not
// there so that the answer is the server's opinion of the command rather than
// of the key.
//
// Whether the store may open at all is decided in [newStore] rather than here,
// because that is not a capability: a store whose own protocol the server does
// not have is a store that must not open, and reporting it as an unknown
// capability would leave a caller holding one that fails on its first command.
// What is decided here is what the three variants that do open may still claim.
func (s *store) probeMeta(ctx context.Context, d *iqkvs.Descriptor) (map[string]string, error) {
	if s.help == nil {
		return nil, driverutil.Denied("mg", errUnsupportedByProtocol(s.tr.protocol(), "ask whether the server speaks the meta protocol"))
	}
	supported, err := s.help.metaSupported(ctx)
	if err != nil {
		return nil, err
	}
	if supported {
		s.metaSupport.Store(metaPresent)
		return map[string]string{"meta": "available"}, nil
	}
	s.metaSupport.Store(metaAbsent)
	s.markMetaMissing(d)
	return map[string]string{"meta": "unavailable"}, nil
}

// markMetaMissing takes back what a server without the meta commands cannot
// honour.
//
// The support level is the only lever the descriptor has here, and it has no
// value meaning "this family works except for one member", which is what this
// is: the classic variants still expire, touch, persist and replace, and what
// they cannot do is read an item's remaining expiry, so Expiration, a Replace
// that preserves an expiry and the rewriting half of the counter all fail.
// Unsupported would be wrong, because it refuses a caller who only ever sets an
// expiry and would have been served. Native is the lie this exists to stop.
// Unknown is what is left, and it is the level that refuses the strict caller
// and admits the other, which is the division that matches what actually
// happens. The note is what says the server was asked and answered, since the
// level alone would read as a question nobody put.
func (s *store) markMetaMissing(d *iqkvs.Descriptor) {
	driverutil.MarkUnknown(d, s.metaDependent()...)
	d.Notes = append(d.Notes,
		"The server does not have the meta commands. This variant still stores, reads, deletes, expires and touches items, because those are the classic protocol's own, but nothing it can send returns an item's remaining expiry, so Expiration and a Replace that preserves an expiry both fail with an unsupported error. A counter fails with the same error where it has to write the item back rather than add to it, which is a decrement and a value the server will not add to; creating one and adding to one still work. The capabilities that depend on that read are published as unknown rather than as supported for exactly that reason, and a strict Require refuses this store.")
}

// metaDependent lists the capabilities that stop working when the server does
// not have the meta commands.
//
// For the three classic protocols it is the TTL family, which contains the
// expiry read; the conditional writes, whose PreserveTTL option is that same
// read followed by a write under the token it returned; and the counter, whose
// emulated path rewrites the item and therefore has to read the expiry it must
// not change, which is the same meta get under another name. The counter is
// named here because it is the one of the three a caller is likeliest to ask
// for on its own: an unnamed counter would be published as strongly emulated
// while a decrement of a counter that has an expiry could not be performed at
// all. The rest of what those three protocols do is the classic protocol's and
// is as old as memcached.
//
// For the meta protocol it is very nearly everything, because every command
// that touches an item is a meta command. The exceptions are the three that are
// not: the two sizes come from a stats read, which is the classic command every
// memcached has, and being shared with other clients is a property of the
// deployment rather than of a command. Marking those would say the probe
// failed to verify something it never asked about.
func (s *store) metaDependent() []iqkvs.Capability {
	if s.tr.protocol() != ProtocolMeta {
		return []iqkvs.Capability{iqkvs.CapTTL, iqkvs.CapConditional, iqkvs.CapCounter}
	}
	classic := iqkvs.CapLen | iqkvs.CapBytes | iqkvs.CapDistributed
	out := make([]iqkvs.Capability, 0, 16)
	for bit := iqkvs.Capability(1); bit != 0; bit <<= 1 {
		if s.desc.Capabilities&bit != 0 && classic&bit == 0 {
			out = append(out, bit)
		}
	}
	return out
}

// metaDependentMask is the same list as the mask the probe reports them by.
func (s *store) metaDependentMask() iqkvs.Capability {
	var mask iqkvs.Capability
	for _, bit := range s.metaDependent() {
		mask |= bit
	}
	return mask
}

// setValueLimit tells every parser this store owns how large a body the server
// may send.
//
// The bound is what stops a reply announcing four gibibytes from costing four
// gibibytes, and it is raised or lowered to the server's own limit rather than
// left at a default, so that a deployment started with a larger -I is read
// correctly and one started with a smaller one is refused earlier.
func (s *store) setValueLimit(n int64) {
	type limiter interface{ setValueLimit(int64) }
	if l, ok := s.tr.(limiter); ok {
		l.setValueLimit(n)
	}
	if l, ok := s.help.(limiter); ok {
		l.setValueLimit(n)
	}
}

// protocolAvailable reports whether the probe found the server able to speak
// the protocol this store was configured for.
//
// The three classic protocols are every memcached's, so only the meta protocol
// can be missing, and only a probe that ran can say so. A probe that did not
// run leaves the question open, and an open question is not a reason to refuse
// to open a store: it is the reason the limits are published as depending on a
// configuration nobody read.
func (s *store) protocolAvailable() (available, known bool) {
	if s.tr.protocol() != ProtocolMeta {
		return true, true
	}
	switch s.metaSupport.Load() {
	case metaPresent:
		return true, true
	case metaAbsent:
		return false, true
	case metaUnasked:
		return false, false
	default:
		// A value nothing here writes, which could only be a defect in this
		// package. It is read as no answer, because refusing to open a store
		// on the strength of a number nobody meant would be the worse of the
		// two mistakes.
		return false, false
	}
}
