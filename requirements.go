package iqkvs

import (
	"errors"
	"strings"
)

// Requirements states what a caller needs from a store.
//
// It exists so that a program discovers at startup that its store cannot do
// what it needs, rather than at the first call that needs it, which in practice
// means in production and under load. The check costs one call and no input or
// output.
type Requirements struct {
	// Capabilities are the operations the caller needs.
	Capabilities Capability

	// MinSupport is the weakest acceptable support level for those
	// capabilities. Zero means [Native] is not demanded and anything present
	// will do; set it to insist that operations are not emulated.
	MinSupport SupportLevel

	// AllowEmulatedWeak names capabilities for which non-atomic emulation is
	// acceptable, overriding MinSupport for those alone. It exists so that a
	// caller can accept a slow existence check while still insisting that its
	// counters are atomic.
	AllowEmulatedWeak Capability

	// Strict rejects a capability whose support level is [Unknown].
	//
	// Unknown means a capability depends on backend configuration that was not
	// verified, typically because probing was disabled or the credentials could
	// not run it. A strict caller treats that as absent, which is the safe
	// reading: an unverified capability is not a capability.
	Strict bool

	// MinConsistency is the weakest acceptable read consistency. Zero means no
	// requirement.
	MinConsistency Consistency

	// MinDurability is the weakest acceptable durability. Zero means no
	// requirement.
	MinDurability Durability

	// MinAtomicity is the weakest acceptable atomicity scope. Zero means no
	// requirement.
	MinAtomicity Atomicity

	// NoEviction requires that the store not discard data on its own.
	NoEviction bool

	// MaxKeyBytes and MaxValueBytes are the largest keys and values the caller
	// will write. A store whose published limit is smaller fails the check, so
	// the mismatch surfaces at startup rather than on the first oversized item.
	MaxKeyBytes   int
	MaxValueBytes int
}

// ErrRequirementsNotMet is returned by [Require] when a store falls short. The
// error's message lists every unmet requirement, not just the first, so that a
// misconfiguration is fixed in one pass.
var ErrRequirementsNotMet = errors.New("iqkvs: store does not meet requirements")

// Require checks a store against a caller's requirements.
//
// It compares against the descriptor rather than the method set, because the
// descriptor is the only view that knows how well an operation is supported,
// and "supported badly" is exactly what this check exists to catch.
func Require(store Store, req Requirements) error {
	d := Inspect(store)
	var unmet []string

	for _, e := range capabilityEntries() {
		if req.Capabilities&e.cap == 0 {
			continue
		}
		level := d.SupportFor(e.cap)

		switch {
		case level == Unsupported:
			unmet = append(unmet, e.name+" is not supported")
			continue
		case level == Unknown && req.Strict:
			unmet = append(unmet, e.name+" support is unknown and strict checking was requested")
			continue
		}

		minLevel := req.MinSupport
		if req.AllowEmulatedWeak&e.cap != 0 && minLevel > EmulatedWeak {
			minLevel = EmulatedWeak
		}
		if minLevel != 0 && !level.AtLeast(minLevel) {
			unmet = append(unmet, e.name+" is "+level.String()+", weaker than the required "+minLevel.String())
		}
	}

	if req.MinConsistency != ConsistencyUnknown {
		switch {
		case d.Consistency == ConsistencyUnknown:
			unmet = append(unmet, "read consistency is undeclared")
		case d.Consistency < req.MinConsistency:
			unmet = append(unmet, "read consistency is "+d.Consistency.String()+
				", weaker than the required "+req.MinConsistency.String())
		}
	}
	if req.MinDurability != DurabilityUnknown {
		switch {
		case d.Durability == DurabilityUnknown:
			unmet = append(unmet, "durability is undeclared")
		case d.Durability < req.MinDurability:
			unmet = append(unmet, "durability is "+d.Durability.String()+
				", weaker than the required "+req.MinDurability.String())
		}
	}
	if req.MinAtomicity != AtomicityUnknown {
		switch {
		case d.Atomicity == AtomicityUnknown:
			unmet = append(unmet, "atomicity is undeclared")
		case d.Atomicity < req.MinAtomicity:
			unmet = append(unmet, "atomicity is "+d.Atomicity.String()+
				", weaker than the required "+req.MinAtomicity.String())
		}
	}
	if req.NoEviction {
		switch d.Retention {
		case NoEviction:
		case RetentionUnknown, RetentionBackendConfigured:
			unmet = append(unmet, "retention is "+d.Retention.String()+
				", so the store may discard data")
		case MayEvict:
			unmet = append(unmet, "the store may evict entries")
		}
	}
	if req.MaxKeyBytes > 0 && d.Limits.MaxKeyBytes > 0 && d.Limits.MaxKeyBytes < req.MaxKeyBytes {
		unmet = append(unmet, "the store accepts keys up to "+itoa(uint64(d.Limits.MaxKeyBytes))+
			" bytes, less than the required "+itoa(uint64(req.MaxKeyBytes)))
	}
	if req.MaxValueBytes > 0 && d.Limits.MaxValueBytes > 0 && d.Limits.MaxValueBytes < req.MaxValueBytes {
		unmet = append(unmet, "the store accepts values up to "+itoa(uint64(d.Limits.MaxValueBytes))+
			" bytes, less than the required "+itoa(uint64(req.MaxValueBytes)))
	}
	if req.Strict && d.Limits.ConfigDependent {
		unmet = append(unmet, "the store's limits depend on unverified backend configuration")
	}

	if len(unmet) == 0 {
		return nil
	}
	return &requirementsError{store: d.String(), unmet: unmet}
}

type requirementsError struct {
	store string
	unmet []string
}

func (e *requirementsError) Error() string {
	var b strings.Builder
	b.WriteString("iqkvs: store ")
	b.WriteString(e.store)
	b.WriteString(" does not meet requirements:")
	for _, u := range e.unmet {
		b.WriteString("\n  - ")
		b.WriteString(u)
	}
	return b.String()
}

func (e *requirementsError) Unwrap() error { return ErrRequirementsNotMet }

// Unmet returns the individual unmet requirements, so that a caller can present
// them rather than parsing the message.
func (e *requirementsError) Unmet() []string { return append([]string(nil), e.unmet...) }

// Caps returns a store's capability set, which is the cheapest of the five ways
// to ask what it can do.
func Caps(store Store) Capability { return Inspect(store).Capabilities }
