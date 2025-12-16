package redis

import (
	"strings"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// hashSlots is how many slots a Redis cluster divides its key space into.
const hashSlots = 16384

// slotOf returns the cluster slot a key belongs to.
//
// It is computed here rather than taken from the client library because the
// library's own function is not exported, and because this driver has to refuse
// a cross-slot batch before it builds the command: the library's builder panics
// on a batch that spans slots, so a driver that asked it would learn the answer
// by crashing.
//
// The rule is the cluster design's. A key containing a non-empty run
// between the first "{" and the next "}" is hashed on that run alone, which is
// how a caller puts two keys in one slot deliberately; anything else is hashed
// whole.
func slotOf(key string) uint16 {
	_, rest, tagged := strings.Cut(key, "{")
	if !tagged {
		return crc16(key) % hashSlots
	}
	tag, _, closed := strings.Cut(rest, "}")
	if !closed || tag == "" {
		// No closing brace, or an empty tag. Both hash the whole key, which is
		// what keeps "{}" and "{" from all landing in one slot.
		return crc16(key) % hashSlots
	}
	return crc16(tag) % hashSlots
}

// crc16 is the XMODEM cyclic redundancy check the cluster design names.
//
// It is computed a bit at a time rather than from a lookup table, because a
// package-level table is forbidden here and building one per call would cost
// more than the eight shifts a byte costs. A key is short, and this runs once
// per key in a batch rather than once per byte of a value.
func crc16(s string) uint16 {
	var crc uint16
	for i := range len(s) {
		crc ^= uint16(s[i]) << 8
		for range 8 {
			if crc&0x8000 != 0 {
				crc = crc<<1 ^ 0x1021
				continue
			}
			crc <<= 1
		}
	}
	return crc
}

// sameSlot reports whether every key belongs to one slot, and is what an
// indivisible multi-key write is allowed over.
func sameSlot(keys []string) bool {
	if len(keys) < 2 {
		return true
	}
	first := slotOf(keys[0])
	for _, key := range keys[1:] {
		if slotOf(key) != first {
			return false
		}
	}
	return true
}

// requireOneScope refuses a multi-key write that cannot be indivisible.
//
// The scope is the deployment's. A cluster commits a command within one hash
// slot and nothing wider, so a batch that spans two is refused by name rather
// than split into two batches that are each atomic and together are not. On one
// server the scope is the database, and every key is in it.
//
// The error names the rule and not the keys. A caller who meant the batch to be
// indivisible fixes it by giving the keys a common hash tag, and a caller who
// did not means SetMany, which has no such rule.
func (s *Store) requireOneScope(op iqkvs.Operation, keys []string) error {
	if !s.cfg.Cluster || sameSlot(keys) {
		return nil
	}
	return driverutil.Invalid(op, driverName,
		errCrossSlot)
}

// errCrossSlot reports an indivisible batch whose keys are not in one slot.
var errCrossSlot = &crossSlotError{}

// crossSlotError is the refusal of a cross-slot atomic batch.
//
// It is a type rather than a wrapped sentinel so that a caller can find it with
// errors.As and tell it from every other invalid argument, which matters
// because it is the one that a hash tag fixes.
type crossSlotError struct{}

// Error names the rule and carries no key, because the error reaches a log and
// a key is the caller's data.
func (*crossSlotError) Error() string {
	return "redis: the keys of an indivisible batch are not in one hash slot; a cluster commits a command within one slot, so give the keys a common {tag} or use the batch that is not indivisible"
}

// Unwrap makes the refusal recognisable as a caller mistake.
func (*crossSlotError) Unwrap() error { return iqkvs.ErrInvalidArgument }

// globEscape turns a literal prefix into a pattern that matches it and nothing
// else.
//
// MATCH takes a glob, and a caller's prefix is not one. A prefix containing "*"
// would otherwise enumerate half the keyspace, and one containing "[" would
// either match nothing or fail, which is worse than either: it looks like an
// empty namespace.
func globEscape(literal string) string {
	if !strings.ContainsAny(literal, `*?[]\`) {
		return literal
	}
	var b strings.Builder
	b.Grow(len(literal) + 8)
	for i := range len(literal) {
		switch c := literal[i]; c {
		case '*', '?', '[', ']', '\\':
			b.WriteByte('\\')
			b.WriteByte(c)
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

// matchPattern is the MATCH argument for an enumeration of one prefix.
func matchPattern(prefix string) string { return globEscape(prefix) + "*" }
