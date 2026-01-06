package redis

import (
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/iqhive/iqkvs/internal/rediswire"
)

// The cluster slot arithmetic is a wire format rather than an implementation
// detail, so it lives in [rediswire] where both Redis drivers read one copy of
// it. What is here is the spelling this package's own code uses, and the
// refusal that follows from it.
//
// Why it is shared. The slot decides which keys may travel in one command, so
// it decides how many requests a batch becomes and which node each of them
// reaches. Two drivers that grouped a batch differently would hold two
// different conversations with the server for one call, and B-RD-01 compares
// its two arms on the request count, the connection count, the wire bytes and
// the round trips, so such a pair would fail that cell rather than publish two
// numbers that are not about the same work.

// hashSlots is how many slots a Redis cluster divides its key space into.
const hashSlots = rediswire.HashSlots

// slotOf returns the cluster slot a key belongs to.
func slotOf(key string) uint16 { return rediswire.SlotOf(key) }

// crc16 is the XMODEM cyclic redundancy check the cluster design names,
// which is what a slot is computed with.
func crc16(s string) uint16 { return rediswire.CRC16(s) }

// globEscape turns a literal prefix into a pattern that matches it and nothing
// else, because MATCH takes a glob and a caller's prefix is not one.
func globEscape(literal string) string { return rediswire.GlobEscape(literal) }

// sameSlot reports whether every key belongs to one slot, and is what an
// indivisible multi-key write is allowed over.
func sameSlot(keys []string) bool { return rediswire.SameSlot(keys) }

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

// matchPattern is the MATCH argument for an enumeration of one prefix, escaped
// so that a literal prefix matches itself and nothing else.
func matchPattern(prefix string) string { return rediswire.MatchPattern(prefix) }
