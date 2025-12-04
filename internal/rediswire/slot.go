package rediswire

import (
	"strings"

	"github.com/iqhive/iqkvs/internal/driverutil"
)

// HashSlots is how many slots a Redis cluster divides its key space into.
const HashSlots = 16384

// SlotOf returns the cluster slot a key belongs to.
//
// Checking the slot before command construction lets a caller refuse a
// cross-slot batch as an ordinary error. The decision follows the wire
// protocol rather than a particular client's batching behavior.
//
// The rule is the cluster design's. A key containing a non-empty run
// between the first "{" and the next "}" is hashed on that run alone, which is
// how a caller puts two keys in one slot deliberately; anything else is hashed
// whole.
func SlotOf(key string) uint16 {
	_, rest, tagged := strings.Cut(key, "{")
	if !tagged {
		return CRC16(key) % HashSlots
	}
	tag, _, closed := strings.Cut(rest, "}")
	if !closed || tag == "" {
		// No closing brace, or an empty tag. Both hash the whole key, which is
		// what keeps "{}" and "{" from all landing in one slot.
		return CRC16(key) % HashSlots
	}
	return CRC16(tag) % HashSlots
}

// CRC16 is the XMODEM cyclic redundancy check the cluster design names.
//
// It is computed a bit at a time rather than from a lookup table, because a
// package-level table is forbidden here and building one per call would cost
// more than the eight shifts a byte costs. A key is short, and this runs once
// per key in a batch rather than once per byte of a value.
func CRC16(s string) uint16 {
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

// SameSlot reports whether every key belongs to one slot, and is what an
// indivisible multi-key write is allowed over.
func SameSlot(keys []string) bool {
	if len(keys) < 2 {
		return true
	}
	first := SlotOf(keys[0])
	for _, key := range keys[1:] {
		if SlotOf(key) != first {
			return false
		}
	}
	return true
}

// GroupBySlot returns the positions of the keys, grouped so that every group
// can be one command and no group is larger than one request carries.
//
// Outside a cluster there is one group per chunk, because one server owns every
// key. Inside one there is a group per slot, because a command reaches the node
// that owns its keys and a command whose keys are on two nodes reaches neither.
//
// Grouping fixes which keys reach one node and bounds request width,
// independently of how a client constructs or pipelines its commands.
func GroupBySlot(keys []string, cluster bool, maxPerRequest int) [][]int {
	if !cluster {
		chunks := driverutil.Chunk(len(keys), maxPerRequest)
		groups := make([][]int, 0, len(chunks))
		for _, chunk := range chunks {
			group := make([]int, 0, chunk[1]-chunk[0])
			for at := chunk[0]; at < chunk[1]; at++ {
				group = append(group, at)
			}
			groups = append(groups, group)
		}
		return groups
	}

	type bucket struct {
		slot      uint16
		positions []int
	}
	var buckets []bucket
	for i, key := range keys {
		slot := SlotOf(key)
		found := false
		for j := range buckets {
			if buckets[j].slot == slot {
				buckets[j].positions = append(buckets[j].positions, i)
				found = true
				break
			}
		}
		if !found {
			buckets = append(buckets, bucket{slot: slot, positions: []int{i}})
		}
	}
	var groups [][]int
	for _, bucket := range buckets {
		for _, chunk := range driverutil.Chunk(len(bucket.positions), maxPerRequest) {
			groups = append(groups, bucket.positions[chunk[0]:chunk[1]])
		}
	}
	return groups
}

// GlobEscape turns a literal prefix into a pattern that matches it and nothing
// else.
//
// MATCH takes a glob, and a caller's prefix is not one. A prefix containing "*"
// would otherwise enumerate half the keyspace, and one containing "[" would
// either match nothing or fail, which is worse than either: it looks like an
// empty namespace.
//
// It is shared because the pattern is an argument on the wire. Two drivers that
// escaped a prefix differently would ask the server two different questions for
// one call to Scan, and the one that escaped less would enumerate keys the
// caller never asked for.
func GlobEscape(literal string) string {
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

// MatchPattern is the MATCH argument for an enumeration of one prefix.
func MatchPattern(prefix string) string { return GlobEscape(prefix) + "*" }

// CompanionKeyMark is what makes a key one a driver keeps for itself.
//
// It contains bytes a key rarely carries and never carries by accident, and it
// follows a hash tag so that the key it belongs to and the key itself are in
// one hash slot. Keys are binary here, so nothing can be reserved that a caller
// could not in principle write, and the drivers say so rather than pretending
// the space is private.
const CompanionKeyMark = "\x00iqkvs.v\x00"

// CompanionKey is the version key kept beside a caller's key by the sidecar
// representation.
//
// The hash tag is the whole point of the shape. A cluster sends a command to
// the node that owns its keys, and a program that reads a value and its version
// has to reach one node, so the version key is tagged with whatever the
// caller's key hashes on: the tag it already carries, or the whole key when it
// carries none.
//
// It is a wire format for the same reason the envelope is. The version key is a
// key in the server's keyspace, and a store written through one driver is
// readable through the other only if both compute the same name for it.
func CompanionKey(key string) string {
	return "{" + HashTag(key) + "}" + CompanionKeyMark + key
}

// HashTag returns what a key hashes on in a cluster, which is the run between
// the first brace and the next closing one when there is a non-empty one, and
// the whole key otherwise.
//
// It is the same rule [SlotOf] applies, written once more as a string rather
// than as a slot, because the sidecar representation needs the tag itself
// rather than the number it hashes to.
func HashTag(key string) string {
	_, rest, tagged := strings.Cut(key, "{")
	if !tagged {
		return key
	}
	tag, _, closed := strings.Cut(rest, "}")
	if !closed || tag == "" {
		return key
	}
	return tag
}

// IsCompanionKey reports whether a key is one the sidecar representation wrote.
//
// An enumeration filters on it, because a caller asking for every key in their
// scope means their keys rather than a driver's bookkeeping.
//
// It looks for the shape rather than parsing the braces, because a key whose
// own braces are strange produces a companion whose braces are stranger, and a
// reader that walked them would disagree with [CompanionKey] on exactly the
// keys nobody tests by hand. Any key of this shape is reserved, which the
// descriptor says in as many words.
func IsCompanionKey(key string) bool {
	return len(key) > 0 && key[0] == '{' && strings.Contains(key, CompanionKeyMark)
}

// CompanionInSlot reports whether a key's version key lands in the key's own
// hash slot.
//
// It is computed rather than reasoned about. The slot rule is "the run between
// the first brace and the next closing one", and a key whose own braces do not
// form a tag is hashed whole, so a version key built by wrapping such a key in
// braces can land anywhere. Rather than enumerate which keys those are, this
// asks the same function a client library's routing asks, which cannot be wrong
// about it.
func CompanionInSlot(key string) bool {
	return SlotOf(CompanionKey(key)) == SlotOf(key)
}

// MaxKeyWithCompanion is the longest key whose version key the server would
// still accept.
//
// A companion is the key twice at worst, once as the tag and once whole, with
// the braces and the marker between them, so a key and its companion together
// are a little over twice the key. A published key limit is this rather than
// the server's, because a key the server accepts whose version key it would
// refuse is a key the sidecar representation cannot keep a version for, and the
// caller is owed that refusal before anything is sent.
func MaxKeyWithCompanion(serverLimit int) int {
	return (serverLimit - 2 - len(CompanionKeyMark)) / 2
}
