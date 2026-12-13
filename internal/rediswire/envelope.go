package rediswire

import (
	"strconv"
	"strings"
)

// The envelope is the wire format the envelope strategy stores, and it is a
// format rather than an implementation detail: both Redis drivers write the
// same bytes, and a value one driver wrote is read by the other.
//
// It is `iq1|<ver>|payload`: a tag naming the format and its version, the
// key's version in decimal, and then the caller's bytes, which are not escaped
// or encoded in any way. Nothing separates the payload from the version except
// the second bar, so a payload containing bars costs nothing: the decoder cuts
// at the first two and keeps the rest whole.
const (
	// EnvelopeTag is what an enveloped value begins with. The digit is the
	// format's own version, so that a later format can be told from this one
	// by looking at the value rather than by asking what wrote it.
	EnvelopeTag = "iq1|"
	// EnvelopeSeparator ends the version field.
	EnvelopeSeparator = "|"
	// EnvelopeOverheadBound is the most an envelope can add to a value: the
	// tag, the widest decimal a uint64 version can take and the separator. It
	// is what a published value limit is reduced by, because a value that fits
	// the server exactly does not fit it with an envelope around it.
	EnvelopeOverheadBound = len(EnvelopeTag) + 20 + len(EnvelopeSeparator)
)

// VersionForeign is the version reported for a value that is present and is not
// an envelope, which is what a value another client wrote looks like.
//
// It is negative so that it matches no expectation a caller can hold: version
// zero means the key is absent, and every version either driver issues is
// positive. A compare-and-swap against a foreign value therefore refuses rather
// than overwriting data whose shape these drivers do not understand.
const VersionForeign = -1

// The versions this format carries are exact up to the range the server's own
// scripting language counts in whole numbers, which is where a double stops
// representing every integer.
// The programs read a version past that range as foreign. Nothing in this
// repository is near it: a key's first version comes from the server's clock at
// half a million a second, which takes five centuries to get there. It is stated
// because a format's limits belong in the format rather than in somebody's
// memory.

// EncodeEnvelope wraps a payload at a version.
//
// The version is written in decimal for the same reason the counter encoding is
// decimal: the value passes through a Lua script that compares it as a string,
// and a binary field would have to be escaped for a format whose whole point is
// that it is not.
func EncodeEnvelope(version int64, payload []byte) []byte {
	prefix := EnvelopeTag + strconv.FormatInt(version, 10) + EnvelopeSeparator
	out := make([]byte, 0, len(prefix)+len(payload))
	out = append(out, prefix...)
	return append(out, payload...)
}

// DecodeEnvelope reads a stored value.
//
// It returns the payload and the version, and it reports a value that is not an
// envelope as foreign rather than failing: another client writing a plain value
// into this keyspace is a thing that happens, and a read that returned an error
// would turn somebody else's write into this store's outage. What such a value
// must not do is match a version, which [VersionForeign] arranges.
func DecodeEnvelope(stored []byte) (payload []byte, version int64) {
	if !strings.HasPrefix(string(stored), EnvelopeTag) {
		return stored, VersionForeign
	}
	rest := stored[len(EnvelopeTag):]
	at := strings.IndexByte(string(rest), EnvelopeSeparator[0])
	if at < 0 {
		return stored, VersionForeign
	}
	field := string(rest[:at])
	version, err := strconv.ParseInt(field, 10, 64)
	if err != nil || version < 1 {
		// A version that is not a positive decimal is not one either driver
		// wrote, whatever the prefix says.
		return stored, VersionForeign
	}
	if strconv.FormatInt(version, 10) != field {
		// The field parses and is not how these drivers write it, which a
		// leading zero is. Reading it as a version would make two values that
		// differ by a byte the same version, and the program that compares
		// them server-side applies the same rule, so both ends agree that a
		// value written by something else is not one of ours.
		return stored, VersionForeign
	}
	return rest[at+1:], version
}
