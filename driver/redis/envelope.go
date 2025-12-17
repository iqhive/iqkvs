package redis

import "github.com/iqhive/iqkvs/internal/rediswire"

// Envelope bytes cross adapter boundaries, so one format definition prevents
// encoder fixes from making another adapter treat a stored value as foreign.
// Adapter-specific wrappers must not introduce a second encoding convention.
const (
	// envelopeTag is what an enveloped value begins with.
	envelopeTag = rediswire.EnvelopeTag
	// envelopeSeparator ends the version field.
	envelopeSeparator = rediswire.EnvelopeSeparator
	// envelopeOverheadBound is the most an envelope can add to a value, which
	// is what the published value limit is reduced by.
	envelopeOverheadBound = rediswire.EnvelopeOverheadBound
	// versionForeign is the version reported for a value that is present and
	// is not an envelope, which is what a value another client wrote looks
	// like.
	versionForeign = rediswire.VersionForeign
)

// Encoding is not forwarded here and the absence is the point. The only thing
// in this driver that writes an envelope is the program the server runs, which
// builds it in Lua from the same text [rediswire] publishes, so a Go encoder
// beside it would be a second writer of one format with nobody comparing the
// two. Reading is forwarded because this driver does read what the program
// wrote.

// decodeEnvelope reads a stored value, reporting a value that is not an
// envelope as foreign rather than failing.
func decodeEnvelope(stored []byte) (payload []byte, version int64) {
	return rediswire.DecodeEnvelope(stored)
}
